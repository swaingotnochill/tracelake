//! Object store selection. Local disk is the default; S3 and GCS are selected
//! through `TRACELAKE_STORE` and configured from the provider's own environment.

use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::local::LocalFileSystem;
use std::path::PathBuf;
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreKind {
    Local,
    S3,
    Gcs,
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("TRACELAKE_STORE must be local, s3, or gcs, not '{value}'")]
    UnknownKind { value: String },

    #[error("{name} is required when TRACELAKE_STORE={kind}")]
    MissingSetting {
        name: &'static str,
        kind: &'static str,
    },

    #[error("object store configuration failed: {0}")]
    Store(#[from] object_store::Error),

    #[error("data directory failed: {0}")]
    Io(#[from] std::io::Error),
}

impl StoreKind {
    fn parse(value: &str) -> Result<Self, StoreError> {
        let normalized = value.trim().to_ascii_lowercase();
        let kind = match normalized.as_str() {
            "local" => StoreKind::Local,
            "s3" => StoreKind::S3,
            "gcs" => StoreKind::Gcs,
            other => {
                return Err(StoreError::UnknownKind {
                    value: other.to_string(),
                });
            }
        };
        assert_eq!(kind.as_str(), normalized);
        assert!(!normalized.is_empty());
        assert!(matches!(
            kind,
            StoreKind::Local | StoreKind::S3 | StoreKind::Gcs
        ));
        Ok(kind)
    }

    fn as_str(self) -> &'static str {
        match self {
            StoreKind::Local => "local",
            StoreKind::S3 => "s3",
            StoreKind::Gcs => "gcs",
        }
    }
}

#[derive(Debug, Clone)]
pub struct StoreSettings {
    pub kind: StoreKind,
    pub bucket: Option<String>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub data_dir: PathBuf,
    pub prefix: String,
}

impl StoreSettings {
    /// Reads `TRACELAKE_STORE` (default `local`), plus `TRACELAKE_BUCKET`,
    /// `TRACELAKE_REGION`, `TRACELAKE_ENDPOINT`, `TRACELAKE_DATA_DIR`, and
    /// `TRACELAKE_PREFIX`.
    pub fn from_env() -> Result<Self, StoreError> {
        let kind = StoreKind::parse(
            &std::env::var("TRACELAKE_STORE").unwrap_or_else(|_| "local".to_string()),
        )?;

        Self::from_values(
            kind,
            std::env::var("TRACELAKE_BUCKET").ok(),
            std::env::var("TRACELAKE_REGION").ok(),
            std::env::var("TRACELAKE_ENDPOINT").ok(),
            std::env::var("TRACELAKE_DATA_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from("./tracelake-data")),
            std::env::var("TRACELAKE_PREFIX").unwrap_or_else(|_| "tracelake".to_string()),
        )
    }

    pub fn from_values(
        kind: StoreKind,
        bucket: Option<String>,
        region: Option<String>,
        endpoint: Option<String>,
        data_dir: PathBuf,
        prefix: String,
    ) -> Result<Self, StoreError> {
        let normalize = |value: Option<String>| {
            value
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let bucket = normalize(bucket);
        let region = normalize(region);
        let endpoint = normalize(endpoint);
        if kind != StoreKind::Local && bucket.is_none() {
            return Err(StoreError::MissingSetting {
                name: "TRACELAKE_BUCKET",
                kind: kind.as_str(),
            });
        }

        let settings = Self {
            kind,
            bucket,
            region,
            endpoint,
            data_dir,
            prefix,
        };
        assert_eq!(settings.kind, kind);
        if kind != StoreKind::Local {
            assert!(
                settings
                    .bucket
                    .as_deref()
                    .is_some_and(|bucket| !bucket.is_empty())
            );
        } else {
            assert_eq!(settings.kind, StoreKind::Local);
        }
        Ok(settings)
    }

    fn leaf_path(&self, leaf: &str) -> String {
        assert!(!leaf.is_empty());
        assert!(!leaf.starts_with('/'));
        let path = match self.kind {
            StoreKind::Local => leaf.to_string(),
            StoreKind::S3 | StoreKind::Gcs => self.scoped(leaf),
        };
        assert!(!path.is_empty());
        assert!(!path.starts_with('/'));
        path
    }

    /// Hot-store path inside the selected store.
    pub fn hot_path(&self) -> String {
        let path = self.leaf_path("hot");
        assert!(!path.is_empty());
        assert!(path == "hot" || path.ends_with("/hot"));
        path
    }

    /// Segment path inside the selected store.
    pub fn segment_path(&self) -> String {
        let path = self.leaf_path("segments");
        assert!(!path.is_empty());
        assert!(path == "segments" || path.ends_with("/segments"));
        path
    }

    /// The directory a local store is rooted at; `None` for a remote store.
    /// Manifests in a local store are published through lock files, which
    /// need the directory itself and not only the object store over it.
    pub fn local_root(&self) -> Option<&std::path::Path> {
        let root = match self.kind {
            StoreKind::Local => Some(self.data_dir.as_path()),
            StoreKind::S3 | StoreKind::Gcs => None,
        };
        assert_eq!(root.is_some(), self.kind == StoreKind::Local);
        if let Some(root) = root {
            assert_eq!(root, self.data_dir.as_path());
        }
        if root.is_none() {
            assert!(self.kind != StoreKind::Local);
        }
        root
    }

    /// Opens the selected store. Local creates its directory; remote stores use
    /// the provider credential chain.
    pub fn open(&self) -> Result<Arc<dyn ObjectStore>, StoreError> {
        match self.kind {
            StoreKind::Local => {
                std::fs::create_dir_all(&self.data_dir)?;
                let store = LocalFileSystem::new_with_prefix(&self.data_dir)?;
                let store: Arc<dyn ObjectStore> = Arc::new(store);
                assert_eq!(self.kind, StoreKind::Local);
                assert!(Arc::strong_count(&store) == 1);
                Ok(store)
            }
            StoreKind::S3 => {
                let bucket = self.bucket()?;
                assert!(!bucket.is_empty());
                let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket);

                if let Some(region) = &self.region {
                    builder = builder.with_region(region);
                }
                if let Some(endpoint) = &self.endpoint {
                    builder = builder
                        .with_endpoint(endpoint)
                        .with_allow_http(endpoint.starts_with("http://"))
                        .with_virtual_hosted_style_request(false);
                }

                let store: Arc<dyn ObjectStore> = Arc::new(builder.build()?);
                assert_eq!(self.kind, StoreKind::S3);
                assert!(Arc::strong_count(&store) == 1);
                Ok(store)
            }
            StoreKind::Gcs => {
                let bucket = self.bucket()?;
                assert!(!bucket.is_empty());
                let store: Arc<dyn ObjectStore> = Arc::new(
                    GoogleCloudStorageBuilder::from_env()
                        .with_bucket_name(bucket)
                        .build()?,
                );
                assert_eq!(self.kind, StoreKind::Gcs);
                assert!(Arc::strong_count(&store) == 1);
                Ok(store)
            }
        }
    }

    pub fn describe(&self) -> String {
        let description = match self.kind {
            StoreKind::Local => format!("local:{}", self.data_dir.display()),
            StoreKind::S3 => format!(
                "s3:{} prefix:{} region:{}",
                self.bucket.as_deref().unwrap_or_default(),
                self.prefix,
                self.region.as_deref().unwrap_or("provider default")
            ),
            StoreKind::Gcs => format!(
                "gcs:{} prefix:{}",
                self.bucket.as_deref().unwrap_or_default(),
                self.prefix
            ),
        };
        assert!(!description.is_empty());
        assert!(description.starts_with(self.kind.as_str()));
        description
    }

    fn bucket(&self) -> Result<String, StoreError> {
        self.bucket.clone().ok_or(StoreError::MissingSetting {
            name: "TRACELAKE_BUCKET",
            kind: self.kind.as_str(),
        })
    }

    fn scoped(&self, leaf: &str) -> String {
        assert!(!leaf.is_empty());
        assert!(!leaf.starts_with('/'));
        let prefix = self.prefix.trim_matches('/');
        let path = if prefix.is_empty() {
            leaf.to_string()
        } else {
            format!("{prefix}/{leaf}")
        };
        assert!(!path.is_empty());
        assert!(!path.starts_with('/'));
        assert_eq!(prefix.is_empty(), path == leaf);
        path
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::path::Path as ObjectPath;

    fn settings(kind: StoreKind, bucket: Option<&str>, prefix: &str) -> StoreSettings {
        StoreSettings::from_values(
            kind,
            bucket.map(str::to_string),
            Some("us-east-1".to_string()),
            None,
            PathBuf::from("./unused"),
            prefix.to_string(),
        )
        .expect("settings are valid")
    }

    #[test]
    fn local_is_the_default_layout() {
        let settings = settings(StoreKind::Local, None, "ignored");

        assert_eq!(settings.hot_path(), "hot");
        assert_eq!(settings.segment_path(), "segments");
        assert_eq!(
            settings.local_root(),
            Some(std::path::Path::new("./unused"))
        );
    }

    #[test]
    fn remote_stores_scope_paths_under_the_prefix() {
        for kind in [StoreKind::S3, StoreKind::Gcs] {
            let settings = settings(kind, Some("bucket"), "tracelake");
            assert_eq!(settings.hot_path(), "tracelake/hot");
            assert_eq!(settings.segment_path(), "tracelake/segments");
            assert_eq!(settings.local_root(), None);
        }
    }

    #[test]
    fn an_empty_prefix_keeps_paths_flat() {
        let settings = settings(StoreKind::S3, Some("bucket"), "");

        assert_eq!(settings.hot_path(), "hot");
        assert_eq!(settings.segment_path(), "segments");
    }

    #[test]
    fn s3_and_gcs_require_a_bucket() {
        for kind in [StoreKind::S3, StoreKind::Gcs] {
            let error = StoreSettings::from_values(
                kind,
                None,
                None,
                None,
                PathBuf::from("./unused"),
                "tracelake".to_string(),
            )
            .expect_err("a remote store needs a bucket");

            assert!(matches!(
                error,
                StoreError::MissingSetting {
                    name: "TRACELAKE_BUCKET",
                    ..
                }
            ));
        }
    }

    #[test]
    fn an_unknown_store_kind_is_rejected() {
        let error = StoreKind::parse("azure").expect_err("azure is not selectable");

        assert!(matches!(error, StoreError::UnknownKind { ref value } if value == "azure"));
    }

    #[test]
    fn store_kinds_parse_case_insensitively() {
        assert_eq!(StoreKind::parse("LOCAL").ok(), Some(StoreKind::Local));
        assert_eq!(StoreKind::parse(" s3 ").ok(), Some(StoreKind::S3));
        assert_eq!(StoreKind::parse("Gcs").ok(), Some(StoreKind::Gcs));
    }

    #[test]
    fn empty_region_and_endpoint_are_unset() {
        let settings = StoreSettings::from_values(
            StoreKind::S3,
            Some("bucket".to_string()),
            Some("  ".to_string()),
            Some(String::new()),
            PathBuf::from("./unused"),
            "tracelake".to_string(),
        )
        .expect("settings are valid");

        assert_eq!(settings.region, None);
        assert_eq!(settings.endpoint, None);
    }

    #[tokio::test]
    async fn a_local_store_round_trips_an_object() {
        let dir = tempfile::tempdir().expect("temp dir");
        let settings = StoreSettings::from_values(
            StoreKind::Local,
            None,
            None,
            None,
            dir.path().to_path_buf(),
            "ignored".to_string(),
        )
        .expect("settings are valid");

        let store = settings.open().expect("local store opens");
        store
            .put(&ObjectPath::from("hot/key"), "value".into())
            .await
            .expect("object writes");
        let read = store
            .get(&ObjectPath::from("hot/key"))
            .await
            .expect("object reads")
            .bytes()
            .await
            .expect("bytes read");

        assert_eq!(&read[..], b"value");
    }
}

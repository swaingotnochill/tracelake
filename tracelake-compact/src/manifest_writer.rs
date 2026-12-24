use crate::compactor::CompactError;
use crate::manifest_lock::{HeldDirectory, LocalManifests, hold_token};
use slatedb::object_store::{
    Error as ObjectStoreError, ObjectStore, PutMode, PutOptions, UpdateVersion, path::Path,
};
use std::sync::Arc;
use tracelake_core::SegmentManifest;

/// Manifest file name inside a (tenant, namespace) directory or a table
/// directory.
pub(crate) const MANIFEST_FILE: &str = "manifest.json";

/// The right to publish the manifest of one directory, taken before a
/// compaction step writes anything there and kept until the step is done.
///
/// On a local filesystem it holds the directory through its lock file
/// ([`LocalManifests`]). Other object stores reject a concurrent writer with
/// a conditional PUT and need nothing held.
pub(crate) struct ManifestHold {
    /// Object store path of the held directory.
    directory: String,
    local: Option<HeldDirectory>,
    /// Unique suffix for permanent segment file names on object stores.
    token: String,
}

impl ManifestHold {
    /// Holds the manifest directory of one (tenant, namespace) or table.
    /// Fails with [`CompactError::ManifestLocked`] when `local` is given and
    /// another owner's lock on the directory has not run out.
    pub(crate) async fn take(
        local: Option<&LocalManifests>,
        base_path: &str,
        tenant_id: &str,
        namespace: &str,
        table: Option<&str>,
    ) -> Result<Self, CompactError> {
        crate::validate_location(tenant_id, namespace, table)?;
        let directory = manifest_dir(base_path, tenant_id, namespace, table);
        let local = match local {
            Some(local) => Some(local.hold(local.directory(&directory)).await?),
            None => None,
        };
        Ok(Self {
            directory,
            local,
            token: hold_token(),
        })
    }

    /// The held directory, on a local filesystem.
    pub(crate) fn local(&self) -> Option<&HeldDirectory> {
        self.local.as_ref()
    }

    /// The permanent file name produced for this attempt. Local files keep
    /// their established names and are published by atomic rename; on every
    /// other store the attempt token is part of the manifest path forever.
    /// The token goes before the extension, so `segment-000001.tok.bloom`
    /// still ends in `.bloom` for readers and tests that match the extension.
    pub(crate) fn published_path(&self, path: &str) -> String {
        if self.local.is_some() {
            path.to_string()
        } else {
            let name = path.rsplit('/').next().unwrap_or(path);
            match name.rsplit_once('.') {
                Some((stem, extension)) => {
                    let prefix_len = path.len() - name.len();
                    format!(
                        "{}.{}.{}",
                        &path[..prefix_len + stem.len()],
                        self.token,
                        extension
                    )
                }
                None => format!("{path}.{}", self.token),
            }
        }
    }

    /// Where to write a segment file. On a local filesystem this is a staged
    /// name only this hold uses and publish renames it to [`Self::published_path`].
    /// Elsewhere the unique permanent name is written directly, so a rejected
    /// writer cannot overwrite files named by another compactor's manifest.
    pub(crate) fn write_path(&self, path: &str) -> String {
        match &self.local {
            Some(held) => held.staged_path(path),
            None => self.published_path(path),
        }
    }

    /// The physical path of a file whose manifest path was already produced
    /// by [`Self::published_path`]. Used only to remove an unpublished file.
    pub(crate) fn written_path(&self, published_path: &str) -> String {
        match &self.local {
            Some(held) => held.staged_path(published_path),
            None => published_path.to_string(),
        }
    }
}

/// Reads the manifest for one (tenant, namespace), or `None` when nothing has
/// been compacted there yet.
pub async fn read_manifest(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    tenant_id: &str,
    namespace: &str,
) -> Result<Option<SegmentManifest>, CompactError> {
    crate::validate_location(tenant_id, namespace, None)?;
    read_manifest_at(store, &manifest_path(base_path, tenant_id, namespace, None)).await
}

/// Reads the manifest for one (tenant, namespace, table).
pub async fn read_record_manifest(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    tenant_id: &str,
    namespace: &str,
    table: &str,
) -> Result<Option<SegmentManifest>, CompactError> {
    crate::validate_location(tenant_id, namespace, Some(table))?;
    read_manifest_at(
        store,
        &manifest_path(base_path, tenant_id, namespace, Some(table)),
    )
    .await
}

async fn read_manifest_at(
    store: &Arc<dyn ObjectStore>,
    path: &str,
) -> Result<Option<SegmentManifest>, CompactError> {
    Ok(read_manifest_state_at(store, path)
        .await?
        .map(|(manifest, _)| manifest))
}

async fn read_manifest_state_at(
    store: &Arc<dyn ObjectStore>,
    path: &str,
) -> Result<Option<(SegmentManifest, UpdateVersion)>, CompactError> {
    match store.get(&Path::from(path)).await {
        Ok(result) => {
            let e_tag = result.meta.e_tag.clone();
            let version = result.meta.version.clone();
            let bytes = result.bytes().await?;
            let manifest: SegmentManifest = serde_json::from_slice(&bytes)?;
            Ok(Some((manifest, UpdateVersion { e_tag, version })))
        }
        Err(slatedb::object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Publishes a manifest with a generation check and a conditional PUT.
///
/// The caller must publish the generation it read; a publish whose base
/// generation is stale is rejected. Stores that implement conditional updates
/// (S3, in-memory) reject a concurrent writer atomically. Local filesystems do
/// not implement `PutMode::Update`, so the function falls back to a plain PUT
/// there, which does not protect against a concurrent writer: a compactor on
/// a local filesystem publishes through [`LocalManifests`] instead (see
/// [`crate::Compactor::with_local_manifests`]).
pub async fn publish_manifest(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    manifest: &SegmentManifest,
) -> Result<(), CompactError> {
    put_manifest(store, base_path, manifest).await?;
    crate::failpoint::hit(crate::failpoint::AFTER_MANIFEST_PUBLISH);
    Ok(())
}

/// Publishes a manifest whose directory the caller holds: through the lock
/// file, a temporary file and a rename on a local filesystem, and with a
/// conditional PUT elsewhere. Either way a stale generation is rejected.
pub(crate) async fn publish_held(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    manifest: &SegmentManifest,
    hold: &ManifestHold,
) -> Result<(), CompactError> {
    debug_assert_eq!(
        hold.directory,
        manifest_dir(
            base_path,
            &manifest.tenant_id,
            &manifest.namespace,
            manifest.table.as_deref()
        ),
        "a manifest is published under the hold of its own directory"
    );
    match hold.local() {
        Some(held) => held.publish(manifest).await?,
        None => put_manifest(store, base_path, manifest).await?,
    }
    crate::failpoint::hit(crate::failpoint::AFTER_MANIFEST_PUBLISH);
    Ok(())
}

async fn put_manifest(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    manifest: &SegmentManifest,
) -> Result<(), CompactError> {
    crate::validate_location(
        &manifest.tenant_id,
        &manifest.namespace,
        manifest.table.as_deref(),
    )?;
    let path = manifest_path(
        base_path,
        &manifest.tenant_id,
        &manifest.namespace,
        manifest.table.as_deref(),
    );
    let current = read_manifest_state_at(store, &path).await?;

    let (mut next, mode) = match current {
        Some((current, version)) => {
            if manifest.generation != current.generation {
                return Err(CompactError::ManifestConflict {
                    expected: manifest.generation,
                    actual: current.generation,
                });
            }
            let mut next = manifest.clone();
            next.generation = current.generation.saturating_add(1);
            (next, PutMode::Update(version))
        }
        None => {
            if manifest.generation != 0 {
                return Err(CompactError::ManifestConflict {
                    expected: 0,
                    actual: manifest.generation,
                });
            }
            let mut next = manifest.clone();
            next.generation = 1;
            (next, PutMode::Create)
        }
    };

    // A segment number this generation names is never given to another
    // segment, even after a later generation drops the segment.
    next.record_segment_numbers();
    let bytes = serde_json::to_vec(&next)?;
    let fallback = bytes.clone();
    let options = PutOptions {
        mode,
        ..PutOptions::default()
    };
    match store
        .put_opts(&Path::from(path.as_str()), bytes.into(), options)
        .await
    {
        Ok(_) => Ok(()),
        Err(ObjectStoreError::Precondition { .. } | ObjectStoreError::AlreadyExists { .. }) => {
            Err(CompactError::ManifestConflict {
                expected: manifest.generation,
                actual: next.generation,
            })
        }
        Err(ObjectStoreError::NotImplemented) => {
            store
                .put(&Path::from(path.as_str()), fallback.into())
                .await?;
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

fn manifest_path(base_path: &str, tenant_id: &str, namespace: &str, table: Option<&str>) -> String {
    let directory = manifest_dir(base_path, tenant_id, namespace, table);
    format!("{directory}/{MANIFEST_FILE}")
}

/// Object store path of the directory that holds a manifest and the segment
/// files it names.
fn manifest_dir(base_path: &str, tenant_id: &str, namespace: &str, table: Option<&str>) -> String {
    match table {
        Some(table) => format!("{base_path}/{tenant_id}/{namespace}/tables/{table}"),
        None => format!("{base_path}/{tenant_id}/{namespace}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;

    #[tokio::test]
    async fn publish_sets_and_increments_the_generation() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut manifest = SegmentManifest::new("tenant-1", "default");
        manifest.owner = "compactor-a".to_string();
        publish_manifest(&store, "base", &manifest)
            .await
            .expect("first publish should succeed");

        let first = read_manifest(&store, "base", "tenant-1", "default")
            .await
            .unwrap()
            .expect("manifest exists");
        assert_eq!(first.generation, 1);
        assert_eq!(first.owner, "compactor-a");

        let mut second = first.clone();
        second.watermark = Some("v1/t/tenant-1/ns/default/t/trace-1".to_string());
        publish_manifest(&store, "base", &second)
            .await
            .expect("second publish should succeed");

        let latest = read_manifest(&store, "base", "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest.generation, 2);
    }

    #[tokio::test]
    async fn a_stale_generation_cannot_overwrite_a_newer_manifest() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut initial = SegmentManifest::new("tenant-1", "default");
        initial.owner = "compactor-a".to_string();
        publish_manifest(&store, "base", &initial)
            .await
            .expect("initial publish should succeed");

        let stale = read_manifest(&store, "base", "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        let mut first = stale.clone();
        first.watermark = Some("first".to_string());
        publish_manifest(&store, "base", &first)
            .await
            .expect("first writer should succeed");

        let mut second = stale;
        second.watermark = Some("second".to_string());
        let error = publish_manifest(&store, "base", &second)
            .await
            .expect_err("stale writer must be rejected");

        assert!(matches!(error, CompactError::ManifestConflict { .. }));
        let latest = read_manifest(&store, "base", "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest.watermark.as_deref(), Some("first"));
        assert_eq!(latest.generation, 2);
    }
}

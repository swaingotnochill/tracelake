//! Caches and persists the inferred path schema for each namespace.

use crate::compactor::CompactError;
use crate::path_schema_store::{read_path_schema, write_path_schema};
use slatedb::object_store::ObjectStore;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use tracelake_core::{
    ExtractLimits, NamespaceSchema, PathDeclaration, PathSchemaError, Span, extract_paths,
};

/// The span collection. Trace documents get their own collection later.
const SPAN_COLLECTION: &str = "spans";
/// Bound the schema cache; persisted schemas are reread after a clear.
const MAX_CACHED_SCHEMAS: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SchemaKey {
    tenant_id: String,
    namespace: String,
}

/// Infers path schemas from spans and stores them beside their segments.
///
/// Observation is cached per `(tenant, namespace)`. A batch that does not add
/// a path or change a type does no object-store write. The cache is per
/// process; a second process can overwrite it until manifest fencing lands.
pub struct PathSchemaCatalog {
    store: Arc<dyn ObjectStore>,
    base_path: String,
    cache: RwLock<HashMap<SchemaKey, NamespaceSchema>>,
    locks: Mutex<HashMap<SchemaKey, Arc<Mutex<()>>>>,
    limits: ExtractLimits,
}

impl PathSchemaCatalog {
    /// Builds a catalog over one object store and segment base path.
    pub fn new(store: Arc<dyn ObjectStore>, base_path: impl Into<String>) -> Self {
        Self {
            store,
            base_path: base_path.into(),
            cache: RwLock::new(HashMap::new()),
            locks: Mutex::new(HashMap::new()),
            limits: ExtractLimits::default(),
        }
    }

    /// Observes every span's `attributes` and persists changed schemas.
    ///
    /// Spans may belong to several tenants or namespaces in one batch; each
    /// group is observed under its own lock. Observation is best-effort at the
    /// caller: a failure must not turn a durable span write into a failed
    /// request.
    pub async fn observe_spans(&self, spans: &[Span]) -> Result<(), CompactError> {
        let mut groups: HashMap<SchemaKey, Vec<&Span>> = HashMap::new();
        for span in spans {
            groups
                .entry(SchemaKey {
                    tenant_id: span.tenant_id.clone(),
                    namespace: span.namespace.clone(),
                })
                .or_default()
                .push(span);
        }

        for (key, spans) in groups {
            self.observe_group(&key, &spans).await?;
        }

        Ok(())
    }

    /// Declares or updates paths for one namespace and persists the result.
    pub async fn declare_paths(
        &self,
        tenant_id: &str,
        namespace: &str,
        declarations: &BTreeMap<String, PathDeclaration>,
    ) -> Result<NamespaceSchema, CompactError> {
        let key = SchemaKey {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
        };
        let lock = self.key_lock(&key).await;
        let _guard = lock.lock().await;

        let mut schema = self.load_schema(&key).await?;
        let mut changed = false;
        for (path, declaration) in declarations {
            changed |= schema.declare(path, declaration)?;
        }

        if changed {
            write_path_schema(&self.store, &self.base_path, &schema).await?;
        }
        self.cache_schema(key, schema.clone()).await;
        Ok(schema)
    }

    /// Reads one namespace's schema, loading it on a cache miss.
    pub async fn read_schema(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<Option<NamespaceSchema>, CompactError> {
        let key = SchemaKey {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
        };

        if let Some(schema) = self.cache.read().await.get(&key) {
            return Ok(Some(schema.clone()));
        }

        let schema = read_path_schema(
            &self.store,
            &self.base_path,
            tenant_id,
            namespace,
            SPAN_COLLECTION,
        )
        .await?;

        if let Some(schema) = &schema {
            self.cache_schema(key, schema.clone()).await;
        }

        Ok(schema)
    }

    async fn observe_group(&self, key: &SchemaKey, spans: &[&Span]) -> Result<(), CompactError> {
        let lock = self.key_lock(key).await;
        let _guard = lock.lock().await;

        let mut schema = self.load_schema(key).await?;
        let mut changed = false;

        for span in spans {
            let extracted = extract_paths("attributes", &span.attributes, &self.limits)
                .map_err(PathSchemaError::from)?;
            changed |= schema.observe(&extracted)?;
        }

        if changed {
            write_path_schema(&self.store, &self.base_path, &schema).await?;
        }

        // A namespace with no custom paths has no schema object. Caching an
        // empty schema would make a hot read disagree with a restart.
        if changed || !schema.paths.is_empty() {
            self.cache_schema(key.clone(), schema).await;
        }

        Ok(())
    }

    async fn load_schema(&self, key: &SchemaKey) -> Result<NamespaceSchema, CompactError> {
        if let Some(schema) = self.cache.read().await.get(key) {
            return Ok(schema.clone());
        }

        let schema = read_path_schema(
            &self.store,
            &self.base_path,
            &key.tenant_id,
            &key.namespace,
            SPAN_COLLECTION,
        )
        .await?;

        Ok(schema.unwrap_or_else(|| {
            NamespaceSchema::new(&key.tenant_id, &key.namespace, SPAN_COLLECTION)
        }))
    }

    async fn key_lock(&self, key: &SchemaKey) -> Arc<Mutex<()>> {
        let mut locks = self.locks.lock().await;
        locks
            .entry(key.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    async fn cache_schema(&self, key: SchemaKey, schema: NamespaceSchema) {
        let mut cache = self.cache.write().await;
        if cache.len() >= MAX_CACHED_SCHEMAS && !cache.contains_key(&key) {
            cache.clear();
        }
        cache.insert(key, schema);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use serde_json::{Value, json};
    use slatedb::object_store::memory::InMemory;
    use tracelake_core::{PathType, SpanStatus, SpanType};

    fn store() -> Arc<dyn ObjectStore> {
        Arc::new(InMemory::new())
    }

    fn span(tenant_id: &str, namespace: &str, attributes: Value) -> Span {
        Span {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            trace_id: "trace-1".to_string(),
            span_id: "span-1".to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: "step".to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            end_time: None,
            status: SpanStatus::Ok,
            attributes,
            input: None,
            output: None,
            tokens: None,
            cost_usd: None,
            model: None,
            provider: None,
            error: None,
            tags: Vec::new(),
            scores: Vec::new(),
        }
    }

    #[tokio::test]
    async fn observing_a_span_persists_its_paths() {
        let store = store();
        let catalog = PathSchemaCatalog::new(Arc::clone(&store), "base");

        catalog
            .observe_spans(&[span(
                "tenant-1",
                "default",
                json!({ "user_id": "u1", "score": 42 }),
            )])
            .await
            .unwrap();

        let schema = catalog
            .read_schema("tenant-1", "default")
            .await
            .unwrap()
            .expect("schema exists");
        assert_eq!(
            schema.path("attributes.user_id").unwrap().field_type,
            PathType::String
        );
        assert_eq!(
            schema.path("attributes.score").unwrap().field_type,
            PathType::I64
        );

        let reopened = PathSchemaCatalog::new(store, "base");
        let persisted = reopened
            .read_schema("tenant-1", "default")
            .await
            .unwrap()
            .expect("persisted schema exists");
        assert_eq!(persisted, schema);
    }

    #[tokio::test]
    async fn declarations_are_persisted_and_pin_the_type() {
        let store = store();
        let catalog = PathSchemaCatalog::new(Arc::clone(&store), "base");
        let declarations = BTreeMap::from([(
            "attributes.created_at".to_string(),
            PathDeclaration {
                field_type: Some(PathType::Timestamp),
                strict: true,
                ..PathDeclaration::default()
            },
        )]);

        let schema = catalog
            .declare_paths("tenant-1", "default", &declarations)
            .await
            .unwrap();
        let declared = schema.path("attributes.created_at").unwrap();
        assert_eq!(declared.field_type, PathType::Timestamp);
        assert!(declared.declared);
        assert!(declared.strict);

        catalog
            .observe_spans(&[span(
                "tenant-1",
                "default",
                json!({ "created_at": "2026-01-01T00:00:00Z" }),
            )])
            .await
            .unwrap();
        let schema = catalog
            .read_schema("tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        let declared = schema.path("attributes.created_at").unwrap();
        assert_eq!(declared.field_type, PathType::Timestamp);
        assert_eq!(declared.conflicts, 1);

        let reopened = PathSchemaCatalog::new(store, "base");
        let persisted = reopened
            .read_schema("tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted, schema);
    }

    #[tokio::test]
    async fn repeated_observations_do_not_change_the_version() {
        let catalog = PathSchemaCatalog::new(store(), "base");
        let spans = [span("tenant-1", "default", json!({ "user_id": "u1" }))];

        catalog.observe_spans(&spans).await.unwrap();
        let first = catalog
            .read_schema("tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        catalog.observe_spans(&spans).await.unwrap();
        let second = catalog
            .read_schema("tenant-1", "default")
            .await
            .unwrap()
            .unwrap();

        assert_eq!(first.version, second.version);
        assert_eq!(second.path("attributes.user_id").unwrap().observations, 2);
    }

    #[tokio::test]
    async fn widening_a_numeric_type_bumps_the_epoch_without_a_conflict() {
        let catalog = PathSchemaCatalog::new(store(), "base");
        catalog
            .observe_spans(&[span("tenant-1", "default", json!({ "score": 1 }))])
            .await
            .unwrap();
        catalog
            .observe_spans(&[span("tenant-1", "default", json!({ "score": 1.5 }))])
            .await
            .unwrap();

        let schema = catalog
            .read_schema("tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        let score = schema.path("attributes.score").unwrap();
        assert_eq!(score.field_type, PathType::F64);
        assert_eq!(score.epoch, 2);
        assert_eq!(score.conflicts, 0);
    }

    #[tokio::test]
    async fn incompatible_types_become_json_and_record_a_conflict() {
        let catalog = PathSchemaCatalog::new(store(), "base");
        catalog
            .observe_spans(&[span("tenant-1", "default", json!({ "value": 1 }))])
            .await
            .unwrap();
        catalog
            .observe_spans(&[span("tenant-1", "default", json!({ "value": "text" }))])
            .await
            .unwrap();

        let schema = catalog
            .read_schema("tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        let value = schema.path("attributes.value").unwrap();
        assert_eq!(value.field_type, PathType::Json);
        assert_eq!(value.conflicts, 1);
        assert!(!value.filterable);
    }

    #[tokio::test]
    async fn schemas_are_isolated_by_tenant_and_namespace() {
        let catalog = PathSchemaCatalog::new(store(), "base");
        catalog
            .observe_spans(&[
                span("tenant-1", "default", json!({ "user_id": "u1" })),
                span("tenant-2", "default", json!({ "account_id": "a1" })),
                span("tenant-1", "other", json!({ "session_id": "s1" })),
            ])
            .await
            .unwrap();

        assert!(
            catalog
                .read_schema("tenant-1", "default")
                .await
                .unwrap()
                .unwrap()
                .path("attributes.user_id")
                .is_some()
        );
        assert!(
            catalog
                .read_schema("tenant-2", "default")
                .await
                .unwrap()
                .unwrap()
                .path("attributes.account_id")
                .is_some()
        );
        assert!(
            catalog
                .read_schema("tenant-1", "other")
                .await
                .unwrap()
                .unwrap()
                .path("attributes.session_id")
                .is_some()
        );
        assert!(
            catalog
                .read_schema("tenant-1", "default")
                .await
                .unwrap()
                .unwrap()
                .path("attributes.account_id")
                .is_none()
        );
    }

    #[tokio::test]
    async fn spans_without_attributes_do_not_create_a_schema() {
        let catalog = PathSchemaCatalog::new(store(), "base");
        catalog
            .observe_spans(&[span("tenant-1", "default", Value::Null)])
            .await
            .unwrap();

        assert_eq!(
            catalog.read_schema("tenant-1", "default").await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn an_absent_namespace_reads_as_none() {
        let catalog = PathSchemaCatalog::new(store(), "base");
        assert_eq!(
            catalog.read_schema("tenant-1", "default").await.unwrap(),
            None
        );
    }
}

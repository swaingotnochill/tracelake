//! Object-store registry for per-namespace path schemas.

use crate::compactor::CompactError;
use slatedb::object_store::{ObjectStore, path::Path};
use std::sync::Arc;
use tracelake_core::NamespaceSchema;

/// Path schema objects live beside the collection's segments.
pub(crate) fn path_schema_path(
    base_path: &str,
    tenant_id: &str,
    namespace: &str,
    collection: &str,
) -> String {
    format!("{base_path}/{tenant_id}/{namespace}/{collection}/schema.json")
}

/// Reads and re-validates the inferred path schema for one collection.
pub async fn read_path_schema(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    tenant_id: &str,
    namespace: &str,
    collection: &str,
) -> Result<Option<NamespaceSchema>, CompactError> {
    crate::validate_location(tenant_id, namespace, None)?;
    tracelake_core::validate_path_segment("collection", collection)?;
    let path = path_schema_path(base_path, tenant_id, namespace, collection);

    match store.get(&Path::from(path.as_str())).await {
        Ok(result) => {
            let bytes = result.bytes().await?;
            let schema: NamespaceSchema = serde_json::from_slice(&bytes)?;
            schema.validate_shape()?;
            Ok(Some(schema))
        }
        Err(slatedb::object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Writes a validated path schema for one collection.
pub async fn write_path_schema(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    schema: &NamespaceSchema,
) -> Result<(), CompactError> {
    schema.validate_shape()?;
    crate::validate_location(&schema.tenant_id, &schema.namespace, None)?;
    tracelake_core::validate_path_segment("collection", &schema.collection)?;

    let path = path_schema_path(
        base_path,
        &schema.tenant_id,
        &schema.namespace,
        &schema.collection,
    );
    let bytes = serde_json::to_vec(schema)?;
    store.put(&Path::from(path.as_str()), bytes.into()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use slatedb::object_store::memory::InMemory;
    use tracelake_core::{ExtractLimits, PathType, extract_paths};

    fn store() -> Arc<dyn ObjectStore> {
        Arc::new(InMemory::new())
    }

    #[tokio::test]
    async fn an_absent_schema_reads_as_none() {
        let found = read_path_schema(&store(), "base", "tenant-1", "default", "spans")
            .await
            .expect("read should succeed");

        assert_eq!(found, None);
    }

    #[tokio::test]
    async fn a_schema_round_trips() {
        let store = store();
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        let extracted = extract_paths(
            "attributes",
            &json!({ "user_id": "u1", "score": 0.5 }),
            &ExtractLimits::default(),
        )
        .unwrap();
        schema.observe(&extracted).unwrap();

        write_path_schema(&store, "base", &schema)
            .await
            .expect("write should succeed");
        let found = read_path_schema(&store, "base", "tenant-1", "default", "spans")
            .await
            .expect("read should succeed");

        assert_eq!(found, Some(schema));
    }

    #[tokio::test]
    async fn schemas_are_isolated_by_tenant_namespace_and_collection() {
        let store = store();
        let schema = NamespaceSchema::new("tenant-1", "default", "spans");
        write_path_schema(&store, "base", &schema).await.unwrap();

        for (tenant, namespace, collection) in [
            ("tenant-2", "default", "spans"),
            ("tenant-1", "other", "spans"),
            ("tenant-1", "default", "traces"),
        ] {
            let found = read_path_schema(&store, "base", tenant, namespace, collection)
                .await
                .unwrap();
            assert_eq!(found, None, "{tenant}/{namespace}/{collection}");
        }
    }

    #[tokio::test]
    async fn a_stored_schema_with_an_invalid_path_is_rejected_on_read() {
        let store = store();
        let path = path_schema_path("base", "tenant-1", "default", "spans");
        let mut value =
            serde_json::to_value(NamespaceSchema::new("tenant-1", "default", "spans")).unwrap();
        value["paths"]["attributes.user_id"] = json!({
            "path": "attributes.user_id",
            "field_type": "string",
            "max_indexed_bytes": 0,
            "epoch": 1
        });
        store
            .put(
                &Path::from(path.as_str()),
                serde_json::to_vec(&value).unwrap().into(),
            )
            .await
            .unwrap();

        let error = read_path_schema(&store, "base", "tenant-1", "default", "spans")
            .await
            .expect_err("invalid stored schema must be refused");

        assert!(matches!(error, CompactError::PathSchema(_)));
    }

    #[tokio::test]
    async fn a_declared_type_survives_the_round_trip() {
        let store = store();
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        let mut path =
            tracelake_core::PathSchema::inferred("attributes.created_at", PathType::String);
        path.field_type = PathType::Timestamp;
        path.declared = true;
        path.filterable = true;
        path.sortable = true;
        path.group_by = true;
        schema.paths.insert(path.path.clone(), path);

        write_path_schema(&store, "base", &schema).await.unwrap();
        let found = read_path_schema(&store, "base", "tenant-1", "default", "spans")
            .await
            .unwrap()
            .expect("schema exists");

        assert_eq!(
            found.path("attributes.created_at").unwrap().field_type,
            PathType::Timestamp
        );
        assert!(found.path("attributes.created_at").unwrap().declared);
    }
}

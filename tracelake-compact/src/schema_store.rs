use crate::compactor::CompactError;
use crate::manifest_lock::LocalManifests;
use crate::manifest_writer::ManifestHold;
use slatedb::object_store::{
    Error as ObjectStoreError, ObjectStore, PutMode, PutOptions, UpdateVersion, path::Path,
};
use std::sync::Arc;
use tracelake_core::TableSchema;

/// Schema objects live beside the table's segments, one per table.
pub(crate) fn schema_path(
    base_path: &str,
    tenant_id: &str,
    namespace: &str,
    table: &str,
) -> String {
    format!("{base_path}/{tenant_id}/{namespace}/tables/{table}/schema.json")
}

/// Reads and re-validates the registered schema for one table.
pub async fn read_schema(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    tenant_id: &str,
    namespace: &str,
    table: &str,
) -> Result<Option<TableSchema>, CompactError> {
    crate::validate_location(tenant_id, namespace, Some(table))?;
    read_schema_state(store, base_path, tenant_id, namespace, table)
        .await
        .map(|state| state.map(|(schema, _)| schema))
}

/// Reads a schema together with the object version its next update must name.
async fn read_schema_state(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    tenant_id: &str,
    namespace: &str,
    table: &str,
) -> Result<Option<(TableSchema, UpdateVersion)>, CompactError> {
    crate::validate_location(tenant_id, namespace, Some(table))?;
    let path = schema_path(base_path, tenant_id, namespace, table);

    match store.get(&Path::from(path.as_str())).await {
        Ok(result) => {
            let version = UpdateVersion {
                e_tag: result.meta.e_tag.clone(),
                version: result.meta.version.clone(),
            };
            let bytes = result.bytes().await?;
            let schema: TableSchema = serde_json::from_slice(&bytes)?;
            schema.validate_shape()?;
            Ok(Some((schema, version)))
        }
        Err(slatedb::object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Writes one schema conditionally. Without a local hold, unsupported
/// conditional updates are errors rather than an unsafe unconditional write.
async fn write_schema_version(
    store: &Arc<dyn ObjectStore>,
    path: &str,
    schema: &TableSchema,
    version: Option<UpdateVersion>,
    local_hold: bool,
) -> Result<(), CompactError> {
    let bytes = serde_json::to_vec(schema)?;
    let options = PutOptions {
        mode: version.map_or(PutMode::Create, PutMode::Update),
        ..PutOptions::default()
    };
    let location = Path::from(path);
    match store
        .put_opts(&location, bytes.clone().into(), options)
        .await
    {
        Ok(_) => Ok(()),
        Err(ObjectStoreError::Precondition { .. } | ObjectStoreError::AlreadyExists { .. }) => {
            Err(CompactError::SchemaConflict {
                table: schema.table.clone(),
            })
        }
        Err(ObjectStoreError::NotImplemented) if local_hold => {
            // LocalManifests serializes every schema writer and compaction in
            // this directory, so this plain write cannot race another writer.
            store.put(&location, bytes.into()).await?;
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

/// Registers a table schema and returns the version the registry now holds.
///
/// An identical shape returns the existing schema. A compatible shape is
/// stored as the next version, so packs written under earlier versions stay
/// readable. An incompatible shape is refused.
pub async fn put_schema(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    tenant_id: &str,
    namespace: &str,
    schema: &TableSchema,
) -> Result<TableSchema, CompactError> {
    put_schema_with(store, base_path, tenant_id, namespace, schema, None).await
}

/// [`put_schema`] for a store that may be a local filesystem: a change of
/// field types rewrites the table's segments and publishes its manifest,
/// which on a local filesystem goes through the table's lock file, like
/// every publish (see [`crate::Compactor::with_local_manifests`]).
pub async fn put_schema_with(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    tenant_id: &str,
    namespace: &str,
    schema: &TableSchema,
    local: Option<&LocalManifests>,
) -> Result<TableSchema, CompactError> {
    schema.validate_shape()?;
    crate::validate_location(tenant_id, namespace, Some(&schema.table))?;
    let hold =
        ManifestHold::take(local, base_path, tenant_id, namespace, Some(&schema.table)).await?;
    let current = read_schema_state(store, base_path, tenant_id, namespace, &schema.table).await?;
    #[cfg(test)]
    tokio::task::yield_now().await;
    let (next, version) = match current {
        None => {
            let mut first = schema.clone();
            first.version = 1;
            (first, None)
        }
        Some((existing, version)) => {
            if existing.same_shape(schema) {
                return Ok(existing);
            }
            existing.evolve(schema)?;
            let mut next = schema.clone();
            next.version = existing.version.checked_add(1).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "schema version overflow")
            })?;

            if !existing.type_changes(schema).is_empty() {
                let mut compactor = crate::record_compactor::RecordCompactor::new(
                    Arc::clone(store),
                    base_path.to_string(),
                );
                if let Some(local) = local {
                    compactor = compactor.with_local_manifests(local.clone());
                }
                compactor
                    .migrate_held(tenant_id, namespace, &next.table, &next, &hold)
                    .await?;
            }
            (next, Some(version))
        }
    };

    let path = schema_path(base_path, tenant_id, namespace, &next.table);
    write_schema_version(store, &path, &next, version, hold.local().is_some()).await?;
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use slatedb::object_store::memory::InMemory;
    use tracelake_core::{EvolutionError, FieldType};

    fn notes_schema() -> TableSchema {
        TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("body", FieldType::String)
            .primary_key("id")
            .build()
            .expect("schema builds")
    }

    fn store() -> Arc<dyn ObjectStore> {
        Arc::new(InMemory::new())
    }

    #[tokio::test]
    async fn concurrent_schema_updates_reject_the_stale_writer() {
        let store = store();
        put_schema(&store, "base", "tenant-1", "default", &notes_schema())
            .await
            .expect("first put should succeed");
        let evolve = |field| {
            TableSchema::builder("notes")
                .field("id", FieldType::String)
                .field("body", FieldType::String)
                .field(field, FieldType::String)
                .primary_key("id")
                .build()
                .unwrap()
        };
        let author = evolve("author");
        let editor = evolve("editor");
        let (first, second) = tokio::join!(
            put_schema(&store, "base", "tenant-1", "default", &author),
            put_schema(&store, "base", "tenant-1", "default", &editor),
        );

        let outcomes = [first, second];
        assert_eq!(
            outcomes
                .iter()
                .filter(|result| matches!(result, Err(CompactError::SchemaConflict { .. })))
                .count(),
            1,
            "exactly one stale writer is rejected: {outcomes:?}"
        );
        let winner = outcomes
            .into_iter()
            .find_map(Result::ok)
            .expect("one update wins");
        assert_eq!(winner.version, 2);
        assert_eq!(
            read_schema(&store, "base", "tenant-1", "default", "notes")
                .await
                .unwrap(),
            Some(winner)
        );
    }

    #[tokio::test]
    async fn absent_schema_reads_as_none() {
        let store = store();

        let found = read_schema(&store, "base", "tenant-1", "default", "notes")
            .await
            .expect("read should succeed");

        assert_eq!(found, None);
    }

    #[tokio::test]
    async fn the_first_registration_is_version_one() {
        let store = store();

        let registered = put_schema(&store, "base", "tenant-1", "default", &notes_schema())
            .await
            .expect("put should succeed");
        let found = read_schema(&store, "base", "tenant-1", "default", "notes")
            .await
            .expect("read should succeed");

        assert_eq!(registered.version, 1);
        assert_eq!(found, Some(registered));
    }

    #[tokio::test]
    async fn an_identical_shape_is_a_no_op() {
        let store = store();
        let first = put_schema(&store, "base", "tenant-1", "default", &notes_schema())
            .await
            .expect("first put should succeed");
        let second = put_schema(&store, "base", "tenant-1", "default", &notes_schema())
            .await
            .expect("identical put should be a no-op");

        assert_eq!(first, second);
    }

    #[tokio::test]
    async fn an_added_optional_field_becomes_the_next_version() {
        let store = store();
        put_schema(&store, "base", "tenant-1", "default", &notes_schema())
            .await
            .expect("first put should succeed");

        let evolved = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("body", FieldType::String)
            .field("author", FieldType::String)
            .primary_key("id")
            .build()
            .unwrap();
        let registered = put_schema(&store, "base", "tenant-1", "default", &evolved)
            .await
            .expect("a compatible shape should evolve");

        assert_eq!(registered.version, 2);
        assert_eq!(
            read_schema(&store, "base", "tenant-1", "default", "notes")
                .await
                .unwrap(),
            Some(registered)
        );
    }

    #[tokio::test]
    async fn a_dropped_field_is_allowed() {
        let store = store();
        let with_body = notes_schema();
        put_schema(&store, "base", "tenant-1", "default", &with_body)
            .await
            .unwrap();

        let without_body = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .primary_key("id")
            .build()
            .unwrap();
        let registered = put_schema(&store, "base", "tenant-1", "default", &without_body)
            .await
            .expect("dropping a field should evolve");

        assert_eq!(registered.version, 2);
        assert!(registered.field("body").is_none());
    }

    #[tokio::test]
    async fn a_type_change_is_accepted_and_a_bare_required_field_is_refused() {
        let store = store();
        put_schema(&store, "base", "tenant-1", "default", &notes_schema())
            .await
            .unwrap();

        let retyped = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("body", FieldType::I64)
            .primary_key("id")
            .build()
            .unwrap();
        let registered = put_schema(&store, "base", "tenant-1", "default", &retyped)
            .await
            .expect("a type change is accepted and migrated");
        assert_eq!(registered.version, 2);
        assert_eq!(
            registered.field("body").map(|field| field.field_type),
            Some(FieldType::I64)
        );

        let added_required = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("body", FieldType::String)
            .required_field("author", FieldType::String)
            .primary_key("id")
            .build()
            .unwrap();
        let error = put_schema(&store, "base", "tenant-1", "default", &added_required)
            .await
            .expect_err("a required field without a default must be refused");
        assert!(matches!(
            error,
            CompactError::Evolution(EvolutionError::RequiredWithoutDefault { .. })
        ));
    }

    #[tokio::test]
    async fn a_required_field_with_a_default_evolves() {
        let store = store();
        put_schema(&store, "base", "tenant-1", "default", &notes_schema())
            .await
            .unwrap();

        let with_default = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("body", FieldType::String)
            .required_field_with_default("author", FieldType::String, json!("unknown"))
            .primary_key("id")
            .build()
            .unwrap();
        let registered = put_schema(&store, "base", "tenant-1", "default", &with_default)
            .await
            .expect("a defaulted required field should evolve");

        assert_eq!(registered.version, 2);
        assert_eq!(
            registered
                .field("author")
                .and_then(|field| field.default.clone()),
            Some(json!("unknown"))
        );
    }

    #[tokio::test]
    async fn schemas_are_isolated_by_tenant_namespace_and_table() {
        let store = store();
        put_schema(&store, "base", "tenant-1", "default", &notes_schema())
            .await
            .expect("put should succeed");

        for (tenant, namespace, table) in [
            ("tenant-2", "default", "notes"),
            ("tenant-1", "other", "notes"),
            ("tenant-1", "default", "other"),
        ] {
            let found = read_schema(&store, "base", tenant, namespace, table)
                .await
                .expect("read should succeed");
            assert_eq!(found, None, "{tenant}/{namespace}/{table}");
        }
    }

    #[tokio::test]
    async fn a_stored_schema_with_a_foreign_primary_key_is_rejected_on_read() {
        let store = store();
        let path = schema_path("base", "tenant-1", "default", "notes");
        let mut value = serde_json::to_value(notes_schema()).unwrap();
        value["fields"][0]["field_type"] = serde_json::json!("i64");
        store
            .put(
                &Path::from(path.as_str()),
                serde_json::to_vec(&value).unwrap().into(),
            )
            .await
            .unwrap();

        let error = read_schema(&store, "base", "tenant-1", "default", "notes")
            .await
            .expect_err("invalid stored schema must be refused");

        assert!(matches!(error, CompactError::Schema(_)));
    }
}

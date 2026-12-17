//! Lists the (tenant, namespace) directories of the segment store. Compacted
//! span segments, record tables and their schemas, and path schemas all live
//! under `{base_path}/{tenant_id}/{namespace}/`.

use crate::compactor::CompactError;
use slatedb::object_store::{ObjectStore, path::Path, path::PathPart};
use std::collections::BTreeSet;
use std::sync::Arc;
use tracelake_core::validate_path_segment;

/// Length of one `%XX` escape in an object store path part.
const PERCENT_ESCAPE_LEN: usize = 3;

/// Radix of the two digits in a `%XX` escape.
const HEX_RADIX: u32 = 16;

/// Lists every (tenant, namespace) that has at least one object under the
/// segment root, limited to one tenant when given. Uses delimiter listings
/// only; no object is read.
pub async fn list_namespace_dirs(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    tenant_id: Option<&str>,
) -> Result<BTreeSet<(String, String)>, CompactError> {
    let tenants = match tenant_id {
        Some(tenant_id) => {
            validate_path_segment("tenant_id", tenant_id)?;
            vec![tenant_id.to_string()]
        }
        None => child_names(store, &Path::from(base_path)).await?,
    };

    let mut namespaces = BTreeSet::new();
    for tenant in tenants {
        let tenant_dir = Path::from(base_path).child(tenant.as_str());
        for namespace in child_names(store, &tenant_dir).await? {
            namespaces.insert((tenant.clone(), namespace));
        }
    }

    Ok(namespaces)
}

/// Lists the tables of one namespace that have at least one object in the
/// segment store: a schema, a manifest, or a segment file.
pub async fn list_table_dirs(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    tenant_id: &str,
    namespace: &str,
) -> Result<Vec<String>, CompactError> {
    crate::validate_location(tenant_id, namespace, None)?;
    let tables_dir = Path::from(base_path)
        .child(tenant_id)
        .child(namespace)
        .child("tables");
    child_names(store, &tables_dir).await
}

/// Names of the directories directly under `parent`. Names that are not
/// valid identifiers are skipped: TraceLake never wrote them.
async fn child_names(
    store: &Arc<dyn ObjectStore>,
    parent: &Path,
) -> Result<Vec<String>, CompactError> {
    let listing = store.list_with_delimiter(Some(parent)).await?;

    Ok(listing
        .common_prefixes
        .iter()
        .filter_map(|dir| dir.filename())
        .filter_map(decode_part)
        .filter(|name| validate_path_segment("namespace", name).is_ok())
        .collect())
}

/// Reverses the percent encoding an object store applies to one path part.
/// Returns `None` unless encoding the result again gives back `encoded`.
pub(crate) fn decode_part(encoded: &str) -> Option<String> {
    let bytes = encoded.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;

    while index < bytes.len() {
        if bytes[index] == b'%' {
            let digits = encoded.get(index + 1..index + PERCENT_ESCAPE_LEN)?;
            decoded.push(u8::from_str_radix(digits, HEX_RADIX).ok()?);
            index += PERCENT_ESCAPE_LEN;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }

    let name = String::from_utf8(decoded).ok()?;
    (PathPart::from(name.as_str()).as_ref() == encoded).then_some(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;

    const BASE: &str = "tracelake/segments";

    async fn put(store: &Arc<dyn ObjectStore>, parts: &[&str]) {
        let path = parts
            .iter()
            .fold(Path::from(BASE), |path, part| path.child(*part));
        store
            .put(&path, "{}".into())
            .await
            .expect("object should write");
    }

    fn pairs(items: &[(&str, &str)]) -> BTreeSet<(String, String)> {
        items
            .iter()
            .map(|(tenant, namespace)| (tenant.to_string(), namespace.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn an_empty_store_lists_nothing() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let listed = list_namespace_dirs(&store, BASE, None).await.expect("list");

        assert!(listed.is_empty());
    }

    #[tokio::test]
    async fn segments_tables_and_schemas_each_mark_a_namespace() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        put(&store, &["t1", "prod", "manifest.json"]).await;
        put(&store, &["t1", "prod", "segment-000001.parquet"]).await;
        put(&store, &["t1", "evals", "tables", "runs", "schema.json"]).await;
        put(&store, &["t2", "dev", "spans", "schema.json"]).await;
        put(&store, &["t2", "a#b", "manifest.json"]).await;
        store
            .put(
                &Path::from("tracelake/other/t3/x/manifest.json"),
                "{}".into(),
            )
            .await
            .expect("object should write");

        let all = list_namespace_dirs(&store, BASE, None).await.expect("list");
        assert_eq!(
            all,
            pairs(&[
                ("t1", "evals"),
                ("t1", "prod"),
                ("t2", "a#b"),
                ("t2", "dev")
            ])
        );

        let one = list_namespace_dirs(&store, BASE, Some("t2"))
            .await
            .expect("list");
        assert_eq!(one, pairs(&[("t2", "a#b"), ("t2", "dev")]));
        assert!(list_namespace_dirs(&store, BASE, Some("..")).await.is_err());

        put(
            &store,
            &["t1", "evals", "tables", "scores", "manifest.json"],
        )
        .await;
        let mut tables = list_table_dirs(&store, BASE, "t1", "evals")
            .await
            .expect("list");
        tables.sort();
        assert_eq!(tables, ["runs", "scores"]);
        let none = list_table_dirs(&store, BASE, "t1", "prod").await;
        assert!(none.expect("list").is_empty());
    }

    #[test]
    fn path_parts_decode_only_when_they_round_trip() {
        assert_eq!(decode_part("plain").as_deref(), Some("plain"));
        assert_eq!(decode_part("a%23b").as_deref(), Some("a#b"));
        assert_eq!(decode_part("a%2"), None);
        assert_eq!(decode_part("a%zzb"), None);
        assert_eq!(decode_part("%61"), None);
    }
}

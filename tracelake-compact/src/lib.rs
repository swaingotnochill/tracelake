//! Compaction: reads hot spans and records from SlateDB and writes immutable
//! segments to an object store.

pub mod bloom_writer;
pub mod column_writer;
pub mod compactor;
pub mod manifest_writer;
pub mod path_schema_catalog;
pub mod path_schema_store;
pub mod record_compactor;
pub mod record_pack_reader;
pub mod record_stats_writer;
pub mod schema_store;
pub mod stats_writer;
pub mod text_indexer;
pub mod trace_pack_writer;

pub use bloom_writer::{build_record_bloom, build_segment_bloom};
pub use column_writer::{build_record_batch, build_span_batch, encode_parquet};
pub use compactor::{CompactError, Compactor, TraceGroup, group_spans};
pub use manifest_writer::{publish_manifest, read_manifest, read_record_manifest};
pub use path_schema_catalog::PathSchemaCatalog;
pub use path_schema_store::{read_path_schema, write_path_schema};
pub use record_compactor::{RecordCompactor, RecordGroup, collect_record_groups};
pub use record_pack_reader::RecordPackReader;
pub use record_stats_writer::build_record_stats;
pub use schema_store::{put_schema, read_schema};
pub use stats_writer::build_segment_stats;
pub use text_indexer::{
    CachedTextIndex, MAX_INDEXED_TEXT_BYTES, TextIndexError, build_cached_text_index,
    build_cached_text_index_with_paths, build_text_index, build_text_index_with_paths,
    search_index, search_path_index, search_path_text_index, search_text_index,
};
pub use trace_pack_writer::TracePackWriter;

/// Identity of one compactor process for manifest fencing.
pub(crate) fn owner_token() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    format!("{}-{nanos}", std::process::id())
}

pub(crate) fn validate_location(
    tenant_id: &str,
    namespace: &str,
    table: Option<&str>,
) -> Result<(), CompactError> {
    tracelake_core::validate_path_segment("tenant_id", tenant_id)?;
    tracelake_core::validate_path_segment("namespace", namespace)?;
    if let Some(table) = table {
        tracelake_core::validate_path_segment("table", table)?;
    }

    Ok(())
}

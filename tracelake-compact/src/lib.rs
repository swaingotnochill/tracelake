//! Compaction: reads hot spans and records from SlateDB and writes immutable
//! segments to an object store.

pub mod bloom_writer;
pub mod column_writer;
pub mod compactor;
pub mod failpoint;
pub mod lifecycle;
pub mod manifest_lock;
pub mod manifest_writer;
pub mod namespace_dirs;
pub mod orphan_cleaner;
pub mod path_schema_catalog;
pub mod path_schema_store;
pub mod record_compactor;
pub mod record_pack_reader;
pub mod record_stats_writer;
pub mod retention;
pub mod schema_store;
pub mod stats_writer;
pub mod summary_backfill;
pub mod text_indexer;
pub mod trace_pack_writer;

pub use bloom_writer::{build_record_bloom, build_segment_bloom};
pub use column_writer::{build_record_batch, build_span_batch, encode_parquet};
pub use compactor::{CompactError, Compactor, TraceGroup, group_spans};
pub use lifecycle::{Event as LifecycleEvent, Lifecycle, LifecycleError, Phase as LifecyclePhase};
pub use manifest_lock::{LocalManifests, process_owner};
pub use manifest_writer::{publish_manifest, read_manifest, read_record_manifest};
pub use namespace_dirs::{list_namespace_dirs, list_table_dirs};
pub use orphan_cleaner::{DEFAULT_ORPHAN_GRACE, OrphanReport, clean_orphans};
pub use path_schema_catalog::PathSchemaCatalog;
pub use path_schema_store::{read_path_schema, write_path_schema};
pub use record_compactor::{RecordCompactor, RecordGroup, collect_record_groups};
pub use record_pack_reader::RecordPackReader;
pub use record_stats_writer::build_record_stats;
pub use retention::compacted_traces;
pub use schema_store::{put_schema, put_schema_with, read_schema};
pub use stats_writer::{build_segment_stats, fill_summary_stats};
pub use summary_backfill::{PackSummary, build_summary_from_pack};
pub use text_indexer::{
    CachedTextIndex, MAX_INDEXED_TEXT_BYTES, MAX_TEXT_QUERY_BYTES, MAX_TEXT_QUERY_DEPTH,
    MAX_TEXT_QUERY_GROUPS, SPAN_ORD_FIELD, TRACE_ORD_FIELD, TextHit, TextIndexError,
    build_cached_text_index, build_cached_text_index_with_paths, build_text_index,
    build_text_index_with_paths, check_text_query_limits, create_ram_text_index, has_ordinals,
    open_text_index, parse_text_query, replace_trace_documents, search_index, search_ordinals,
    search_path_index, search_path_text_index, search_span_ids, search_text_index,
    validate_text_query,
};
pub use trace_pack_writer::TracePackWriter;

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

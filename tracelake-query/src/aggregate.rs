//! `aggregate_records()` and `aggregate_spans()`: grouped metrics over the
//! Parquet column files that compaction writes beside each segment.

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, LargeStringArray, StringArray,
    StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use slatedb::object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use tempfile::TempDir;
use tracelake_compact::read_record_manifest;
#[cfg(test)]
use tracelake_compact::{build_span_batch, encode_parquet};
use tracelake_core::{
    FieldType, NamespaceSchema, PathColumn, PathIndex, PathType, SegmentEntry, SegmentFileKind,
    Span, TableSchema,
};

use crate::merge::merge_spans;
use crate::path_filter::{FilterScope, PathFilter, PathOperator, PathPredicate};
use crate::trace_fetch::{QueryError, TraceLakeReader, deleted_ids};
use crate::trace_search::layers::LayerIndex;

pub const DEFAULT_AGGREGATE_LIMIT: usize = 100;
/// Total encoded segment bytes plus hot Arrow memory one aggregate may read.
const MAX_AGGREGATE_INPUT_BYTES: u64 = 512 * 1024 * 1024;
/// Total rows across segment files and hot batches one aggregate may read.
const MAX_AGGREGATE_ROWS: usize = 5_000_000;
const _: () = assert!(MAX_AGGREGATE_INPUT_BYTES > 0 && MAX_AGGREGATE_ROWS > 0);
/// Most trace ids written as an `IN` list in a segment query. Larger sets use
/// a registered candidate table instead of growing the SQL text without bound.
const MAX_LITERAL_TRACE_IDS: usize = 128;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AggregateRequest {
    #[serde(default)]
    pub group_by: Vec<String>,
    #[serde(default)]
    pub metrics: Vec<AggregateMetric>,
    /// Optional custom-path filter. Supported for span aggregation only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<PathFilter>,
    /// Maximum number of groups returned. Effective limits are clamped to
    /// `1..=1000`, so zero means one.
    #[serde(default = "default_limit")]
    pub limit: usize,
}

fn default_limit() -> usize {
    DEFAULT_AGGREGATE_LIMIT
}

impl Default for AggregateRequest {
    fn default() -> Self {
        Self {
            group_by: Vec::new(),
            metrics: vec![AggregateMetric::Count],
            filter: None,
            limit: DEFAULT_AGGREGATE_LIMIT,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AggregateMetric {
    Count,
    Sum { field: String },
    Avg { field: String },
    Min { field: String },
    Max { field: String },
    P50 { field: String },
    P95 { field: String },
    P99 { field: String },
}

impl AggregateMetric {
    fn field(&self) -> Option<&str> {
        match self {
            AggregateMetric::Count => None,
            AggregateMetric::Sum { field }
            | AggregateMetric::Avg { field }
            | AggregateMetric::Min { field }
            | AggregateMetric::Max { field }
            | AggregateMetric::P50 { field }
            | AggregateMetric::P95 { field }
            | AggregateMetric::P99 { field } => Some(field),
        }
    }

    fn alias(&self) -> String {
        match self {
            AggregateMetric::Count => "count".to_string(),
            AggregateMetric::Sum { field } => format!("sum_{field}"),
            AggregateMetric::Avg { field } => format!("avg_{field}"),
            AggregateMetric::Min { field } => format!("min_{field}"),
            AggregateMetric::Max { field } => format!("max_{field}"),
            AggregateMetric::P50 { field } => format!("p50_{field}"),
            AggregateMetric::P95 { field } => format!("p95_{field}"),
            AggregateMetric::P99 { field } => format!("p99_{field}"),
        }
    }

    fn expression(&self) -> String {
        // Path fields contain dots, so the alias must be quoted as well.
        let alias = quote(&self.alias());
        match self {
            AggregateMetric::Count => format!("count(*) AS {alias}"),
            AggregateMetric::Sum { field } => {
                format!("sum({}) AS {alias}", quote(field))
            }
            AggregateMetric::Avg { field } => {
                format!("avg({}) AS {alias}", quote(field))
            }
            AggregateMetric::Min { field } => {
                format!("min({}) AS {alias}", quote(field))
            }
            AggregateMetric::Max { field } => {
                format!("max({}) AS {alias}", quote(field))
            }
            AggregateMetric::P50 { field } => {
                format!("approx_percentile_cont({}, 0.5) AS {alias}", quote(field))
            }
            AggregateMetric::P95 { field } => {
                format!("approx_percentile_cont({}, 0.95) AS {alias}", quote(field))
            }
            AggregateMetric::P99 { field } => {
                format!("approx_percentile_cont({}, 0.99) AS {alias}", quote(field))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AggregateResult {
    pub rows: Vec<BTreeMap<String, Value>>,
    pub scanned_segments: u64,
    pub pruned_segments: u64,
}

struct AggregateInput {
    files: Vec<String>,
    hot_batches: Vec<RecordBatch>,
    scanned_segments: u64,
    pruned_segments: u64,
    /// Identity columns of a row. Of the rows with one identity the newest
    /// copy counts, as in a fetch: the hot copy, else the copy in the
    /// latest segment of the manifest.
    dedupe_key: Option<Vec<String>>,
    /// A column that orders the copies of one identity inside one segment
    /// or inside the hot store, the greatest value being the newest. Spans
    /// have one: a span sent again with a later start time is stored beside
    /// its earlier copy.
    dedupe_order: Option<&'static str>,
    /// When set, only rows whose `trace_id` is in this set take part in the
    /// aggregate. Used when a path filter already proved the matching traces
    /// and the segment columns can answer the aggregate directly.
    include_traces: Option<BTreeSet<String>>,
    /// Record defaults used when an older segment lacks a declared column.
    record_defaults: Option<TableSchema>,
}

impl TraceLakeReader {
    pub async fn aggregate_records(
        &self,
        tenant_id: &str,
        namespace: &str,
        table: &str,
        request: &AggregateRequest,
    ) -> Result<AggregateResult, QueryError> {
        let schema = self.load_schema(tenant_id, namespace, table).await?;
        let columns = record_columns(&schema);
        validate_request(request, &columns)?;
        if request.filter.is_some() {
            return Err(aggregate_error(
                "path filters are only supported for span aggregation",
            ));
        }

        let (schema, columns) = (&schema, &columns);
        self.read_beside_compaction(
            || async move {
                let hot = self.hot_records(tenant_id, namespace, table).await?;
                let manifest =
                    read_record_manifest(&self.store, &self.base_path, tenant_id, namespace, table)
                        .await?;
                Ok((hot, manifest))
            },
            |((hot_records, hot_deleted), manifest)| async move {
                let files = manifest
                    .as_ref()
                    .map(|manifest| column_paths(&manifest.segments))
                    .unwrap_or_default();
                let deleted = deleted_ids(hot_deleted, manifest.as_ref());
                let hot_batches = if hot_records.is_empty() {
                    Vec::new()
                } else {
                    let hot_records = normalize_hot_records(schema, hot_records)?;
                    vec![hot_record_batch(schema, &hot_records)?]
                };

                self.aggregate_files(
                    AggregateInput {
                        files,
                        hot_batches,
                        scanned_segments: 0,
                        pruned_segments: 0,
                        dedupe_key: Some(vec![schema.primary_key.clone()]),
                        dedupe_order: None,
                        include_traces: None,
                        record_defaults: Some(schema.clone()),
                    },
                    request,
                    columns,
                    Some((schema.primary_key.as_str(), deleted)),
                )
                .await
            },
        )
        .await
    }

    pub async fn aggregate_spans(
        &self,
        tenant_id: &str,
        namespace: &str,
        request: &AggregateRequest,
    ) -> Result<AggregateResult, QueryError> {
        let path_schema = tracelake_compact::read_path_schema(
            &self.store,
            &self.base_path,
            tenant_id,
            namespace,
            "spans",
        )
        .await?;
        let columns = span_columns_with_schema(path_schema.as_ref());
        validate_request(request, &columns)?;
        if let Some(filter) = &request.filter {
            filter.validate()?;
        }

        let (columns, path_schema) = (&columns, path_schema.as_ref());
        self.read_beside_compaction(
            || async move {
                let hot = self.hot_spans(tenant_id, namespace).await?;
                let manifest = tracelake_compact::read_manifest(
                    &self.store,
                    &self.base_path,
                    tenant_id,
                    namespace,
                )
                .await?;
                Ok((hot, manifest))
            },
            |((hot_spans, hot_deleted), manifest)| async move {
                let deleted = deleted_ids(hot_deleted, manifest.as_ref());
                self.aggregate_spans_of(
                    tenant_id,
                    namespace,
                    request,
                    (columns, path_schema),
                    hot_spans,
                    deleted,
                    manifest.as_ref(),
                )
                .await
            },
        )
        .await
    }

    /// Aggregates the hot spans together with the spans in the manifest's
    /// segments, leaving out deleted traces.
    #[allow(clippy::too_many_arguments)]
    async fn aggregate_spans_of(
        &self,
        tenant_id: &str,
        namespace: &str,
        request: &AggregateRequest,
        (columns, path_schema): (&BTreeMap<String, FieldType>, Option<&NamespaceSchema>),
        hot_spans: Vec<Span>,
        deleted: HashSet<String>,
        manifest: Option<&tracelake_core::SegmentManifest>,
    ) -> Result<AggregateResult, QueryError> {
        if let Some(filter) = &request.filter {
            if let Some(result) = self
                .aggregate_indexed_filter(
                    tenant_id, namespace, request, columns, &hot_spans, &deleted, manifest, filter,
                )
                .await?
            {
                return Ok(result);
            }
            let (spans, scanned, pruned) = self
                .collect_filtered_spans(
                    tenant_id,
                    namespace,
                    manifest,
                    &hot_spans,
                    &deleted,
                    filter,
                    path_schema,
                )
                .await?;
            if spans.is_empty() {
                return Ok(AggregateResult {
                    rows: Vec::new(),
                    scanned_segments: scanned,
                    pruned_segments: pruned,
                });
            }
            let batch = hot_span_batch(&spans, columns)?;
            return self
                .aggregate_files(
                    AggregateInput {
                        files: Vec::new(),
                        hot_batches: vec![batch],
                        scanned_segments: scanned,
                        pruned_segments: pruned,
                        dedupe_key: Some(vec!["trace_id".to_string(), "span_id".to_string()]),
                        dedupe_order: Some("start_time_ns"),
                        include_traces: None,
                        record_defaults: None,
                    },
                    request,
                    columns,
                    Some(("trace_id", deleted)),
                )
                .await;
        }

        let files = manifest
            .map(|manifest| column_paths(&manifest.segments))
            .unwrap_or_default();
        let hot: Vec<Span> = hot_spans
            .into_iter()
            .filter(|span| !deleted.contains(&span.trace_id))
            .collect();
        let hot_batches = if hot.is_empty() {
            Vec::new()
        } else {
            vec![hot_span_batch(&hot, columns)?]
        };

        self.aggregate_files(
            AggregateInput {
                files,
                hot_batches,
                scanned_segments: manifest
                    .map(|manifest| manifest.segments.len() as u64)
                    .unwrap_or(0),
                pruned_segments: 0,
                dedupe_key: Some(vec!["trace_id".to_string(), "span_id".to_string()]),
                dedupe_order: Some("start_time_ns"),
                include_traces: None,
                record_defaults: None,
            },
            request,
            columns,
            Some(("trace_id", deleted)),
        )
        .await
    }

    /// Aggregates a path-filtered request from segment columns when the path
    /// index can name every matching trace. Returns `None` when a predicate
    /// needs pack evaluation or a segment cannot answer from its path index,
    /// leaving the caller to use the tracing pack path.
    #[allow(clippy::too_many_arguments)]
    async fn aggregate_indexed_filter(
        &self,
        tenant_id: &str,
        namespace: &str,
        request: &AggregateRequest,
        columns: &BTreeMap<String, FieldType>,
        hot_spans: &[Span],
        deleted: &HashSet<String>,
        manifest: Option<&tracelake_core::SegmentManifest>,
        filter: &PathFilter,
    ) -> Result<Option<AggregateResult>, QueryError> {
        let Some(predicate) = indexed_filter_predicate(filter) else {
            return Ok(None);
        };
        let Ok(span_path) = tracelake_core::Path::parse(&predicate.path) else {
            return Ok(None);
        };
        let mut hot_candidates: BTreeSet<String> = hot_spans
            .iter()
            .filter(|span| {
                !deleted.contains(&span.trace_id) && predicate.matches_span(span, &span_path)
            })
            .map(|span| span.trace_id.clone())
            .collect();
        let entries = manifest
            .map(|manifest| manifest.segments.as_slice())
            .unwrap_or(&[]);

        let mut tables = Vec::with_capacity(entries.len());
        let mut matched_docs = Vec::with_capacity(entries.len());
        let mut cold_candidates = BTreeSet::new();
        let mut scanned = 0u64;
        let mut pruned = 0u64;
        for entry in entries {
            let has_summary = entry
                .files
                .iter()
                .any(|file| file.kind == SegmentFileKind::Summary);
            if !has_summary {
                return Ok(None);
            }
            let table = self.segment_table(entry).await?;
            if !table.aligned {
                return Ok(None);
            }
            tables.push(table);
            if !filter.may_match_segment(&entry.stats) {
                pruned += 1;
                matched_docs.push(None);
                continue;
            }
            scanned += 1;
            match self.lookup_path(entry, filter).await? {
                crate::path_index::PathLookup::Found(slice) => {
                    let table = tables.last().expect("table pushed for this entry");
                    if slice.doc_count as usize != table.table.span_count() {
                        return Ok(None);
                    }
                    let Some(docs) = predicate.matching_entry_docs(&slice.entry) else {
                        return Ok(None);
                    };
                    cold_candidates.extend(slice.trace_ids);
                    matched_docs.push(Some(docs));
                }
                crate::path_index::PathLookup::Absent => {
                    matched_docs.push(Some(BTreeSet::new()));
                }
                crate::path_index::PathLookup::Unsupported => return Ok(None),
            }
        }
        hot_candidates.retain(|trace_id| !deleted.contains(trace_id));
        cold_candidates.retain(|trace_id| !deleted.contains(trace_id));
        let mut candidates = hot_candidates;
        candidates.extend(cold_candidates);
        if candidates.is_empty() {
            return Ok(Some(AggregateResult {
                rows: Vec::new(),
                scanned_segments: scanned,
                pruned_segments: pruned,
            }));
        }

        let locations = if entries.is_empty() {
            None
        } else {
            Some(self.layer_index(tenant_id, namespace, entries).await?)
        };
        let mut hot_by_trace: HashMap<&str, Vec<&Span>> = HashMap::new();
        for span in hot_spans {
            if !deleted.contains(&span.trace_id) {
                hot_by_trace
                    .entry(span.trace_id.as_str())
                    .or_default()
                    .push(span);
            }
        }
        let mut matched = BTreeSet::new();
        let mut live: HashMap<String, bool> = HashMap::new();
        for trace_id in &candidates {
            live.clear();
            if let Some(locations) = &locations {
                for &(segment, trace_ordinal) in locations.locations(trace_id) {
                    let Some(table) = tables.get(segment as usize) else {
                        return Ok(None);
                    };
                    let docs = matched_docs.get(segment as usize).and_then(Option::as_ref);
                    for &span_ordinal in table.table.trace_spans(trace_ordinal) {
                        let span_id = table
                            .table
                            .spans
                            .span_id
                            .get(span_ordinal as usize)
                            .to_string();
                        let matches = docs.is_some_and(|docs| docs.contains(&span_ordinal));
                        live.insert(span_id, matches);
                    }
                }
            }
            if let Some(spans) = hot_by_trace.get(trace_id.as_str()) {
                for span in spans {
                    live.insert(
                        span.span_id.clone(),
                        predicate.matches_span(span, &span_path),
                    );
                }
            }
            if live.values().any(|matched| *matched) {
                matched.insert(trace_id.clone());
            }
        }
        if matched.is_empty() {
            return Ok(Some(AggregateResult {
                rows: Vec::new(),
                scanned_segments: scanned,
                pruned_segments: pruned,
            }));
        }

        let files = match &locations {
            None => Vec::new(),
            Some(locations) => {
                let Some(files) = Self::column_files_for_traces(entries, locations, &matched)
                else {
                    return Ok(None);
                };
                files
            }
        };
        let hot: Vec<Span> = hot_spans
            .iter()
            .filter(|span| !deleted.contains(&span.trace_id) && matched.contains(&span.trace_id))
            .cloned()
            .collect();
        let hot_batches = if hot.is_empty() {
            Vec::new()
        } else {
            vec![hot_span_batch(&hot, columns)?]
        };
        let result = self
            .aggregate_files(
                AggregateInput {
                    files,
                    hot_batches,
                    scanned_segments: scanned,
                    pruned_segments: pruned,
                    dedupe_key: Some(vec!["trace_id".to_string(), "span_id".to_string()]),
                    dedupe_order: Some("start_time_ns"),
                    include_traces: Some(matched),
                    record_defaults: None,
                },
                request,
                columns,
                Some(("trace_id", deleted.clone())),
            )
            .await?;
        Ok(Some(result))
    }

    /// Column files of the segments that hold at least one candidate trace,
    /// in manifest order. Returns `None` when a needed segment has no column
    /// file and the pack path must run.
    fn column_files_for_traces(
        entries: &[SegmentEntry],
        locations: &LayerIndex,
        candidates: &BTreeSet<String>,
    ) -> Option<Vec<String>> {
        let mut selected = vec![false; entries.len()];
        for trace_id in candidates {
            for &(segment, _) in locations.locations(trace_id) {
                *selected.get_mut(segment as usize)? = true;
            }
        }
        entries
            .iter()
            .zip(selected)
            .filter(|(_, selected)| *selected)
            .map(|(entry, _)| {
                entry
                    .files
                    .iter()
                    .find(|file| file.kind == SegmentFileKind::Columns)
                    .map(|file| file.path.clone())
            })
            .collect()
    }

    /// Finds candidate trace IDs, then hydrates their complete visible
    /// traces from hot and every segment before evaluating the filter.
    #[allow(clippy::too_many_arguments)]
    async fn collect_filtered_spans(
        &self,
        tenant_id: &str,
        namespace: &str,
        manifest: Option<&tracelake_core::SegmentManifest>,
        hot_spans: &[Span],
        deleted: &HashSet<String>,
        filter: &PathFilter,
        schema: Option<&NamespaceSchema>,
    ) -> Result<(Vec<Span>, u64, u64), QueryError> {
        let mut candidates: BTreeSet<String> =
            hot_spans.iter().map(|span| span.trace_id.clone()).collect();
        let mut scanned = 0u64;
        let mut pruned = 0u64;
        if let Some(manifest) = manifest {
            for entry in &manifest.segments {
                if !filter.may_match_segment(&entry.stats) {
                    pruned += 1;
                    continue;
                }
                scanned += 1;
                match self.lookup_path(entry, filter).await? {
                    crate::path_index::PathLookup::Found(slice) => {
                        candidates.extend(slice.trace_ids);
                    }
                    crate::path_index::PathLookup::Absent => {}
                    crate::path_index::PathLookup::Unsupported => {
                        if let Some(index) = self.read_path_index(entry).await?
                            && let Some(trace_ids) = filter.matching_trace_ids(&index)
                        {
                            candidates.extend(trace_ids);
                        } else {
                            let table = self.segment_table(entry).await?;
                            for trace in 0..table.table.trace_count() {
                                candidates
                                    .insert(table.table.traces.trace_id.get(trace).to_owned());
                            }
                        }
                    }
                }
            }
        }
        candidates.retain(|trace_id| !deleted.contains(trace_id));
        if candidates.is_empty() {
            return Ok((Vec::new(), scanned, pruned));
        }
        let entries = manifest
            .map(|manifest| manifest.segments.as_slice())
            .unwrap_or(&[]);
        let locations = self.layer_index(tenant_id, namespace, entries).await?;
        let mut hot = BTreeMap::<String, Vec<Span>>::new();
        for span in hot_spans {
            if candidates.contains(&span.trace_id) {
                hot.entry(span.trace_id.clone())
                    .or_default()
                    .push(span.clone());
            }
        }

        let mut kept = Vec::new();
        for trace_id in candidates {
            let mut trace_layers = Vec::new();
            for &(segment, _) in locations.locations(&trace_id) {
                let Some(entry) = entries.get(segment as usize) else {
                    continue;
                };
                if let Some(spans) = self.read_segment_trace(entry, &trace_id).await? {
                    trace_layers.push(spans);
                }
            }
            if let Some(hot) = hot.remove(&trace_id) {
                trace_layers.push(hot);
            }
            let spans = merge_spans(&trace_layers);
            let all: Vec<&Span> = spans.iter().collect();
            if filter.matches_trace_spans_with_schema(&all, schema) {
                kept.extend(spans);
            }
        }
        Ok((kept, scanned, pruned))
    }

    async fn aggregate_files(
        &self,
        input: AggregateInput,
        request: &AggregateRequest,
        columns: &BTreeMap<String, FieldType>,
        deleted: Option<(&str, HashSet<String>)>,
    ) -> Result<AggregateResult, QueryError> {
        let AggregateInput {
            files,
            hot_batches,
            scanned_segments,
            pruned_segments,
            dedupe_key,
            dedupe_order,
            include_traces,
            record_defaults,
        } = input;
        let mut needed = needed_columns(request, columns)?;
        if let Some((column, ids)) = &deleted
            && !ids.is_empty()
            && !needed.iter().any(|(name, _)| name == column)
        {
            needed.push((column.to_string(), require_field(columns, column)?));
        }

        if files.is_empty() && hot_batches.is_empty() {
            return Ok(AggregateResult {
                rows: Vec::new(),
                scanned_segments,
                pruned_segments,
            });
        }

        let dir = TempDir::new().map_err(aggregate_error)?;
        let mut config = SessionConfig::new();
        if include_traces.is_some() {
            config = config
                .set_bool("datafusion.execution.parquet.pushdown_filters", true)
                .set_bool("datafusion.execution.parquet.reorder_filters", true);
        }
        let context = SessionContext::new_with_config(config);
        let mut unions: Vec<String> = Vec::with_capacity(files.len() + hot_batches.len());
        let exclude = register_tombstones(&context, &deleted)?;
        let trace_filter = match include_traces.as_ref() {
            Some(trace_ids) if !trace_ids.is_empty() => {
                if let Some(predicate) = literal_trace_filter(trace_ids) {
                    Some(predicate)
                } else {
                    register_trace_filter(&context, Some(trace_ids))?
                        .map(|table| format!("WHERE \"trace_id\" IN (SELECT \"id\" FROM {table})"))
                }
            }
            _ => None,
        };

        let mut input_bytes = 0u64;
        let mut input_rows = 0usize;
        for batch in &hot_batches {
            let batch_bytes =
                u64::try_from(batch.get_array_memory_size()).map_err(aggregate_error)?;
            input_bytes = input_bytes
                .checked_add(batch_bytes)
                .filter(|total| *total <= MAX_AGGREGATE_INPUT_BYTES)
                .ok_or_else(|| aggregate_error("aggregate input exceeds 512 MiB"))?;
            input_rows = input_rows
                .checked_add(batch.num_rows())
                .filter(|total| *total <= MAX_AGGREGATE_ROWS)
                .ok_or_else(|| {
                    aggregate_error(format!("aggregate input exceeds {MAX_AGGREGATE_ROWS} rows"))
                })?;
        }

        for (index, file) in files.iter().enumerate() {
            let metadata = self.store.head(&Path::from(file.as_str())).await?;
            input_bytes = input_bytes
                .checked_add(metadata.size)
                .filter(|total| *total <= MAX_AGGREGATE_INPUT_BYTES)
                .ok_or_else(|| aggregate_error("aggregate input exceeds 512 MiB"))?;
            let bytes = self
                .store
                .get(&Path::from(file.as_str()))
                .await?
                .bytes()
                .await?;
            let path = dir.path().join(format!("{index}.parquet"));
            let table_path = path.to_string_lossy().to_string();
            let (available, rows) = tokio::task::spawn_blocking(move || {
                std::fs::write(&path, bytes).map_err(aggregate_error)?;
                parquet_details(&path)
            })
            .await
            .map_err(aggregate_error)??;
            input_rows = input_rows
                .checked_add(rows)
                .filter(|total| *total <= MAX_AGGREGATE_ROWS)
                .ok_or_else(|| {
                    aggregate_error(format!("aggregate input exceeds {MAX_AGGREGATE_ROWS} rows"))
                })?;
            let table = format!("segment_{index}");
            context
                .register_parquet(&table, table_path, ParquetReadOptions::default())
                .await
                .map_err(aggregate_error)?;

            // Segments are listed oldest first, so a later one has the
            // higher layer.
            let mut select = match dedupe_key.as_deref() {
                Some(keys) => select_list_with(
                    &needed,
                    &available,
                    &table,
                    Some(Dedupe {
                        keys,
                        order: dedupe_order,
                        layer: index,
                    }),
                    record_defaults.as_ref(),
                ),
                None => select_list(&needed, &available, &table),
            };
            if let Some(predicate) = &trace_filter {
                select.push(' ');
                select.push_str(predicate);
            }
            unions.push(select);
        }

        for (index, batch) in hot_batches.into_iter().enumerate() {
            let available: HashSet<String> = batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect();
            let table = format!("hot_{index}");
            context
                .register_batch(&table, batch)
                .map_err(aggregate_error)?;
            unions.push(match dedupe_key.as_deref() {
                Some(keys) => select_list_with(
                    &needed,
                    &available,
                    &table,
                    Some(Dedupe {
                        keys,
                        order: dedupe_order,
                        layer: files.len() + index,
                    }),
                    None,
                ),
                None => select_list(&needed, &available, &table),
            });
        }

        let sql = match dedupe_key.as_deref() {
            Some(_) => build_deduped_sql(request, &unions, exclude.as_deref()),
            None => build_sql(request, &unions, exclude.as_deref()),
        };
        let batches = context
            .sql(&sql)
            .await
            .map_err(aggregate_error)?
            .collect()
            .await
            .map_err(aggregate_error)?;

        Ok(AggregateResult {
            rows: rows_from_batches(&batches, request),
            scanned_segments,
            pruned_segments,
        })
    }
}

/// Builds hot span rows through the same path index and materialized-column
/// layout used by compaction, with DataFusion's Arrow version.
fn hot_span_batch(
    spans: &[Span],
    columns: &BTreeMap<String, FieldType>,
) -> Result<RecordBatch, QueryError> {
    let mut fields = fixed_span_fields();
    let mut arrays = fixed_span_arrays(spans);
    let index = PathIndex::from_spans(spans)?;
    for path in columns
        .keys()
        .filter(|field| field.starts_with("attributes."))
    {
        if let Some(array) = index
            .entry(path)
            .and_then(|entry| path_array(spans.len(), entry))
        {
            fields.push(array.0);
            arrays.push(array.1);
        }
    }
    RecordBatch::try_new(std::sync::Arc::new(ArrowSchema::new(fields)), arrays)
        .map_err(aggregate_error)
}

fn fixed_span_fields() -> Vec<Field> {
    [
        ("trace_id", DataType::Utf8, false),
        ("span_id", DataType::Utf8, false),
        ("span_type", DataType::Utf8, false),
        ("name", DataType::Utf8, false),
        ("status", DataType::Utf8, false),
        ("model", DataType::Utf8, true),
        ("provider", DataType::Utf8, true),
        ("start_time_ns", DataType::Int64, true),
        ("end_time_ns", DataType::Int64, true),
        ("latency_ms", DataType::Int64, true),
        ("cost_usd", DataType::Float64, true),
        ("tokens_total", DataType::Int64, true),
        ("error", DataType::Utf8, true),
    ]
    .into_iter()
    .map(|(name, data_type, nullable)| Field::new(name, data_type, nullable))
    .collect()
}

fn fixed_span_arrays(spans: &[Span]) -> Vec<ArrayRef> {
    let text = |values: Vec<Option<String>>| -> ArrayRef {
        std::sync::Arc::new(StringArray::from(values))
    };
    let span_type = |span: &Span| match &span.span_type {
        tracelake_core::SpanType::Custom(name) => Some(name.clone()),
        other => Some(format!("{other:?}").to_lowercase()),
    };
    vec![
        text(spans.iter().map(|s| Some(s.trace_id.clone())).collect()),
        text(spans.iter().map(|s| Some(s.span_id.clone())).collect()),
        text(spans.iter().map(span_type).collect()),
        text(spans.iter().map(|s| Some(s.name.clone())).collect()),
        text(
            spans
                .iter()
                .map(|s| Some(format!("{:?}", s.status).to_lowercase()))
                .collect(),
        ),
        text(spans.iter().map(|s| s.model.clone()).collect()),
        text(spans.iter().map(|s| s.provider.clone()).collect()),
        std::sync::Arc::new(Int64Array::from(
            spans
                .iter()
                .map(|s| s.start_time.timestamp_nanos_opt())
                .collect::<Vec<_>>(),
        )),
        std::sync::Arc::new(Int64Array::from(
            spans
                .iter()
                .map(|s| s.end_time.and_then(|end| end.timestamp_nanos_opt()))
                .collect::<Vec<_>>(),
        )),
        std::sync::Arc::new(Int64Array::from(
            spans
                .iter()
                .map(|s| {
                    s.end_time
                        .map(|end| (end - s.start_time).num_milliseconds().max(0))
                })
                .collect::<Vec<_>>(),
        )),
        std::sync::Arc::new(Float64Array::from(
            spans.iter().map(|s| s.cost_usd).collect::<Vec<_>>(),
        )),
        std::sync::Arc::new(Int64Array::from(
            spans
                .iter()
                .map(|s| s.tokens.as_ref().map(|tokens| i64::from(tokens.total)))
                .collect::<Vec<_>>(),
        )),
        text(spans.iter().map(|s| s.error.clone()).collect()),
    ]
}

fn path_array(length: usize, entry: &tracelake_core::PathEntry) -> Option<(Field, ArrayRef)> {
    let field = |data_type| Field::new(&entry.path, data_type, true);
    match &entry.column {
        PathColumn::Presence(_) => None,
        PathColumn::Bool(values) => {
            let mut values_out = vec![None; length];
            for (doc, value) in values {
                values_out[*doc as usize] = Some(*value);
            }
            Some((
                field(DataType::Boolean),
                std::sync::Arc::new(BooleanArray::from(values_out)),
            ))
        }
        PathColumn::I64(values) | PathColumn::Timestamp(values) => {
            let mut values_out = vec![None; length];
            for (doc, value) in values {
                values_out[*doc as usize] = Some(*value);
            }
            Some((
                field(DataType::Int64),
                std::sync::Arc::new(Int64Array::from(values_out)),
            ))
        }
        PathColumn::F64(values) => {
            let mut values_out = vec![None; length];
            for (doc, value) in values {
                values_out[*doc as usize] = Some(*value);
            }
            Some((
                field(DataType::Float64),
                std::sync::Arc::new(Float64Array::from(values_out)),
            ))
        }
        PathColumn::String(values) => {
            let mut values_out = vec![None; length];
            for (doc, value) in values {
                values_out[*doc as usize] = Some(value.clone());
            }
            Some((
                field(DataType::Utf8),
                std::sync::Arc::new(StringArray::from(values_out)),
            ))
        }
    }
}

/// Builds a hot record batch using the table's declared Arrow types.
fn hot_record_batch(
    schema: &TableSchema,
    records: &[tracelake_core::Record],
) -> Result<RecordBatch, QueryError> {
    let mut fields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for field in schema
        .fields
        .iter()
        .filter(|field| field.field_type != FieldType::Json)
    {
        let values: Vec<Option<&Value>> = records
            .iter()
            .map(|record| record.get(&field.name))
            .collect();
        let (data_type, array): (DataType, ArrayRef) = match field.field_type {
            FieldType::String => (
                DataType::Utf8,
                std::sync::Arc::new(StringArray::from(
                    values
                        .iter()
                        .map(|value| value.and_then(|value| value.as_str()))
                        .collect::<Vec<_>>(),
                )),
            ),
            FieldType::I64 | FieldType::Timestamp => (
                DataType::Int64,
                std::sync::Arc::new(Int64Array::from(
                    values
                        .iter()
                        .map(|value| value.and_then(|value| value.as_i64()))
                        .collect::<Vec<_>>(),
                )),
            ),
            FieldType::F64 => (
                DataType::Float64,
                std::sync::Arc::new(Float64Array::from(
                    values
                        .iter()
                        .map(|value| value.and_then(|value| value.as_f64()))
                        .collect::<Vec<_>>(),
                )),
            ),
            FieldType::Bool => (
                DataType::Boolean,
                std::sync::Arc::new(BooleanArray::from(
                    values
                        .iter()
                        .map(|value| value.and_then(|value| value.as_bool()))
                        .collect::<Vec<_>>(),
                )),
            ),
            FieldType::Json => unreachable!("JSON fields are filtered above"),
        };
        fields.push(Field::new(&field.name, data_type, true));
        arrays.push(array);
    }
    RecordBatch::try_new(std::sync::Arc::new(ArrowSchema::new(fields)), arrays)
        .map_err(aggregate_error)
}

/// Applies the table's defaults and normalization before hot records reach
/// Arrow, just as point reads and record queries do.
fn normalize_hot_records(
    schema: &TableSchema,
    records: Vec<tracelake_core::Record>,
) -> Result<Vec<tracelake_core::Record>, QueryError> {
    let mut normalized = Vec::with_capacity(records.len());
    for mut record in records {
        schema.fill_defaults(&mut record);
        schema.normalize(&mut record)?;
        normalized.push(record);
    }
    Ok(normalized)
}

fn register_tombstones(
    context: &SessionContext,
    deleted: &Option<(&str, HashSet<String>)>,
) -> Result<Option<String>, QueryError> {
    let Some((column, ids)) = deleted else {
        return Ok(None);
    };
    if ids.is_empty() {
        return Ok(None);
    }

    let schema = std::sync::Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Utf8,
        false,
    )]));
    let ids = StringArray::from(ids.iter().cloned().collect::<Vec<_>>());
    let batch =
        RecordBatch::try_new(schema, vec![std::sync::Arc::new(ids)]).map_err(aggregate_error)?;
    context
        .register_batch("tombstones", batch)
        .map_err(aggregate_error)?;

    Ok(Some((*column).to_string()))
}

fn literal_trace_filter(trace_ids: &BTreeSet<String>) -> Option<String> {
    if trace_ids.is_empty() || trace_ids.len() > MAX_LITERAL_TRACE_IDS {
        return None;
    }
    let values = trace_ids
        .iter()
        .map(|trace_id| format!("'{}'", trace_id.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ");
    Some(format!("WHERE \"trace_id\" IN ({values})"))
}

fn register_trace_filter(
    context: &SessionContext,
    trace_ids: Option<&BTreeSet<String>>,
) -> Result<Option<&'static str>, QueryError> {
    let Some(trace_ids) = trace_ids else {
        return Ok(None);
    };
    if trace_ids.is_empty() {
        return Ok(None);
    }

    let schema = std::sync::Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Utf8,
        false,
    )]));
    let ids = StringArray::from(trace_ids.iter().cloned().collect::<Vec<_>>());
    let batch =
        RecordBatch::try_new(schema, vec![std::sync::Arc::new(ids)]).map_err(aggregate_error)?;
    context
        .register_batch("candidate_traces", batch)
        .map_err(aggregate_error)?;

    Ok(Some("candidate_traces"))
}

/// A single span-scoped predicate over an indexed attributes path that the
/// path index answers exactly from its document values.
fn indexed_filter_predicate(filter: &PathFilter) -> Option<&PathPredicate> {
    let PathFilter::Predicate(predicate) = filter else {
        return None;
    };
    if !matches!(predicate.scope, FilterScope::Span | FilterScope::Any) {
        return None;
    }
    if !predicate.path.starts_with("attributes.") {
        return None;
    }
    match predicate.op {
        PathOperator::Exists
        | PathOperator::Eq
        | PathOperator::Ne
        | PathOperator::Gt
        | PathOperator::Ge
        | PathOperator::Lt
        | PathOperator::Le
        | PathOperator::In => Some(predicate),
        PathOperator::ContainsAny
        | PathOperator::ContainsAll
        | PathOperator::Text
        | PathOperator::Contains => None,
    }
}

fn aggregate_error(error: impl std::fmt::Display) -> QueryError {
    QueryError::Aggregate {
        reason: error.to_string(),
    }
}

fn column_paths(segments: &[SegmentEntry]) -> Vec<String> {
    segments
        .iter()
        .flat_map(|entry| entry.files.iter())
        .filter(|file| file.kind == SegmentFileKind::Columns)
        .map(|file| file.path.clone())
        .collect()
}

fn validate_request(
    request: &AggregateRequest,
    columns: &BTreeMap<String, FieldType>,
) -> Result<(), QueryError> {
    if request.metrics.is_empty() {
        return Err(aggregate_error("at least one metric is required"));
    }

    for field in &request.group_by {
        require_field(columns, field)?;
    }
    for metric in &request.metrics {
        let Some(field) = metric.field() else {
            continue;
        };
        let field_type = require_field(columns, field)?;
        let numeric = matches!(
            field_type,
            FieldType::I64 | FieldType::F64 | FieldType::Timestamp
        );
        let min_max = matches!(
            metric,
            AggregateMetric::Min { .. } | AggregateMetric::Max { .. }
        );
        if !numeric && !min_max {
            return Err(aggregate_error(format!(
                "metric {} needs a numeric field",
                metric.alias()
            )));
        }
    }

    Ok(())
}

fn require_field(
    columns: &BTreeMap<String, FieldType>,
    field: &str,
) -> Result<FieldType, QueryError> {
    columns
        .get(field)
        .copied()
        .ok_or_else(|| aggregate_error(format!("'{field}' has no column file representation")))
}

fn needed_columns(
    request: &AggregateRequest,
    columns: &BTreeMap<String, FieldType>,
) -> Result<Vec<(String, FieldType)>, QueryError> {
    let mut needed: Vec<(String, FieldType)> = Vec::new();

    for field in &request.group_by {
        let field_type = require_field(columns, field)?;
        if !needed.iter().any(|(name, _)| name == field) {
            needed.push((field.clone(), field_type));
        }
    }
    for metric in &request.metrics {
        let Some(field) = metric.field() else {
            continue;
        };
        if needed.iter().any(|(name, _)| name == field) {
            continue;
        }
        needed.push((field.to_string(), require_field(columns, field)?));
    }

    Ok(needed)
}

fn select_list(needed: &[(String, FieldType)], available: &HashSet<String>, table: &str) -> String {
    select_list_with(needed, available, table, None, None)
}

/// How the rows of one source take part in de-duplication.
struct Dedupe<'a> {
    /// The identity columns.
    keys: &'a [String],
    /// The column ordering copies inside the source, if there is one.
    order: Option<&'a str>,
    /// The source's precedence: segments in manifest order, then the hot
    /// store.
    layer: usize,
}

fn select_list_with(
    needed: &[(String, FieldType)],
    available: &HashSet<String>,
    table: &str,
    dedupe: Option<Dedupe<'_>>,
    record_defaults: Option<&TableSchema>,
) -> String {
    let mut columns: Vec<String> = needed
        .iter()
        .map(|(field, field_type)| {
            if available.contains(field) {
                quote(field)
            } else if let Some(default) = record_defaults
                .and_then(|schema| schema.field(field))
                .and_then(|field| field.default.as_ref())
            {
                format!(
                    "CAST({} AS {}) AS {}",
                    sql_literal(default, *field_type),
                    sql_type(*field_type),
                    quote(field)
                )
            } else {
                format!(
                    "CAST(NULL AS {}) AS {}",
                    sql_type(*field_type),
                    quote(field)
                )
            }
        })
        .collect();

    if let Some(dedupe) = dedupe {
        let expression = dedupe
            .keys
            .iter()
            .map(|key| quote(key))
            .collect::<Vec<_>>()
            .join(" || '\u{1f}' || ");
        columns.push(format!("{expression} AS \"__dedupe\""));
        columns.push(format!("{} AS \"__layer\"", dedupe.layer));
        columns.push(match dedupe.order {
            Some(order) if available.contains(order) => {
                format!("{} AS \"__order\"", quote(order))
            }
            _ => "CAST(NULL AS BIGINT) AS \"__order\"".to_string(),
        });
    }

    format!("SELECT {} FROM {table}", columns.join(", "))
}

fn build_sql(request: &AggregateRequest, unions: &[String], exclude: Option<&str>) -> String {
    let group: Vec<String> = request.group_by.iter().map(|field| quote(field)).collect();
    let metrics: Vec<String> = request
        .metrics
        .iter()
        .map(AggregateMetric::expression)
        .collect();
    let mut select = group.clone();
    select.extend(metrics);

    let mut sql = format!("SELECT {} FROM (", select.join(", "));
    sql.push_str(&unions.join(" UNION ALL "));
    sql.push(')');

    if let Some(column) = exclude {
        sql.push_str(&format!(
            " WHERE {} NOT IN (SELECT \"id\" FROM tombstones)",
            quote(column)
        ));
    }

    if !group.is_empty() {
        sql.push_str(&format!(" GROUP BY {}", group.join(", ")));
        sql.push_str(&format!(" ORDER BY {}", group.join(", ")));
    }
    sql.push_str(&format!(
        " LIMIT {}",
        request
            .limit
            .clamp(1, crate::record_query::MAX_RESULT_LIMIT)
    ));

    sql
}

fn build_deduped_sql(
    request: &AggregateRequest,
    unions: &[String],
    exclude: Option<&str>,
) -> String {
    let group: Vec<String> = request.group_by.iter().map(|field| quote(field)).collect();
    let metrics: Vec<String> = request
        .metrics
        .iter()
        .map(AggregateMetric::expression)
        .collect();
    let mut select = group.clone();
    select.extend(metrics);

    let inner = format!(
        "SELECT *, ROW_NUMBER() OVER (PARTITION BY \"__dedupe\" ORDER BY \"__layer\" DESC, \"__order\" DESC NULLS LAST) AS \"__rn\" FROM ({})",
        unions.join(" UNION ALL ")
    );
    let mut sql = format!(
        "SELECT {} FROM ({inner}) WHERE \"__rn\" = 1",
        select.join(", ")
    );

    if let Some(column) = exclude {
        sql.push_str(&format!(
            " AND {} NOT IN (SELECT \"id\" FROM tombstones)",
            quote(column)
        ));
    }
    if !group.is_empty() {
        sql.push_str(&format!(" GROUP BY {}", group.join(", ")));
        sql.push_str(&format!(" ORDER BY {}", group.join(", ")));
    }
    sql.push_str(&format!(
        " LIMIT {}",
        request
            .limit
            .clamp(1, crate::record_query::MAX_RESULT_LIMIT)
    ));
    sql
}

fn quote(field: &str) -> String {
    format!("\"{}\"", field.replace('"', "\"\""))
}

fn sql_literal(value: &Value, field_type: FieldType) -> String {
    match (field_type, value) {
        (FieldType::String | FieldType::Json, Value::String(value)) => {
            format!("'{}'", value.replace('\'', "''"))
        }
        (FieldType::I64 | FieldType::Timestamp, Value::Number(value)) => value.to_string(),
        (FieldType::F64, Value::Number(value)) => value.to_string(),
        (FieldType::Bool, Value::Bool(value)) => value.to_string().to_uppercase(),
        _ => "NULL".to_string(),
    }
}

fn sql_type(field_type: FieldType) -> &'static str {
    match field_type {
        FieldType::String | FieldType::Json => "VARCHAR",
        FieldType::I64 | FieldType::Timestamp => "BIGINT",
        FieldType::F64 => "DOUBLE",
        FieldType::Bool => "BOOLEAN",
    }
}

fn parquet_details(path: &std::path::Path) -> Result<(HashSet<String>, usize), QueryError> {
    let file = std::fs::File::open(path).map_err(aggregate_error)?;
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(aggregate_error)?;
    let rows =
        usize::try_from(builder.metadata().file_metadata().num_rows()).map_err(aggregate_error)?;
    let columns = builder
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    Ok((columns, rows))
}

fn rows_from_batches(
    batches: &[RecordBatch],
    request: &AggregateRequest,
) -> Vec<BTreeMap<String, Value>> {
    let mut rows = Vec::new();

    for batch in batches {
        for index in 0..batch.num_rows() {
            let mut row = BTreeMap::new();
            for field in &request.group_by {
                if let Some(column) = batch.column_by_name(field) {
                    row.insert(field.clone(), value_at(column, index));
                }
            }
            for metric in &request.metrics {
                if let Some(column) = batch.column_by_name(&metric.alias()) {
                    row.insert(metric.alias(), value_at(column, index));
                }
            }
            rows.push(row);
        }
    }

    rows
}

fn value_at(column: &ArrayRef, index: usize) -> Value {
    if column.is_null(index) {
        return Value::Null;
    }

    match column.data_type() {
        DataType::Utf8 => column
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|array| Value::from(array.value(index)))
            .unwrap_or(Value::Null),
        DataType::Utf8View => column
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|array| Value::from(array.value(index)))
            .unwrap_or(Value::Null),
        DataType::LargeUtf8 => column
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|array| Value::from(array.value(index)))
            .unwrap_or(Value::Null),
        DataType::Int64 => column
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|array| Value::from(array.value(index)))
            .unwrap_or(Value::Null),
        DataType::Float64 => column
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|array| Value::from(array.value(index)))
            .unwrap_or(Value::Null),
        DataType::Boolean => column
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|array| Value::from(array.value(index)))
            .unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

fn record_columns(schema: &TableSchema) -> BTreeMap<String, FieldType> {
    schema
        .fields
        .iter()
        .filter(|field| field.field_type != FieldType::Json)
        .map(|field| (field.name.clone(), field.field_type))
        .collect()
}

fn span_columns_with_schema(schema: Option<&NamespaceSchema>) -> BTreeMap<String, FieldType> {
    let mut columns = span_columns();
    if let Some(schema) = schema {
        for path in schema.paths.values() {
            if !path.materialize
                || !path.path.starts_with("attributes.")
                || path.path.contains("[]")
            {
                continue;
            }
            let Some(field_type) = path_field_type(&path.field_type) else {
                continue;
            };
            columns.insert(path.path.clone(), field_type);
        }
    }
    columns
}

fn path_field_type(path_type: &PathType) -> Option<FieldType> {
    match path_type {
        PathType::Bool => Some(FieldType::Bool),
        PathType::I64 => Some(FieldType::I64),
        PathType::F64 => Some(FieldType::F64),
        PathType::Timestamp => Some(FieldType::Timestamp),
        PathType::String => Some(FieldType::String),
        PathType::Json | PathType::Array(_) => None,
    }
}

fn span_columns() -> BTreeMap<String, FieldType> {
    [
        ("trace_id", FieldType::String),
        ("span_id", FieldType::String),
        ("span_type", FieldType::String),
        ("name", FieldType::String),
        ("status", FieldType::String),
        ("model", FieldType::String),
        ("provider", FieldType::String),
        ("start_time_ns", FieldType::Timestamp),
        ("end_time_ns", FieldType::Timestamp),
        ("latency_ms", FieldType::I64),
        ("cost_usd", FieldType::F64),
        ("tokens_total", FieldType::I64),
        ("error", FieldType::String),
    ]
    .into_iter()
    .map(|(name, field_type)| (name.to_string(), field_type))
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;

    fn columns() -> BTreeMap<String, FieldType> {
        [
            ("model", FieldType::String),
            ("latency_ms", FieldType::I64),
            ("cost_usd", FieldType::F64),
        ]
        .into_iter()
        .map(|(name, field_type)| (name.to_string(), field_type))
        .collect()
    }

    fn request() -> AggregateRequest {
        AggregateRequest {
            group_by: vec!["model".to_string()],
            metrics: vec![
                AggregateMetric::Count,
                AggregateMetric::P95 {
                    field: "latency_ms".to_string(),
                },
            ],
            filter: None,
            limit: 10,
        }
    }

    #[test]
    fn the_request_round_trips_through_json() {
        let request = request();
        let encoded = serde_json::to_string(&request).unwrap();
        let decoded: AggregateRequest = serde_json::from_str(&encoded).unwrap();

        assert_eq!(decoded, request);
    }

    #[test]
    fn metrics_accept_the_wire_shape() {
        let decoded: AggregateRequest = serde_json::from_value(json!({
            "group_by": ["model"],
            "metrics": ["count", { "p95": { "field": "latency_ms" } }]
        }))
        .unwrap();

        assert_eq!(decoded.metrics.len(), 2);
        assert_eq!(decoded.metrics[0], AggregateMetric::Count);
    }

    #[test]
    fn sql_groups_orders_and_limits() {
        let sql = build_sql(&request(), &["SELECT 1".to_string()], None);

        assert!(sql.contains("GROUP BY \"model\""));
        assert!(sql.contains("ORDER BY \"model\""));
        assert!(sql.contains("LIMIT 10"));
        assert!(sql.contains("approx_percentile_cont(\"latency_ms\", 0.95) AS \"p95_latency_ms\""));
        assert!(
            build_sql(&request(), &["SELECT 1".to_string()], Some("trace_id"))
                .contains("WHERE \"trace_id\" NOT IN (SELECT \"id\" FROM tombstones)")
        );
    }

    #[test]
    fn a_missing_column_selects_a_typed_null() {
        let available: HashSet<String> = ["model".to_string()].into_iter().collect();
        let needed = needed_columns(&request(), &columns()).unwrap();
        let select = select_list(&needed, &available, "segment_0");

        assert!(select.contains("\"model\""));
        assert!(select.contains("CAST(NULL AS BIGINT) AS \"latency_ms\""));
        assert!(!select.contains("CAST(NULL AS BIGINT) AS \"cost_usd\""));
    }

    #[test]
    fn sql_clamps_zero_and_oversized_limits() {
        let mut zero = request();
        zero.limit = 0;
        assert!(build_sql(&zero, &["SELECT 1".to_string()], None).contains("LIMIT 1"));
        zero.limit = usize::MAX;
        assert!(build_sql(&zero, &["SELECT 1".to_string()], None).contains("LIMIT 1000"));
    }

    #[tokio::test]
    async fn aggregate_rejects_input_over_the_row_budget() {
        let batch = RecordBatch::try_new_with_options(
            std::sync::Arc::new(ArrowSchema::empty()),
            Vec::new(),
            &datafusion::arrow::array::RecordBatchOptions::new()
                .with_row_count(Some(MAX_AGGREGATE_ROWS + 1)),
        )
        .unwrap();
        let error = reader(&[])
            .await
            .aggregate_files(
                AggregateInput {
                    files: Vec::new(),
                    hot_batches: vec![batch],
                    scanned_segments: 0,
                    pruned_segments: 0,
                    dedupe_key: None,
                    dedupe_order: None,
                    include_traces: None,
                    record_defaults: None,
                },
                &AggregateRequest::default(),
                &span_columns(),
                None,
            )
            .await
            .expect_err("row-budgeted aggregate must reject oversized input");
        assert!(matches!(error, QueryError::Aggregate { .. }));
    }

    #[test]
    fn missing_record_columns_use_escaped_declared_defaults() {
        let schema = TableSchema::builder("members")
            .required_field("id", FieldType::String)
            .required_field_with_default("team", FieldType::String, json!("O'Brien"))
            .primary_key("id")
            .build()
            .unwrap();
        let needed = vec![("team".to_string(), FieldType::String)];
        let select = select_list_with(&needed, &HashSet::new(), "segment_0", None, Some(&schema));
        assert!(select.contains("CAST('O''Brien' AS VARCHAR) AS \"team\""));
    }

    proptest::proptest! {
        #[test]
        fn string_default_literals_escape_every_quote(value in "[a-z']{0,32}") {
            let literal = sql_literal(&Value::String(value.clone()), FieldType::String);
            let body = literal
                .strip_prefix('\'')
                .and_then(|body| body.strip_suffix('\''))
                .expect("literal is quoted");
            assert!(body.contains(value.replace('\'', "''").as_str()));
            assert!(!body.replace("''", "").contains('\''));
            assert_eq!(
                body.chars().filter(|character| *character == '\'').count(),
                value.matches('\'').count() * 2
            );
        }
    }

    #[test]
    fn invalid_requests_are_rejected() {
        let columns = columns();

        let mut missing = request();
        missing.group_by = vec!["nope".to_string()];
        assert!(validate_request(&missing, &columns).is_err());

        let mut non_numeric = request();
        non_numeric.metrics = vec![AggregateMetric::Avg {
            field: "model".to_string(),
        }];
        assert!(validate_request(&non_numeric, &columns).is_err());

        let mut empty = request();
        empty.metrics.clear();
        assert!(validate_request(&empty, &columns).is_err());

        assert!(validate_request(&request(), &columns).is_ok());
    }

    #[test]
    fn needed_columns_are_deduplicated() {
        let needed = needed_columns(&request(), &columns()).unwrap();
        assert_eq!(
            needed
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            vec!["model", "latency_ms"]
        );
    }

    use crate::path_filter::{FilterScope, PathFilter, PathOperator, PathPredicate};
    use chrono::{TimeZone, Utc};
    use slatedb::object_store::ObjectStore;
    use slatedb::object_store::memory::InMemory;
    use tracelake_compact::Compactor;
    use tracelake_core::{SpanStatus, SpanType};
    use tracelake_ingest::TraceLakeDb;

    const BASE_PATH: &str = "tracelake/segments";

    fn span(
        trace_id: &str,
        span_id: &str,
        attributes: Value,
        model: &str,
        cost: f64,
        nanos: i64,
    ) -> Span {
        let start = Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap()
            + chrono::Duration::nanoseconds(nanos);
        Span {
            tenant_id: "tenantid-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: span_id.to_string(),
            start_time: start,
            end_time: Some(start + chrono::Duration::milliseconds(100)),
            status: SpanStatus::Ok,
            attributes,
            input: None,
            output: None,
            tokens: None,
            cost_usd: Some(cost),
            model: Some(model.to_string()),
            provider: None,
            error: None,
            tags: Vec::new(),
            scores: Vec::new(),
        }
    }

    fn u1_filter() -> PathFilter {
        PathFilter::Predicate(PathPredicate {
            scope: FilterScope::Any,
            path: "attributes.user_id".to_string(),
            op: PathOperator::Eq,
            value: Some(Value::from("u1")),
        })
    }

    fn aggregate_by_model(filter: Option<PathFilter>) -> AggregateRequest {
        AggregateRequest {
            group_by: vec!["model".to_string()],
            metrics: vec![
                AggregateMetric::Count,
                AggregateMetric::Sum {
                    field: "cost_usd".to_string(),
                },
            ],
            filter,
            limit: 10,
        }
    }

    async fn reader(hot: &[Span]) -> TraceLakeReader {
        let db = TraceLakeDb::open_in_memory("/aggregate-path-hot")
            .await
            .expect("db should open");
        if !hot.is_empty() {
            db.put_spans(hot).await.expect("spans should write");
        }
        TraceLakeReader::new(
            db,
            Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
            BASE_PATH,
        )
    }

    #[tokio::test]
    async fn record_aggregation_includes_hot_records() {
        let schema = TableSchema::builder("scores")
            .field("id", FieldType::String)
            .field("score", FieldType::F64)
            .primary_key("id")
            .build()
            .expect("schema builds");
        let records = vec![
            tracelake_core::Record::new()
                .set("id", json!("a"))
                .set("score", json!(1.0)),
            tracelake_core::Record::new()
                .set("id", json!("b"))
                .set("score", json!(2.0)),
        ];
        let db = TraceLakeDb::open_in_memory("/aggregate-record-hot")
            .await
            .expect("db should open");
        db.put_records("tenantid-1", "default", &schema, &records)
            .await
            .expect("records should write");

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        tracelake_compact::put_schema(&store, BASE_PATH, "tenantid-1", "default", &schema)
            .await
            .expect("schema should register");
        let reader = TraceLakeReader::new(db, store, BASE_PATH);
        let request = AggregateRequest {
            group_by: Vec::new(),
            metrics: vec![
                AggregateMetric::Count,
                AggregateMetric::Sum {
                    field: "score".to_string(),
                },
            ],
            filter: None,
            limit: 10,
        };
        let result = reader
            .aggregate_records("tenantid-1", "default", "scores", &request)
            .await
            .expect("hot record aggregate should succeed");

        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].get("count"), Some(&json!(2)));
        assert_eq!(result.rows[0].get("sum_score"), Some(&json!(3.0)));
    }

    #[tokio::test]
    async fn record_aggregation_prefers_a_hot_duplicate_over_the_compacted_copy() {
        let schema = TableSchema::builder("scores")
            .field("id", FieldType::String)
            .field("score", FieldType::F64)
            .primary_key("id")
            .build()
            .expect("schema builds");
        let original = vec![
            tracelake_core::Record::new()
                .set("id", json!("a"))
                .set("score", json!(1.0)),
        ];
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        tracelake_compact::put_schema(&store, BASE_PATH, "tenantid-1", "default", &schema)
            .await
            .expect("schema should register");
        let db = TraceLakeDb::open_in_memory("/aggregate-record-dedup")
            .await
            .expect("db should open");
        db.put_records("tenantid-1", "default", &schema, &original)
            .await
            .expect("records should write");
        tracelake_compact::RecordCompactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&db)
            .await
            .expect("records should compact");

        let updated = vec![
            tracelake_core::Record::new()
                .set("id", json!("a"))
                .set("score", json!(5.0)),
        ];
        db.put_records("tenantid-1", "default", &schema, &updated)
            .await
            .expect("hot duplicate should write");

        let reader = TraceLakeReader::new(db, store, BASE_PATH);
        let request = AggregateRequest {
            group_by: Vec::new(),
            metrics: vec![
                AggregateMetric::Count,
                AggregateMetric::Sum {
                    field: "score".to_string(),
                },
            ],
            filter: None,
            limit: 10,
        };
        let result = reader
            .aggregate_records("tenantid-1", "default", "scores", &request)
            .await
            .expect("deduped aggregate should succeed");

        assert_eq!(result.rows[0].get("count"), Some(&json!(1)));
        assert_eq!(result.rows[0].get("sum_score"), Some(&json!(5.0)));
    }

    #[tokio::test]
    async fn a_materialized_path_can_be_grouped() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut schema = tracelake_core::NamespaceSchema::new("tenantid-1", "default", "spans");
        for (path, field_type) in [
            ("attributes.user_id", tracelake_core::PathType::String),
            ("attributes.latency_ms", tracelake_core::PathType::I64),
        ] {
            schema
                .declare(
                    path,
                    &tracelake_core::PathDeclaration {
                        field_type: Some(field_type),
                        materialize: Some(true),
                        ..tracelake_core::PathDeclaration::default()
                    },
                )
                .expect("path declaration should succeed");
        }
        tracelake_compact::write_path_schema(&store, BASE_PATH, &schema)
            .await
            .expect("path schema should write");

        let spans = [
            span(
                "trace-one",
                "one-a",
                json!({ "user_id": "u1", "latency_ms": 100 }),
                "gpt-4o",
                0.1,
                1,
            ),
            span(
                "trace-one",
                "one-b",
                json!({ "user_id": "u1", "latency_ms": 300 }),
                "gpt-4o",
                0.2,
                2,
            ),
            span(
                "trace-two",
                "two-a",
                json!({ "user_id": "u2", "latency_ms": 200 }),
                "claude",
                0.3,
                3,
            ),
        ];
        let source = TraceLakeDb::open_in_memory("/aggregate-materialized")
            .await
            .expect("source should open");
        source.put_spans(&spans).await.expect("spans should write");
        Compactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&source)
            .await
            .expect("compaction should succeed");

        let cold = TraceLakeReader::new(
            TraceLakeDb::open_in_memory("/aggregate-materialized-read")
                .await
                .expect("read db should open"),
            store,
            BASE_PATH,
        );
        let request = AggregateRequest {
            group_by: vec!["attributes.user_id".to_string()],
            metrics: vec![
                AggregateMetric::Count,
                AggregateMetric::Avg {
                    field: "attributes.latency_ms".to_string(),
                },
            ],
            filter: None,
            limit: 10,
        };
        let result = cold
            .aggregate_spans("tenantid-1", "default", &request)
            .await
            .expect("materialized aggregate should succeed");

        assert_eq!(result.rows.len(), 2);
        let u1 = result
            .rows
            .iter()
            .find(|row| row.get("attributes.user_id") == Some(&json!("u1")))
            .expect("u1 row");
        assert_eq!(u1.get("count"), Some(&json!(2)));
        assert_eq!(u1.get("avg_attributes.latency_ms"), Some(&json!(200.0)));
    }

    #[tokio::test]
    async fn span_aggregation_dedupes_a_hot_span_over_the_compacted_copy() {
        let spans = [
            span("trace-one", "one-a", json!({}), "gpt-4o", 0.1, 1),
            span("trace-one", "one-b", json!({}), "gpt-4o", 0.2, 2),
        ];
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let source = TraceLakeDb::open_in_memory("/aggregate-span-dedup-source")
            .await
            .expect("source should open");
        source.put_spans(&spans).await.expect("spans should write");
        Compactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&source)
            .await
            .expect("compaction should succeed");

        let cold_db = TraceLakeDb::open_in_memory("/aggregate-span-dedup-hot")
            .await
            .expect("cold db should open");
        let mut updated = spans[0].clone();
        updated.cost_usd = Some(0.5);
        cold_db
            .put_spans(&[updated])
            .await
            .expect("hot duplicate should write");

        let reader = TraceLakeReader::new(cold_db, store, BASE_PATH);
        let request = AggregateRequest {
            group_by: Vec::new(),
            metrics: vec![
                AggregateMetric::Count,
                AggregateMetric::Sum {
                    field: "cost_usd".to_string(),
                },
            ],
            filter: None,
            limit: 10,
        };
        let result = reader
            .aggregate_spans("tenantid-1", "default", &request)
            .await
            .expect("deduped span aggregate should succeed");

        assert_eq!(result.rows[0].get("count"), Some(&json!(2)));
        assert_eq!(result.rows[0].get("sum_cost_usd"), Some(&json!(0.7)));
    }

    #[tokio::test]
    async fn span_aggregation_includes_hot_rows_without_a_filter() {
        let spans = [
            span(
                "trace-one",
                "one-a",
                json!({ "user_id": "u1" }),
                "gpt-4o",
                0.1,
                1,
            ),
            span("trace-one", "one-b", json!({}), "gpt-4o", 0.2, 2),
            span(
                "trace-two",
                "two-a",
                json!({ "user_id": "u2" }),
                "claude",
                0.3,
                3,
            ),
        ];
        let reader = reader(&spans).await;

        let result = reader
            .aggregate_spans("tenantid-1", "default", &aggregate_by_model(None))
            .await
            .expect("hot aggregate should succeed");

        let gpt = result
            .rows
            .iter()
            .find(|row| row.get("model") == Some(&Value::from("gpt-4o")))
            .expect("gpt row");
        assert_eq!(gpt.get("count"), Some(&json!(2)));
        let sum = gpt
            .get("sum_cost_usd")
            .and_then(Value::as_f64)
            .expect("sum is numeric");
        assert!((0.29..0.31).contains(&sum), "{sum}");
    }

    #[tokio::test]
    async fn span_aggregation_applies_path_filters_hot_and_cold() {
        let spans = [
            span(
                "trace-one",
                "one-a",
                json!({ "user_id": "u1" }),
                "gpt-4o",
                0.1,
                1,
            ),
            span("trace-one", "one-b", json!({}), "gpt-4o", 0.2, 2),
            span(
                "trace-two",
                "two-a",
                json!({ "user_id": "u2" }),
                "claude",
                0.3,
                3,
            ),
        ];
        let hot = reader(&spans).await;
        let request = aggregate_by_model(Some(u1_filter()));

        let result = hot
            .aggregate_spans("tenantid-1", "default", &request)
            .await
            .expect("hot filtered aggregate should succeed");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].get("model"), Some(&Value::from("gpt-4o")));
        assert_eq!(result.rows[0].get("count"), Some(&json!(2)));

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let source = TraceLakeDb::open_in_memory("/aggregate-path-source")
            .await
            .expect("source should open");
        source.put_spans(&spans).await.expect("spans should write");
        Compactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&source)
            .await
            .expect("compaction should succeed");

        let cold_db = TraceLakeDb::open_in_memory("/aggregate-path-cold")
            .await
            .expect("cold db should open");
        let cold = TraceLakeReader::new(cold_db, store, BASE_PATH);
        let result = cold
            .aggregate_spans("tenantid-1", "default", &request)
            .await
            .expect("cold filtered aggregate should succeed");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].get("count"), Some(&json!(2)));
        assert_eq!(result.pruned_segments, 0);
        assert_eq!(result.scanned_segments, 1);
    }

    fn materialized_schema() -> NamespaceSchema {
        let mut schema = NamespaceSchema::new("tenantid-1", "default", "spans");
        for (path, field_type) in [
            ("attributes.user_id", tracelake_core::PathType::String),
            ("attributes.score", tracelake_core::PathType::I64),
        ] {
            schema
                .declare(
                    path,
                    &tracelake_core::PathDeclaration {
                        field_type: Some(field_type),
                        materialize: Some(true),
                        ..tracelake_core::PathDeclaration::default()
                    },
                )
                .expect("path declaration should succeed");
        }
        schema
    }

    fn path_aggregate(filter: Option<PathFilter>) -> AggregateRequest {
        AggregateRequest {
            group_by: vec!["attributes.user_id".to_string()],
            metrics: vec![
                AggregateMetric::Count,
                AggregateMetric::Sum {
                    field: "attributes.score".to_string(),
                },
            ],
            filter,
            limit: 10,
        }
    }

    #[tokio::test]
    async fn materialized_paths_cover_hot_only_rows() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        tracelake_compact::write_path_schema(&store, BASE_PATH, &materialized_schema())
            .await
            .unwrap();
        let db = TraceLakeDb::open_in_memory("/aggregate-materialized-hot-only")
            .await
            .unwrap();
        db.put_span(&span(
            "trace-hot",
            "root",
            json!({ "user_id": "hot", "score": 7 }),
            "gpt",
            1.0,
            1,
        ))
        .await
        .unwrap();
        let result = TraceLakeReader::new(db, store, BASE_PATH)
            .aggregate_spans("tenantid-1", "default", &path_aggregate(None))
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0]["attributes.user_id"], json!("hot"));
        assert_eq!(result.rows[0]["count"], json!(1));
        assert_eq!(result.rows[0]["sum_attributes.score"], json!(7));
    }

    #[tokio::test]
    async fn every_span_aggregate_path_keeps_hot_materialized_values() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        tracelake_compact::write_path_schema(&store, BASE_PATH, &materialized_schema())
            .await
            .unwrap();
        let db = TraceLakeDb::open_in_memory("/aggregate-materialized-paths")
            .await
            .unwrap();
        db.put_span(&span(
            "trace-copy",
            "root",
            json!({ "user_id": "cold", "score": 1 }),
            "gpt",
            1.0,
            1,
        ))
        .await
        .unwrap();
        Compactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&db)
            .await
            .unwrap();
        db.put_span(&span(
            "trace-copy",
            "root",
            json!({ "user_id": "hot", "score": 7 }),
            "gpt",
            1.0,
            2,
        ))
        .await
        .unwrap();
        let reader = TraceLakeReader::new(db, store, BASE_PATH);
        let root = PathFilter::Predicate(PathPredicate {
            scope: FilterScope::Root,
            path: "attributes.user_id".to_string(),
            op: PathOperator::Eq,
            value: Some(json!("hot")),
        });
        let any = PathFilter::Predicate(PathPredicate {
            scope: FilterScope::Any,
            path: "attributes.user_id".to_string(),
            op: PathOperator::Eq,
            value: Some(json!("hot")),
        });

        let all = PathFilter::Predicate(PathPredicate {
            scope: FilterScope::All,
            path: "attributes.user_id".to_string(),
            op: PathOperator::Eq,
            value: Some(json!("hot")),
        });
        let text = PathFilter::Predicate(PathPredicate {
            scope: FilterScope::Span,
            path: "attributes.user_id".to_string(),
            op: PathOperator::Text,
            value: Some(json!("hot")),
        });
        let trace = PathFilter::Predicate(PathPredicate {
            scope: FilterScope::Trace,
            path: "trace.span_count".to_string(),
            op: PathOperator::Eq,
            value: Some(json!(1)),
        });
        for filter in [
            None,
            Some(root),
            Some(any),
            Some(all),
            Some(trace),
            Some(text),
        ] {
            let result = reader
                .aggregate_spans("tenantid-1", "default", &path_aggregate(filter))
                .await
                .unwrap();
            assert_eq!(result.rows.len(), 1);
            assert_eq!(result.rows[0]["attributes.user_id"], json!("hot"));
            assert_eq!(result.rows[0]["count"], json!(1));
            assert_eq!(result.rows[0]["sum_attributes.score"], json!(7));
        }
    }

    #[tokio::test]
    async fn composite_and_fallback_matches_different_spans() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut schema = materialized_schema();
        schema
            .declare(
                "attributes.tool",
                &tracelake_core::PathDeclaration {
                    field_type: Some(tracelake_core::PathType::String),
                    ..tracelake_core::PathDeclaration::default()
                },
            )
            .unwrap();
        tracelake_compact::write_path_schema(&store, BASE_PATH, &schema)
            .await
            .unwrap();
        let spans = [
            span(
                "trace-one",
                "root",
                json!({ "user_id": "u1" }),
                "gpt",
                1.0,
                1,
            ),
            span(
                "trace-one",
                "child",
                json!({ "tool": "search" }),
                "gpt",
                1.0,
                2,
            ),
        ];
        let db = TraceLakeDb::open_in_memory("/aggregate-cross-span-and")
            .await
            .unwrap();
        db.put_spans(&spans).await.unwrap();
        Compactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&db)
            .await
            .unwrap();
        let reader = TraceLakeReader::new(db, store, BASE_PATH);
        let filter = PathFilter::And(vec![
            PathFilter::Predicate(PathPredicate {
                scope: FilterScope::Any,
                path: "attributes.user_id".to_string(),
                op: PathOperator::Eq,
                value: Some(json!("u1")),
            }),
            PathFilter::Predicate(PathPredicate {
                scope: FilterScope::Any,
                path: "attributes.tool".to_string(),
                op: PathOperator::Eq,
                value: Some(json!("search")),
            }),
        ]);
        let result = reader
            .aggregate_spans("tenantid-1", "default", &path_aggregate(Some(filter)))
            .await
            .unwrap();
        assert_eq!(
            result.rows.len(),
            2,
            "one group per user_id value: {result:?}"
        );
        let u1 = result
            .rows
            .iter()
            .find(|row| row.get("attributes.user_id") == Some(&json!("u1")))
            .expect("u1 group");
        assert_eq!(u1["count"], json!(1));
        let missing = result
            .rows
            .iter()
            .find(|row| row.get("attributes.user_id") == Some(&Value::Null))
            .expect("group without user_id");
        assert_eq!(missing["count"], json!(1));
        let total: i64 = result
            .rows
            .iter()
            .map(|row| row["count"].as_i64().unwrap())
            .sum();
        assert_eq!(total, 2, "both spans of the matching trace are counted");
    }

    #[tokio::test]
    async fn record_aggregation_normalizes_and_fills_hot_defaults() {
        let schema = TableSchema::builder("scores")
            .required_field("id", FieldType::String)
            .field("score", FieldType::I64)
            .required_field_with_default("team", FieldType::String, json!("blue"))
            .primary_key("id")
            .build()
            .unwrap();
        let raw = tracelake_core::Record::new()
            .set("id", json!("a"))
            .set("score", json!("7"));
        let record_id = schema.record_id(&raw).unwrap();
        let db_store = Arc::new(InMemory::new());
        let raw_db = slatedb::Db::builder("aggregate-normalized", db_store.clone())
            .build()
            .await
            .unwrap();
        raw_db
            .put(
                tracelake_core::encode_record_key("tenantid-1", "default", "scores", &record_id)
                    .unwrap(),
                serde_json::to_vec(&raw).unwrap(),
            )
            .await
            .unwrap();
        raw_db.close().await.unwrap();
        let db = TraceLakeDb::open(db_store, "aggregate-normalized")
            .await
            .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        tracelake_compact::put_schema(&store, BASE_PATH, "tenantid-1", "default", &schema)
            .await
            .unwrap();
        let reader = TraceLakeReader::new(db, store, BASE_PATH);
        let fetched = reader
            .get_record("tenantid-1", "default", "scores", "a")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fetched.get("score"), Some(&json!(7)));
        assert_eq!(fetched.get("team"), Some(&json!("blue")));
        let request = AggregateRequest {
            group_by: vec!["team".to_string()],
            metrics: vec![AggregateMetric::Sum {
                field: "score".to_string(),
            }],
            filter: None,
            limit: 10,
        };
        let result = reader
            .aggregate_records("tenantid-1", "default", "scores", &request)
            .await
            .unwrap();
        assert_eq!(result.rows[0]["team"], json!("blue"));
        assert_eq!(result.rows[0]["sum_score"], json!(7));
        let queried = reader
            .query_records(
                "tenantid-1",
                "default",
                "scores",
                &crate::record_query::RecordQuery::default(),
            )
            .await
            .unwrap();
        assert_eq!(queried.records[0].get("score"), Some(&json!(7)));
    }

    #[tokio::test]
    async fn old_record_segments_use_an_evolved_default() {
        let initial = TableSchema::builder("scores")
            .required_field("id", FieldType::String)
            .field("score", FieldType::I64)
            .primary_key("id")
            .build()
            .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        tracelake_compact::put_schema(&store, BASE_PATH, "tenantid-1", "default", &initial)
            .await
            .unwrap();
        let db = TraceLakeDb::open_in_memory("/aggregate-record-old-default")
            .await
            .unwrap();
        db.put_records(
            "tenantid-1",
            "default",
            &initial,
            &[tracelake_core::Record::new()
                .set("id", json!("a"))
                .set("score", json!(3))],
        )
        .await
        .unwrap();
        tracelake_compact::RecordCompactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&db)
            .await
            .unwrap();
        let evolved = TableSchema::builder("scores")
            .required_field("id", FieldType::String)
            .field("score", FieldType::I64)
            .required_field_with_default("team", FieldType::String, json!("blue"))
            .primary_key("id")
            .build()
            .unwrap();
        tracelake_compact::put_schema(&store, BASE_PATH, "tenantid-1", "default", &evolved)
            .await
            .unwrap();
        let request = AggregateRequest {
            group_by: vec!["team".to_string()],
            metrics: vec![AggregateMetric::Sum {
                field: "score".to_string(),
            }],
            filter: None,
            limit: 10,
        };
        let result = TraceLakeReader::new(db, store, BASE_PATH)
            .aggregate_records("tenantid-1", "default", "scores", &request)
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0]["team"], json!("blue"));
        assert_eq!(result.rows[0]["sum_score"], json!(3));
    }

    /// One copy of a span of trace t1: what it is called, when it starts,
    /// and a status that tells the copies apart.
    fn copy(span_id: &str, second: u32, status: tracelake_core::SpanStatus) -> Span {
        use chrono::TimeZone;
        Span {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            trace_id: "t1".to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: tracelake_core::SpanType::Llm,
            name: span_id.to_string(),
            start_time: chrono::Utc
                .with_ymd_and_hms(2026, 6, 16, 10, 0, second)
                .unwrap(),
            end_time: None,
            status,
            attributes: serde_json::Value::Null,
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
    async fn of_the_copies_of_a_span_aggregation_counts_the_one_a_fetch_keeps() {
        use slatedb::object_store::ObjectStore;
        use tracelake_core::SpanStatus::{Error, Ok as Fine, Timeout};

        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = tracelake_ingest::TraceLakeDb::open_in_memory("/aggregate-copies")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), "tracelake/segments");

        // Three segments, oldest first, and the hot store last, as a fetch
        // merges them.
        let layers: Vec<Vec<Span>> = vec![
            // The oldest copy of "in-three" starts last of its copies: the
            // segment decides, not the start time.
            vec![copy("in-three", 9, Fine), copy("only-here", 1, Fine)],
            // "twice-here" was sent twice with two start times before one
            // pass: inside one segment the later start is the later copy.
            vec![
                copy("in-three", 1, Error),
                copy("twice-here", 1, Fine),
                copy("twice-here", 5, Error),
            ],
            vec![copy("in-three", 2, Timeout), copy("hot-too", 7, Fine)],
            // The hot copy wins although it starts before the compacted one.
            vec![copy("hot-too", 1, Error)],
        ];
        let by_status = |spans: &[Span]| -> BTreeMap<String, i64> {
            let mut counts = BTreeMap::new();
            for span in spans {
                let status = serde_json::to_value(&span.status).expect("status");
                let status = status.as_str().expect("a status word").to_string();
                *counts.entry(status).or_default() += 1;
            }
            counts
        };
        let fetched = by_status(&crate::merge::merge_spans(&layers));
        let expected: BTreeMap<String, i64> = [("ok", 1), ("error", 2), ("timeout", 1)]
            .into_iter()
            .map(|(status, count)| (status.to_string(), count))
            .collect();
        assert_eq!(fetched, expected, "what a fetch keeps");

        let mut files = Vec::new();
        for (index, layer) in layers[..3].iter().enumerate() {
            let path = format!("tracelake/segments/tenant-1/default/segment-{index}.columns");
            let parquet = encode_parquet(&build_span_batch(layer).expect("batch")).expect("file");
            store
                .put(&Path::from(path.as_str()), parquet.into())
                .await
                .expect("column file should write");
            files.push(path);
        }
        let hot = hot_span_batch(&layers[3], &span_columns()).expect("batch");
        let request = AggregateRequest {
            group_by: vec!["status".to_string()],
            metrics: vec![AggregateMetric::Count],
            filter: None,
            limit: 10,
        };
        let result = reader
            .aggregate_files(
                AggregateInput {
                    files,
                    hot_batches: vec![hot],
                    scanned_segments: 3,
                    pruned_segments: 0,
                    dedupe_key: Some(vec!["trace_id".to_string(), "span_id".to_string()]),
                    dedupe_order: Some("start_time_ns"),
                    include_traces: None,
                    record_defaults: None,
                },
                &request,
                &span_columns(),
                None,
            )
            .await
            .expect("aggregation should run");
        let aggregated: BTreeMap<String, i64> = result
            .rows
            .iter()
            .map(|row| {
                let status = row["status"].as_str().expect("a status").to_string();
                (status, row["count"].as_i64().expect("a count"))
            })
            .collect();
        assert_eq!(
            aggregated, fetched,
            "aggregation counts the copies a fetch keeps"
        );
    }
}

//! `aggregate_records()` and `aggregate_spans()`: grouped metrics over the
//! Parquet column files that compaction writes beside each segment.

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, LargeStringArray, StringArray,
    StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use slatedb::object_store::path::Path;
use std::collections::{BTreeMap, HashSet};
use tempfile::TempDir;
use tracelake_compact::{
    build_record_batch, build_span_batch, encode_parquet, read_record_manifest,
};
use tracelake_core::{
    FieldType, NamespaceSchema, PathType, SegmentEntry, SegmentFileKind, Span, TableSchema,
};

use crate::path_filter::PathFilter;
use crate::trace_fetch::{QueryError, TraceLakeReader, tombstone_ids};

pub const DEFAULT_AGGREGATE_LIMIT: usize = 100;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AggregateRequest {
    #[serde(default)]
    pub group_by: Vec<String>,
    #[serde(default)]
    pub metrics: Vec<AggregateMetric>,
    /// Optional custom-path filter. Supported for span aggregation only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<PathFilter>,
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
    hot_parquet: Vec<Vec<u8>>,
    scanned_segments: u64,
    pruned_segments: u64,
    /// Identity columns used to prefer a hot row over a compacted duplicate.
    dedupe_key: Option<Vec<String>>,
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

        let manifest =
            read_record_manifest(&self.store, &self.base_path, tenant_id, namespace, table).await?;
        let files = manifest
            .as_ref()
            .map(|manifest| column_paths(&manifest.segments))
            .unwrap_or_default();
        let deleted = tombstone_ids(
            manifest.as_ref(),
            self.db
                .scan_record_tombstones(tenant_id, namespace, table)
                .await?,
        );
        let hot_records = self
            .db
            .get_table_records(tenant_id, namespace, table)
            .await?;
        let hot_parquet = if hot_records.is_empty() {
            Vec::new()
        } else {
            vec![encode_parquet(&build_record_batch(&schema, &hot_records)?)?]
        };

        self.aggregate_files(
            AggregateInput {
                files,
                hot_parquet,
                scanned_segments: 0,
                pruned_segments: 0,
                dedupe_key: Some(vec![schema.primary_key.clone()]),
            },
            request,
            &columns,
            Some((schema.primary_key.as_str(), deleted)),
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

        let manifest =
            tracelake_compact::read_manifest(&self.store, &self.base_path, tenant_id, namespace)
                .await?;
        let deleted = tombstone_ids(
            manifest.as_ref(),
            self.db.scan_trace_tombstones(tenant_id, namespace).await?,
        );
        let hot_spans = self.db.get_namespace_spans(tenant_id, namespace).await?;

        if let Some(filter) = &request.filter {
            let (spans, scanned, pruned) = self
                .collect_filtered_spans(
                    manifest.as_ref(),
                    &hot_spans,
                    &deleted,
                    filter,
                    path_schema.as_ref(),
                )
                .await?;
            if spans.is_empty() {
                return Ok(AggregateResult {
                    rows: Vec::new(),
                    scanned_segments: scanned,
                    pruned_segments: pruned,
                });
            }
            let parquet = encode_parquet(&build_span_batch(&spans)?)?;
            return self
                .aggregate_files(
                    AggregateInput {
                        files: Vec::new(),
                        hot_parquet: vec![parquet],
                        scanned_segments: scanned,
                        pruned_segments: pruned,
                        dedupe_key: Some(vec!["trace_id".to_string(), "span_id".to_string()]),
                    },
                    request,
                    &columns,
                    Some(("trace_id", deleted)),
                )
                .await;
        }

        let files = manifest
            .as_ref()
            .map(|manifest| column_paths(&manifest.segments))
            .unwrap_or_default();
        let hot: Vec<Span> = hot_spans
            .into_iter()
            .filter(|span| !deleted.contains(&span.trace_id))
            .collect();
        let hot_parquet = if hot.is_empty() {
            Vec::new()
        } else {
            vec![encode_parquet(&build_span_batch(&hot)?)?]
        };

        self.aggregate_files(
            AggregateInput {
                files,
                hot_parquet,
                scanned_segments: manifest
                    .as_ref()
                    .map(|manifest| manifest.segments.len() as u64)
                    .unwrap_or(0),
                pruned_segments: 0,
                dedupe_key: Some(vec!["trace_id".to_string(), "span_id".to_string()]),
            },
            request,
            &columns,
            Some(("trace_id", deleted)),
        )
        .await
    }

    /// Collects deduplicated spans from hot and compacted sources, keeps only
    /// traces that satisfy the filter, and reports segment pruning counts.
    async fn collect_filtered_spans(
        &self,
        manifest: Option<&tracelake_core::SegmentManifest>,
        hot_spans: &[Span],
        deleted: &HashSet<String>,
        filter: &PathFilter,
        schema: Option<&NamespaceSchema>,
    ) -> Result<(Vec<Span>, u64, u64), QueryError> {
        use std::collections::HashMap;

        let mut by_trace: HashMap<String, HashMap<String, Span>> = HashMap::new();
        let mut scanned = 0u64;
        let mut pruned = 0u64;

        let mut insert = |span: Span| {
            if deleted.contains(&span.trace_id) {
                return;
            }
            by_trace
                .entry(span.trace_id.clone())
                .or_default()
                .insert(span.span_id.clone(), span);
        };

        if let Some(manifest) = manifest {
            for entry in &manifest.segments {
                if !filter.may_match_segment(&entry.stats) {
                    pruned += 1;
                    continue;
                }
                scanned += 1;

                if let Some(index) = self.read_path_index(entry).await?
                    && let Some(trace_ids) = filter.matching_trace_ids(&index)
                {
                    if trace_ids.is_empty() {
                        continue;
                    }
                    for trace_id in trace_ids {
                        if let Some(spans) = self.read_segment_trace(entry, &trace_id).await? {
                            for span in spans {
                                insert(span);
                            }
                        }
                    }
                    continue;
                }

                for spans in self.read_segment_traces(entry).await? {
                    for span in spans {
                        insert(span);
                    }
                }
            }
        }

        for span in hot_spans {
            insert(span.clone());
        }

        let mut kept = Vec::new();
        for (trace_id, spans) in by_trace {
            if deleted.contains(&trace_id) {
                continue;
            }
            let mut all: Vec<&Span> = spans.values().collect();
            all.sort_by(|a, b| {
                a.start_time
                    .cmp(&b.start_time)
                    .then_with(|| a.span_id.cmp(&b.span_id))
            });
            if filter.matches_trace_spans_with_schema(&all, schema) {
                kept.extend(spans.into_values());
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
            hot_parquet,
            scanned_segments,
            pruned_segments,
            dedupe_key,
        } = input;
        let mut needed = needed_columns(request, columns)?;
        if let Some((column, ids)) = &deleted
            && !ids.is_empty()
            && !needed.iter().any(|(name, _)| name == column)
        {
            needed.push((column.to_string(), require_field(columns, column)?));
        }

        if files.is_empty() && hot_parquet.is_empty() {
            return Ok(AggregateResult {
                rows: Vec::new(),
                scanned_segments,
                pruned_segments,
            });
        }

        let dir = TempDir::new().map_err(aggregate_error)?;
        let context = SessionContext::new();
        let mut unions: Vec<String> = Vec::with_capacity(files.len() + hot_parquet.len());
        let exclude = register_tombstones(&context, &deleted)?;

        for (index, file) in files.iter().enumerate() {
            let bytes = self
                .store
                .get(&Path::from(file.as_str()))
                .await?
                .bytes()
                .await?;
            let path = dir.path().join(format!("{index}.parquet"));
            std::fs::write(&path, bytes).map_err(aggregate_error)?;

            let available = parquet_columns(&path)?;
            let table = format!("segment_{index}");
            context
                .register_parquet(
                    &table,
                    path.to_string_lossy().to_string(),
                    ParquetReadOptions::default(),
                )
                .await
                .map_err(aggregate_error)?;

            unions.push(match dedupe_key.as_deref() {
                Some(keys) => select_list_with(&needed, &available, &table, Some(keys), 0),
                None => select_list(&needed, &available, &table),
            });
        }

        for (index, bytes) in hot_parquet.into_iter().enumerate() {
            let path = dir.path().join(format!("hot_{index}.parquet"));
            std::fs::write(&path, bytes).map_err(aggregate_error)?;
            let available = parquet_columns(&path)?;
            let table = format!("hot_{index}");
            context
                .register_parquet(
                    &table,
                    path.to_string_lossy().to_string(),
                    ParquetReadOptions::default(),
                )
                .await
                .map_err(aggregate_error)?;
            unions.push(match dedupe_key.as_deref() {
                Some(keys) => select_list_with(&needed, &available, &table, Some(keys), 1),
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
    select_list_with(needed, available, table, None, 0)
}

fn select_list_with(
    needed: &[(String, FieldType)],
    available: &HashSet<String>,
    table: &str,
    dedupe_keys: Option<&[String]>,
    hot: u8,
) -> String {
    let mut columns: Vec<String> = needed
        .iter()
        .map(|(field, field_type)| {
            if available.contains(field) {
                quote(field)
            } else {
                format!(
                    "CAST(NULL AS {}) AS {}",
                    sql_type(*field_type),
                    quote(field)
                )
            }
        })
        .collect();

    if let Some(keys) = dedupe_keys {
        let expression = keys
            .iter()
            .map(|key| quote(key))
            .collect::<Vec<_>>()
            .join(" || '\u{1f}' || ");
        columns.push(format!("{expression} AS \"__dedupe\""));
        columns.push(format!("{hot} AS \"__hot\""));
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
    sql.push_str(&format!(" LIMIT {}", request.limit.max(1)));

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
        "SELECT *, ROW_NUMBER() OVER (PARTITION BY \"__dedupe\" ORDER BY \"__hot\" DESC) AS \"__rn\" FROM ({})",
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
    sql.push_str(&format!(" LIMIT {}", request.limit.max(1)));
    sql
}

fn quote(field: &str) -> String {
    format!("\"{}\"", field.replace('"', "\"\""))
}

fn sql_type(field_type: FieldType) -> &'static str {
    match field_type {
        FieldType::String | FieldType::Json => "VARCHAR",
        FieldType::I64 | FieldType::Timestamp => "BIGINT",
        FieldType::F64 => "DOUBLE",
        FieldType::Bool => "BOOLEAN",
    }
}

fn parquet_columns(path: &std::path::Path) -> Result<HashSet<String>, QueryError> {
    let file = std::fs::File::open(path).map_err(aggregate_error)?;
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(aggregate_error)?;

    Ok(builder
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect())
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
}

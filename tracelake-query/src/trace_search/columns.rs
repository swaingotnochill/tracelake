//! Attribute values decoded once per segment and path.
//!
//! A custom-filter predicate the path index cannot answer (an array path, an
//! operator the index does not support, a path it did not record, a segment
//! without an index) is answered from the path's values for every span of
//! the segment. They are decoded from the trace pack the first time a search
//! needs them, skipping payloads, and cached process-wide, so later searches
//! on the same path read no pack at all.

use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;
use tracelake_core::{
    Path, PathSegment, SegmentEntry, SegmentFileKind, SummaryTable, TracePack, decode_trace_pack,
};

use super::cache::Bits;
use super::layers::SegmentTable;
use crate::path_filter::{PathPredicate, resolve_value};
use crate::trace_fetch::{QueryError, TraceLakeReader};

/// Most threads decoding one pack's values.
const MAX_DECODE_THREADS: usize = 4;

/// Bytes accounted per cached value on top of its text.
const VALUE_OVERHEAD_BYTES: usize = 64;

/// One path's values for the spans of a segment that have it.
pub struct PathValues {
    /// (span ordinal, non-null values the path resolves to), by ordinal.
    pub spans: Vec<(u32, Vec<Value>)>,
}

impl PathValues {
    /// The span ordinals whose values satisfy the predicate's operator.
    pub fn matching(&self, predicate: &PathPredicate, span_count: usize) -> Bits {
        let mut bits = Bits::new(span_count);
        for (span, values) in &self.spans {
            let refs: Vec<&Value> = values.iter().collect();
            if predicate.matches_span_values(&refs) {
                bits.set(*span as usize);
            }
        }
        bits
    }

    fn heap_bytes(&self) -> usize {
        self.spans
            .iter()
            .flat_map(|(_, values)| values.iter())
            .map(|value| VALUE_OVERHEAD_BYTES + value.to_string().len())
            .sum::<usize>()
            .max(1)
    }
}

/// A stored span's attributes, every other field skipped.
#[derive(Deserialize)]
struct AttributesOnly {
    #[serde(default)]
    attributes: Value,
}

impl TraceLakeReader {
    /// The values of `path` (an `attributes` path) for every span of a
    /// segment, decoded from its pack on first use.
    pub(crate) async fn segment_path_values(
        &self,
        entry: &SegmentEntry,
        table: &Arc<SegmentTable>,
        path: &str,
    ) -> Result<Arc<PathValues>, QueryError> {
        let pack = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .ok_or(QueryError::MissingSegmentFile {
                segment_id: entry.segment_id.clone(),
                kind: SegmentFileKind::TracePack.extension(),
            })?;
        let key = ((pack.path.clone(), pack.crc32), path.to_string());
        if let Some(values) = self.search.path_values.get(&key) {
            return Ok(values);
        }
        let bytes = self.fetch_object(&pack.path).await?;
        let table = Arc::clone(table);
        let parsed = Path::parse(path).map_err(|error| QueryError::InvalidQuery {
            reason: format!("invalid path '{path}': {error}"),
        })?;
        let values =
            tokio::task::spawn_blocking(move || decode_path_values(&bytes, &table.table, &parsed))
                .await
                .map_err(|error| QueryError::InvalidQuery {
                    reason: format!("path values task failed: {error}"),
                })??;
        let values = Arc::new(values);
        self.search
            .path_values
            .insert(key, Arc::clone(&values), values.heap_bytes());
        Ok(values)
    }
}

/// Decodes one path's values for every span of a pack, numbering spans as
/// the segment's table does: a trace's spans are consecutive, in stored
/// order, starting at the trace's first row.
fn decode_path_values(
    bytes: &[u8],
    table: &SummaryTable,
    path: &Path,
) -> Result<PathValues, QueryError> {
    let first = first_rows(table);
    let pack = decode_trace_pack(bytes)?;
    let trace_ids = pack.trace_ids()?;
    let threads = std::thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .clamp(1, MAX_DECODE_THREADS);
    let per_thread = trace_ids.len().div_ceil(threads).max(1);
    let mut spans = std::thread::scope(|scope| {
        let workers: Vec<_> = trace_ids
            .chunks(per_thread)
            .map(|chunk| {
                let (pack, first) = (&pack, &first);
                scope.spawn(move || decode_traces(pack, chunk, table, first, path))
            })
            .collect();
        let mut spans = Vec::new();
        for worker in workers {
            spans.extend(
                worker
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))?,
            );
        }
        Ok::<_, QueryError>(spans)
    })?;
    spans.sort_by_key(|(ordinal, _)| *ordinal);
    Ok(PathValues { spans })
}

/// Decodes one path's values for some traces of a pack.
fn decode_traces(
    pack: &TracePack<'_>,
    trace_ids: &[String],
    table: &SummaryTable,
    first: &[u32],
    path: &Path,
) -> Result<Vec<(u32, Vec<Value>)>, QueryError> {
    let rest: &[PathSegment] = path.segments().get(1..).unwrap_or(&[]);
    let mut spans = Vec::new();
    for trace_id in trace_ids {
        let start = table
            .find_trace(trace_id)
            .and_then(|trace| first.get(trace as usize).copied());
        let Some(start) = start else {
            continue;
        };
        let decoded: Vec<AttributesOnly> = pack.read_trace_as(trace_id)?.unwrap_or_default();
        for (offset, span) in decoded.iter().enumerate() {
            let values: Vec<Value> = resolve_value(&span.attributes, rest)
                .into_iter()
                .filter(|value| !value.is_null())
                .cloned()
                .collect();
            if !values.is_empty() {
                let ordinal = start.saturating_add(u32::try_from(offset).unwrap_or(u32::MAX));
                spans.push((ordinal, values));
            }
        }
    }
    Ok(spans)
}

/// The first row (span ordinal) of every trace of a table.
fn first_rows(table: &SummaryTable) -> Vec<u32> {
    let mut first = vec![u32::MAX; table.trace_count()];
    for (row, trace) in table.spans.trace.iter().enumerate() {
        if let Some(slot) = first.get_mut(*trace as usize) {
            *slot = (*slot).min(u32::try_from(row).unwrap_or(u32::MAX));
        }
    }
    first
}

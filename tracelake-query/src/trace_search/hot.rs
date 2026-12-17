//! Summary tables of the hot store's traces.
//!
//! Every hot trace gets its own small summary table. Tables are cached per
//! namespace and rebuilt only for traces whose spans changed since the last
//! search, so a search over a busy hot store does not redo the work for
//! every trace.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use tracelake_core::SummaryTable;
use tracelake_core::trace_summary::{SpanRow, SummaryBuilder};
use tracelake_ingest::HotTrace;

/// Most threads that build hot trace tables at once.
const MAX_BUILD_THREADS: usize = 4;

/// Fewest changed traces worth a thread of their own.
const MIN_TRACES_PER_THREAD: usize = 256;

use crate::trace_fetch::{QueryError, TraceLakeReader};

/// A hot trace and its summary table (one trace, ordinal 0).
pub struct HotTraceTable {
    /// The trace.
    pub trace: Arc<HotTrace>,
    /// Its summary; span ordinal `i` is `trace.raw[i]`.
    pub table: Arc<SummaryTable>,
}

/// The hot store of one namespace as summary tables.
pub struct HotTables {
    /// Changes whenever the namespace's hot spans or tombstones change.
    pub version: u64,
    /// Hot traces sorted by trace id.
    pub traces: Vec<HotTraceTable>,
    /// Trace ids deleted in the hot store.
    pub tombstones: Vec<String>,
}

/// Bytes accounted per hot trace on top of its table.
const HOT_TRACE_OVERHEAD_BYTES: usize = 64;

impl HotTables {
    /// Approximate heap bytes of the tables (the spans themselves belong to
    /// the hot store and are not counted).
    pub fn heap_bytes(&self) -> usize {
        self.traces
            .iter()
            .map(|entry| entry.table.heap_bytes() + HOT_TRACE_OVERHEAD_BYTES)
            .sum::<usize>()
            .max(1)
    }

    /// The hot trace with this id.
    pub fn find(&self, trace_id: &str) -> Option<&HotTraceTable> {
        self.traces
            .binary_search_by(|entry| entry.trace.trace_id.as_str().cmp(trace_id))
            .ok()
            .and_then(|found| self.traces.get(found))
    }
}

impl TraceLakeReader {
    /// The namespace's hot traces as summary tables, reusing the table of
    /// every trace that did not change since the last call.
    pub(crate) async fn hot_tables(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<Arc<HotTables>, QueryError> {
        let snapshot = self.db.hot_namespace(tenant_id, namespace).await?;
        let key = (tenant_id.to_string(), namespace.to_string());
        let previous = self.search.hot(&key);
        if let Some(previous) = &previous
            && previous.version == snapshot.version
        {
            return Ok(Arc::clone(previous));
        }
        let (current, reuse) = (snapshot.traces.clone(), previous.clone());
        let traces =
            tokio::task::spawn_blocking(move || refresh_tables(&current, reuse.as_deref()))
                .await
                .map_err(super::text::blocking_failed)??;
        let tables = Arc::new(HotTables {
            version: snapshot.version,
            traces,
            tombstones: snapshot
                .tombstones
                .iter()
                .map(|tombstone| tombstone.id.clone())
                .collect(),
        });
        self.search.store_hot(key, Arc::clone(&tables));
        Ok(tables)
    }
}

/// Tables for the current hot traces: reused from `previous` for traces
/// whose version did not change, built for the others.
fn refresh_tables(
    current: &[Arc<HotTrace>],
    previous: Option<&HotTables>,
) -> Result<Vec<HotTraceTable>, QueryError> {
    let reusable: HashMap<&str, &HotTraceTable> = previous
        .iter()
        .flat_map(|previous| previous.traces.iter())
        .map(|entry| (entry.trace.trace_id.as_str(), entry))
        .collect();
    let changed: Vec<&Arc<HotTrace>> = current
        .iter()
        .filter(|trace| {
            !reusable
                .get(trace.trace_id.as_str())
                .is_some_and(|entry| entry.trace.version == trace.version)
        })
        .collect();
    let mut built: HashMap<&str, Arc<SummaryTable>> = build_tables(&changed)?;
    let mut traces = Vec::with_capacity(current.len());
    for trace in current {
        let table = match built.remove(trace.trace_id.as_str()) {
            Some(table) => table,
            None => reusable
                .get(trace.trace_id.as_str())
                .map(|entry| Arc::clone(&entry.table))
                .ok_or_else(|| QueryError::InvalidQuery {
                    reason: format!("hot trace {} has no table", trace.trace_id),
                })?,
        };
        traces.push(HotTraceTable {
            trace: Arc::clone(trace),
            table,
        });
    }
    Ok(traces)
}

/// Builds the tables of changed hot traces, on up to
/// [`MAX_BUILD_THREADS`] threads when there are many.
fn build_tables<'a>(
    traces: &[&'a Arc<HotTrace>],
) -> Result<HashMap<&'a str, Arc<SummaryTable>>, QueryError> {
    let threads = std::thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .min(MAX_BUILD_THREADS)
        .min(traces.len() / MIN_TRACES_PER_THREAD)
        .max(1);
    let per_thread = traces.len().div_ceil(threads).max(1);
    std::thread::scope(|scope| {
        let workers: Vec<_> = traces
            .chunks(per_thread)
            .map(|chunk| {
                scope.spawn(move || {
                    chunk
                        .iter()
                        .map(|trace| {
                            Ok((trace.trace_id.as_str(), Arc::new(hot_trace_table(trace)?)))
                        })
                        .collect::<Result<Vec<_>, QueryError>>()
                })
            })
            .collect();
        let mut built = HashMap::with_capacity(traces.len());
        for worker in workers {
            let tables = worker
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
            built.extend(tables);
        }
        Ok(built)
    })
}

/// A copy of a span row without its previews.
fn without_previews(row: &SpanRow) -> SpanRow {
    SpanRow {
        span_id: row.span_id.clone(),
        parent_span_id: row.parent_span_id.clone(),
        name: row.name.clone(),
        span_type: row.span_type.clone(),
        status: row.status,
        start_ns: row.start_ns,
        end_ns: row.end_ns,
        model: row.model.clone(),
        tags: row.tags.clone(),
        cost_usd: row.cost_usd,
        tokens: row.tokens,
        scores: row.scores.clone(),
        error: row.error.clone(),
        previews: None,
    }
}

/// The summary table of one hot trace, from the span rows the hot store
/// computed when the spans were written: nothing is decoded here. Previews
/// are kept for the spans a root can be chosen from: spans without a
/// parent in the trace, and the earliest span.
fn hot_trace_table(trace: &HotTrace) -> Result<SummaryTable, QueryError> {
    let ids: HashSet<&str> = trace.rows.iter().map(|row| row.span_id.as_str()).collect();
    let earliest = trace
        .rows
        .iter()
        .enumerate()
        .min_by(|(_, a), (_, b)| {
            a.start_ns
                .cmp(&b.start_ns)
                .then_with(|| a.span_id.cmp(&b.span_id))
        })
        .map(|(index, _)| index);
    let mut builder = SummaryBuilder::new();
    for (index, row) in trace.rows.iter().enumerate() {
        let candidate = Some(index) == earliest
            || row
                .parent_span_id
                .as_deref()
                .is_none_or(|parent| !ids.contains(parent));
        if candidate {
            builder.push_row(&trace.trace_id, row)?;
        } else {
            builder.push_row(&trace.trace_id, &without_previews(row))?;
        }
    }
    Ok(builder.finish()?)
}

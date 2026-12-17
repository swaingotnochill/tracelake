//! Attribute values of hot spans, decoded once per trace version and path.
//!
//! A custom-filter predicate on a hot trace is answered from the path's
//! values, like a segment's ([`super::columns`]). Each trace's values are
//! decoded from its stored spans the first time a search asks for the path
//! and kept until the trace changes, so a search over a large hot store does
//! not decode every hot span again. Only the path's values are kept, never
//! whole spans.

use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use tracelake_core::{Path, PathSegment};
use tracelake_ingest::HotTrace;

use super::cache::{ByteLru, NamespaceKey};
use super::hot::HotTables;
use crate::path_filter::resolve_value;
use crate::trace_fetch::QueryError;

/// Most threads decoding hot values at once.
const MAX_DECODE_THREADS: usize = 4;

/// Fewest changed traces worth a decoding thread of their own.
const MIN_TRACES_PER_THREAD: usize = 256;

/// One hot trace's values of one path: per stored span (by ordinal), the
/// values the path resolves to.
pub type TraceValues = Arc<Vec<Vec<Value>>>;

/// One path's values for every hot trace of a namespace.
#[derive(Default)]
struct PathEntry {
    /// Trace id to (trace version, values).
    traces: HashMap<String, (u64, TraceValues)>,
}

/// A namespace and an attribute path.
type PathKey = (NamespaceKey, String);

/// Hot path values by namespace and path, bounded in bytes
/// ([`super::cache::HOT_VALUES_CACHE_BYTES`]).
pub struct HotValues {
    entries: ByteLru<PathKey, Mutex<PathEntry>>,
}

impl Default for HotValues {
    fn default() -> Self {
        Self {
            entries: ByteLru::new(super::cache::HOT_VALUES_CACHE_BYTES),
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// A stored span's attributes, every other field skipped.
#[derive(Deserialize)]
struct AttributesOnly {
    #[serde(default)]
    attributes: Value,
}

impl HotValues {
    /// The values of `path` for every hot trace, decoding only traces that
    /// changed since the last call. Returns trace id to values.
    pub fn path_values(
        &self,
        namespace: &NamespaceKey,
        path: &str,
        hot: &HotTables,
    ) -> Result<HashMap<String, TraceValues>, QueryError> {
        let key = (namespace.clone(), path.to_string());
        let entry = match self.entries.get(&key) {
            Some(entry) => entry,
            None => {
                let entry = Arc::new(Mutex::new(PathEntry::default()));
                self.entries.insert(key.clone(), Arc::clone(&entry), 1);
                entry
            }
        };
        let parsed = Path::parse(path).map_err(|error| QueryError::InvalidQuery {
            reason: format!("invalid path '{path}': {error}"),
        })?;
        let mut entry = lock(&entry);
        let changed: Vec<&HotTrace> = hot
            .traces
            .iter()
            .map(|table| table.trace.as_ref())
            .filter(|trace| {
                !entry
                    .traces
                    .get(&trace.trace_id)
                    .is_some_and(|(version, _)| *version == trace.version)
            })
            .collect();
        let mut decoded = decode_all(&changed, &parsed)?;
        let mut current = HashMap::with_capacity(hot.traces.len());
        for table in &hot.traces {
            let trace = &table.trace;
            let values = match decoded.remove(trace.trace_id.as_str()) {
                Some(values) => Arc::new(values),
                None => entry
                    .traces
                    .get(&trace.trace_id)
                    .map(|(_, values)| Arc::clone(values))
                    .unwrap_or_default(),
            };
            current.insert(trace.trace_id.clone(), (trace.version, values));
        }
        let answer = current
            .iter()
            .map(|(trace_id, (_, values))| (trace_id.clone(), Arc::clone(values)))
            .collect();
        let bytes = current
            .values()
            .map(|(_, values)| values_bytes(values))
            .sum();
        entry.traces = current;
        drop(entry);
        self.account(key, bytes);
        Ok(answer)
    }
}

impl HotValues {
    /// Records the bytes a path's entry now holds.
    fn account(&self, key: PathKey, bytes: usize) {
        if let Some(entry) = self.entries.get(&key) {
            self.entries.insert(key, entry, bytes.max(1));
        }
    }
}

/// Bytes accounted per decoded value on top of its text.
const VALUE_OVERHEAD_BYTES: usize = 64;

/// Approximate heap bytes of one trace's values.
fn values_bytes(values: &[Vec<Value>]) -> usize {
    values
        .iter()
        .flatten()
        .map(|value| VALUE_OVERHEAD_BYTES + value.to_string().len())
        .sum::<usize>()
        + std::mem::size_of_val(values)
}

/// Decodes one path's values for several hot traces, on up to
/// [`MAX_DECODE_THREADS`] threads.
fn decode_all<'a>(
    traces: &[&'a HotTrace],
    path: &Path,
) -> Result<HashMap<&'a str, Vec<Vec<Value>>>, QueryError> {
    let threads = std::thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .min(MAX_DECODE_THREADS)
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
                        .map(|trace| Ok((trace.trace_id.as_str(), trace_values(trace, path)?)))
                        .collect::<Result<Vec<_>, QueryError>>()
                })
            })
            .collect();
        let mut decoded = HashMap::with_capacity(traces.len());
        for worker in workers {
            decoded.extend(
                worker
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))?,
            );
        }
        Ok(decoded)
    })
}

/// Decodes one path's values for every stored span of a hot trace.
fn trace_values(trace: &HotTrace, path: &Path) -> Result<Vec<Vec<Value>>, QueryError> {
    let rest: &[PathSegment] = path.segments().get(1..).unwrap_or(&[]);
    let mut values = Vec::with_capacity(trace.raw.len());
    for raw in &trace.raw {
        let span: AttributesOnly = serde_json::from_slice(raw).map_err(QueryError::SpanDecode)?;
        values.push(
            resolve_value(&span.attributes, rest)
                .into_iter()
                .filter(|value| !value.is_null())
                .cloned()
                .collect(),
        );
    }
    Ok(values)
}

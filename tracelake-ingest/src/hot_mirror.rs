//! In-memory mirror of a writer's hot spans and hot trace tombstones.
//!
//! A writer keeps every hot span it holds in SlateDB here as well, so a query
//! can read a namespace's hot spans without scanning SlateDB keys. Right after
//! a compaction such a scan steps over the deleted copy of every compacted
//! span, which made searches take seconds. [`crate::TraceLakeDb`] changes the
//! mirror in the same critical section as the SlateDB write it mirrors.
//!
//! Each span is kept as the JSON bytes SlateDB stores for it, decoded only on
//! demand (a decoded span takes about five times the memory of its JSON),
//! together with its search row ([`SpanRow`] with previews), built when the
//! span is written, so a search never decodes a hot span.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tracelake_core::trace_summary::SpanRow;
use tracelake_core::{Span, Tombstone, encode_span_storage_key};

use crate::ingest::IngestError;

/// Source of every hot version number in the process. Versions are never
/// reused, not even by two stores opened one after the other, so a cache
/// keyed by version cannot confuse them. 0 is kept for "no hot data".
static NEXT_VERSION: AtomicU64 = AtomicU64::new(1);

/// A version number no earlier call returned.
pub(crate) fn next_version() -> u64 {
    NEXT_VERSION.fetch_add(1, Ordering::Relaxed)
}

/// One span's stored JSON, shared between the mirror and its snapshots.
pub type RawSpan = Arc<[u8]>;

/// Snapshot of one namespace's hot data. It does not change; a later write
/// produces a new snapshot with a new version.
#[derive(Debug, Default, PartialEq)]
pub struct HotNamespace {
    /// Changes whenever a hot span or hot trace tombstone of the namespace is
    /// written or removed. 0 for a namespace with no hot data.
    pub version: u64,
    /// Traces with at least one hot span, sorted by trace id.
    pub traces: Vec<Arc<HotTrace>>,
    /// Hot trace tombstones, sorted by trace id. Compaction moves them into
    /// the manifest.
    pub tombstones: Vec<Tombstone>,
}

impl HotNamespace {
    /// The hot spans of one trace, if it has any.
    pub fn trace(&self, trace_id: &str) -> Option<&Arc<HotTrace>> {
        self.traces
            .binary_search_by(|trace| trace.trace_id.as_str().cmp(trace_id))
            .ok()
            .and_then(|index| self.traces.get(index))
    }

    /// Number of hot spans.
    pub fn span_count(&self) -> usize {
        self.traces.iter().map(|trace| trace.raw.len()).sum()
    }

    /// Whether the namespace has neither hot spans nor hot tombstones.
    pub fn is_empty(&self) -> bool {
        self.traces.is_empty() && self.tombstones.is_empty()
    }
}

/// The hot spans of one trace. It does not change once built.
#[derive(Debug, PartialEq)]
pub struct HotTrace {
    pub trace_id: String,
    /// Changes whenever a hot span of this trace is written or removed.
    pub version: u64,
    /// Each span's stored JSON, in storage key order: start time, then span
    /// id. Decode with [`HotTrace::spans`], or into a smaller type of your
    /// own.
    pub raw: Vec<RawSpan>,
    /// Each span's search row with input and output previews, built when the
    /// span was written or loaded; `rows[i]` belongs to `raw[i]`.
    pub rows: Vec<Arc<SpanRow>>,
}

impl HotTrace {
    /// Decodes every span of the trace, in storage key order.
    pub fn spans(&self) -> Result<Vec<Span>, IngestError> {
        self.raw.iter().map(|raw| decode_span(raw)).collect()
    }

    /// Number of hot spans of the trace.
    pub fn span_count(&self) -> usize {
        self.raw.len()
    }
}

/// The hot spans of one trace taken for compaction, still encoded.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingTrace {
    pub tenant_id: String,
    pub namespace: String,
    pub trace_id: String,
    /// Each span's stored JSON, in storage key order.
    pub raw: Vec<RawSpan>,
}

impl PendingTrace {
    /// Decodes every span of the trace, in storage key order.
    pub fn spans(&self) -> Result<Vec<Span>, IngestError> {
        self.raw.iter().map(|raw| decode_span(raw)).collect()
    }
}

/// Decodes one span's stored JSON.
pub(crate) fn decode_span(raw: &[u8]) -> Result<Span, IngestError> {
    Ok(serde_json::from_slice(raw)?)
}

/// One change to apply to the mirror after SlateDB accepted it.
#[derive(Debug, Clone)]
pub(crate) enum MirrorChange {
    PutSpan {
        key: Vec<u8>,
        owner: TraceOwner,
        raw: RawSpan,
        row: Arc<SpanRow>,
    },
    DeleteSpan {
        key: Vec<u8>,
        owner: TraceOwner,
    },
    PutTombstone {
        owner: TraceOwner,
        deleted_at_ns: i64,
    },
    DeleteTombstone {
        owner: TraceOwner,
    },
}

/// Tenant, namespace, and trace a key belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct TraceOwner {
    pub tenant_id: String,
    pub namespace: String,
    pub trace_id: String,
}

impl TraceOwner {
    /// The owner of a span.
    pub(crate) fn of(span: &Span) -> Self {
        Self {
            tenant_id: span.tenant_id.clone(),
            namespace: span.namespace.clone(),
            trace_id: span.trace_id.clone(),
        }
    }

    fn namespace_key(&self) -> (String, String) {
        (self.tenant_id.clone(), self.namespace.clone())
    }
}

/// A stored span with its storage key.
pub(crate) type KeyedRaw = (Vec<u8>, RawSpan);

/// The mirror itself: namespace, then trace id, then storage key.
#[derive(Debug, Default)]
pub(crate) struct HotMirror {
    namespaces: HashMap<(String, String), MirrorNamespace>,
}

#[derive(Debug, Default)]
struct MirrorNamespace {
    version: u64,
    traces: BTreeMap<String, MirrorTrace>,
    tombstones: BTreeMap<String, i64>,
    snapshot: Option<Arc<HotNamespace>>,
}

/// One hot span: its stored JSON and its search row.
type MirrorSpan = (RawSpan, Arc<SpanRow>);

#[derive(Debug, Default)]
struct MirrorTrace {
    version: u64,
    spans: BTreeMap<Vec<u8>, MirrorSpan>,
    snapshot: Option<Arc<HotTrace>>,
}

impl HotMirror {
    /// Applies changes in order under one new version.
    pub(crate) fn apply(&mut self, changes: Vec<MirrorChange>) {
        if changes.is_empty() {
            return;
        }
        let version = next_version();
        for change in changes {
            self.apply_one(change, version);
        }
    }

    fn apply_one(&mut self, change: MirrorChange, version: u64) {
        match change {
            MirrorChange::PutSpan {
                key,
                owner,
                raw,
                row,
            } => {
                let namespace = self.touch(&owner, version);
                let trace = namespace.traces.entry(owner.trace_id).or_default();
                trace.touch(version);
                trace.spans.insert(key, (raw, row));
            }
            MirrorChange::DeleteSpan { key, owner } => self.delete_span(&key, &owner, version),
            MirrorChange::PutTombstone {
                owner,
                deleted_at_ns,
            } => {
                let namespace = self.touch(&owner, version);
                namespace.tombstones.insert(owner.trace_id, deleted_at_ns);
            }
            MirrorChange::DeleteTombstone { owner } => {
                let Some(namespace) = self.namespaces.get_mut(&owner.namespace_key()) else {
                    return;
                };
                if namespace.tombstones.remove(&owner.trace_id).is_some() {
                    namespace.touch(version);
                }
                self.drop_if_empty(&owner);
            }
        }
    }

    fn delete_span(&mut self, key: &[u8], owner: &TraceOwner, version: u64) {
        let Some(namespace) = self.namespaces.get_mut(&owner.namespace_key()) else {
            return;
        };
        let Some(trace) = namespace.traces.get_mut(&owner.trace_id) else {
            return;
        };
        if trace.spans.remove(key).is_none() {
            return;
        }
        trace.touch(version);
        if trace.spans.is_empty() {
            namespace.traces.remove(&owner.trace_id);
        }
        namespace.touch(version);
        self.drop_if_empty(owner);
    }

    /// The namespace of `owner`, created if needed, marked as changed.
    fn touch(&mut self, owner: &TraceOwner, version: u64) -> &mut MirrorNamespace {
        let namespace = self.namespaces.entry(owner.namespace_key()).or_default();
        namespace.touch(version);
        namespace
    }

    fn drop_if_empty(&mut self, owner: &TraceOwner) {
        let key = owner.namespace_key();
        if self
            .namespaces
            .get(&key)
            .is_some_and(|namespace| namespace.traces.is_empty() && namespace.tombstones.is_empty())
        {
            self.namespaces.remove(&key);
        }
    }

    /// The hot span stored under `key`, if any.
    pub(crate) fn span(&self, owner: &TraceOwner, key: &[u8]) -> Option<&RawSpan> {
        self.namespaces
            .get(&owner.namespace_key())?
            .traces
            .get(&owner.trace_id)?
            .spans
            .get(key)
            .map(|(raw, _)| raw)
    }

    /// Whether the trace has a hot tombstone.
    pub(crate) fn has_tombstone(&self, owner: &TraceOwner) -> bool {
        self.namespaces
            .get(&owner.namespace_key())
            .is_some_and(|namespace| namespace.tombstones.contains_key(&owner.trace_id))
    }

    /// Storage keys and spans of one trace, in key order.
    pub(crate) fn trace_spans(&self, owner: &TraceOwner) -> Vec<KeyedRaw> {
        self.namespaces
            .get(&owner.namespace_key())
            .and_then(|namespace| namespace.traces.get(&owner.trace_id))
            .map(|trace| {
                trace
                    .spans
                    .iter()
                    .map(|(key, (raw, _))| (key.clone(), Arc::clone(raw)))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The hot spans of one namespace with their storage keys, in key order.
    pub(crate) fn namespace_spans(&self, tenant_id: &str, namespace: &str) -> Vec<KeyedRaw> {
        let key = (tenant_id.to_string(), namespace.to_string());
        let mut spans: Vec<KeyedRaw> = self
            .namespaces
            .get(&key)
            .into_iter()
            .flat_map(|namespace| namespace.traces.values())
            .flat_map(|trace| trace.spans.iter())
            .map(|(key, (raw, _))| (key.clone(), Arc::clone(raw)))
            .collect();
        spans.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        spans
    }

    /// Whole traces for one compaction pass, namespace by namespace and trace
    /// by trace: traces are taken until the next one would pass
    /// `max_spans` (the first is always taken). A trace for which `skip`
    /// returns true is passed over and does not count. Spans of a trace come
    /// in key order.
    pub(crate) fn take_traces(
        &self,
        max_spans: usize,
        skip: impl Fn(&str, &str, &str) -> bool,
    ) -> Vec<PendingTrace> {
        let mut names: Vec<&(String, String)> = self.namespaces.keys().collect();
        names.sort();
        let mut taken: Vec<PendingTrace> = Vec::new();
        let mut spans = 0usize;
        for name in names {
            let Some(namespace) = self.namespaces.get(name) else {
                continue;
            };
            for (trace_id, trace) in &namespace.traces {
                if skip(&name.0, &name.1, trace_id) {
                    continue;
                }
                if spans > 0 && spans.saturating_add(trace.spans.len()) > max_spans {
                    return taken;
                }
                spans += trace.spans.len();
                taken.push(PendingTrace {
                    tenant_id: name.0.clone(),
                    namespace: name.1.clone(),
                    trace_id: trace_id.clone(),
                    raw: trace
                        .spans
                        .values()
                        .map(|(raw, _)| Arc::clone(raw))
                        .collect(),
                });
            }
        }
        taken
    }

    /// Every (tenant, namespace) with a hot span or a hot trace tombstone,
    /// sorted.
    pub(crate) fn namespace_names(&self) -> Vec<(String, String)> {
        let mut names: Vec<(String, String)> = self.namespaces.keys().cloned().collect();
        names.sort();
        names
    }

    /// Number of hot spans per (tenant, namespace) that has any.
    pub(crate) fn span_counts(&self) -> BTreeMap<(String, String), i64> {
        self.namespaces
            .iter()
            .filter_map(|(name, namespace)| {
                let spans: usize = namespace
                    .traces
                    .values()
                    .map(|trace| trace.spans.len())
                    .sum();
                (spans > 0).then(|| (name.clone(), i64::try_from(spans).unwrap_or(i64::MAX)))
            })
            .collect()
    }

    /// Every hot span of every namespace with its storage key, in key order.
    pub(crate) fn all_spans(&self) -> Vec<KeyedRaw> {
        let mut spans: Vec<KeyedRaw> = self
            .namespaces
            .values()
            .flat_map(|namespace| namespace.traces.values())
            .flat_map(|trace| trace.spans.iter())
            .map(|(key, (raw, _))| (key.clone(), Arc::clone(raw)))
            .collect();
        spans.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        spans
    }

    /// The current snapshot of one namespace. Built only when the namespace
    /// changed since the last call; traces that did not change are shared.
    pub(crate) fn snapshot(&mut self, tenant_id: &str, namespace: &str) -> Arc<HotNamespace> {
        let key = (tenant_id.to_string(), namespace.to_string());
        let Some(mirrored) = self.namespaces.get_mut(&key) else {
            return Arc::new(HotNamespace::default());
        };
        if let Some(snapshot) = &mirrored.snapshot {
            return Arc::clone(snapshot);
        }
        let snapshot = Arc::new(HotNamespace {
            version: mirrored.version,
            traces: mirrored
                .traces
                .iter_mut()
                .map(|(trace_id, trace)| trace.snapshot(trace_id))
                .collect(),
            tombstones: mirrored
                .tombstones
                .iter()
                .map(|(id, deleted_at_ns)| Tombstone {
                    id: id.clone(),
                    deleted_at_ns: *deleted_at_ns,
                })
                .collect(),
        });
        mirrored.snapshot = Some(Arc::clone(&snapshot));
        snapshot
    }
}

impl MirrorNamespace {
    fn touch(&mut self, version: u64) {
        self.version = version;
        self.snapshot = None;
    }
}

impl MirrorTrace {
    fn touch(&mut self, version: u64) {
        self.version = version;
        self.snapshot = None;
    }

    fn snapshot(&mut self, trace_id: &str) -> Arc<HotTrace> {
        let spans = &self.spans;
        let version = self.version;
        Arc::clone(self.snapshot.get_or_insert_with(|| {
            Arc::new(HotTrace {
                trace_id: trace_id.to_string(),
                version,
                raw: spans.values().map(|(raw, _)| Arc::clone(raw)).collect(),
                rows: spans.values().map(|(_, row)| Arc::clone(row)).collect(),
            })
        }))
    }
}

/// Reads a span back from the hot store: the span and its search row, or the
/// reason the entry cannot be read. A stored entry is readable when ingest
/// would accept it today under the same key: the value decodes as a span,
/// the key is the storage key of that span, and a search row can be built
/// for it. Anything else cannot be served, and would stop compaction: a span
/// stored under another span's key is never deleted after it is published
/// (compaction deletes by the span's own key), and a span without a search
/// row fails the segment summary on every pass. An older store may hold the
/// latter, a span whose end time lies outside the nanosecond range.
pub(crate) fn stored_span(
    key: &[u8],
    raw: &[u8],
    with_previews: bool,
) -> Result<(Span, SpanRow), String> {
    let span: Span = serde_json::from_slice(raw)
        .map_err(|error| format!("the value does not decode as a span: {error}"))?;
    match encode_span_storage_key(&span) {
        Ok(own_key) if own_key == key => {}
        Ok(_) => return Err("the value is a span that belongs under another key".to_string()),
        Err(error) => return Err(format!("the span has no storage key: {error}")),
    }
    let row = SpanRow::from_span(&span, with_previews)
        .map_err(|error| format!("no search row can be built: {error}"))?;
    Ok((span, row))
}

/// Builds a snapshot from stored spans and tombstones read straight from
/// SlateDB, for a handle that has no mirror; it decodes every span to build
/// its row. Every call gets new versions. A span that cannot be read (see
/// [`stored_span`]) is left out and returned with the reason.
pub(crate) fn snapshot_from_scan(
    spans: Vec<KeyedRaw>,
    tombstones: Vec<Tombstone>,
) -> (HotNamespace, Vec<(Vec<u8>, String)>) {
    let version = next_version();
    let mut traces: BTreeMap<String, Vec<(Vec<u8>, MirrorSpan)>> = BTreeMap::new();
    let mut unreadable = Vec::new();
    for (key, raw) in spans {
        match stored_span(&key, &raw, true) {
            Ok((span, row)) => traces
                .entry(span.trace_id)
                .or_default()
                .push((key, (raw, Arc::new(row)))),
            Err(reason) => unreadable.push((key, reason)),
        }
    }
    let mut tombstones = tombstones;
    tombstones.sort_by(|left, right| left.id.cmp(&right.id));
    let snapshot = HotNamespace {
        version: if traces.is_empty() && tombstones.is_empty() {
            0
        } else {
            version
        },
        traces: traces
            .into_iter()
            .map(|(trace_id, mut spans)| {
                spans.sort_by(|left, right| left.0.cmp(&right.0));
                let (raw, rows) = spans.into_iter().map(|(_, span)| span).unzip();
                Arc::new(HotTrace {
                    trace_id,
                    version,
                    raw,
                    rows,
                })
            })
            .collect(),
        tombstones,
    };
    (snapshot, unreadable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use tracelake_core::{SpanStatus, SpanType};

    fn span(trace_id: &str, span_id: &str, second: u32) -> Span {
        Span {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: span_id.to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, second).unwrap(),
            end_time: None,
            status: SpanStatus::Ok,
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

    fn put(span: &Span) -> MirrorChange {
        MirrorChange::PutSpan {
            key: encode_span_storage_key(span).unwrap(),
            owner: TraceOwner::of(span),
            raw: Arc::from(serde_json::to_vec(span).unwrap()),
            row: Arc::new(SpanRow::from_span(span, true).unwrap()),
        }
    }

    fn delete(span: &Span) -> MirrorChange {
        MirrorChange::DeleteSpan {
            key: encode_span_storage_key(span).unwrap(),
            owner: TraceOwner::of(span),
        }
    }

    #[test]
    fn a_snapshot_groups_spans_by_trace_in_key_order() {
        let mut mirror = HotMirror::default();
        mirror.apply(vec![
            put(&span("trace-b", "b2", 2)),
            put(&span("trace-a", "a1", 1)),
            put(&span("trace-b", "b1", 1)),
        ]);

        let snapshot = mirror.snapshot("tenant-1", "default");
        let ids: Vec<(String, Vec<String>)> = snapshot
            .traces
            .iter()
            .map(|trace| {
                let spans = trace.spans().unwrap().into_iter().map(|span| span.span_id);
                (trace.trace_id.clone(), spans.collect())
            })
            .collect();
        let expected = vec![
            ("trace-a".to_string(), vec!["a1".to_string()]),
            (
                "trace-b".to_string(),
                vec!["b1".to_string(), "b2".to_string()],
            ),
        ];
        assert_eq!(ids, expected);
        assert_eq!(snapshot.span_count(), 3);
        assert_eq!(
            snapshot.trace("trace-b").map(|trace| trace.span_count()),
            Some(2)
        );
        assert!(snapshot.trace("trace-c").is_none());
    }

    #[test]
    fn versions_change_with_content_and_unchanged_traces_are_shared() {
        let mut mirror = HotMirror::default();
        mirror.apply(vec![
            put(&span("trace-a", "a1", 1)),
            put(&span("trace-b", "b1", 1)),
        ]);
        let first = mirror.snapshot("tenant-1", "default");
        assert!(Arc::ptr_eq(&first, &mirror.snapshot("tenant-1", "default")));

        mirror.apply(vec![put(&span("trace-b", "b2", 2))]);
        let second = mirror.snapshot("tenant-1", "default");
        assert!(second.version > first.version);
        assert!(Arc::ptr_eq(&first.traces[0], &second.traces[0]));
        assert!(second.traces[1].version > first.traces[1].version);

        // Deleting a key that is not there changes nothing.
        mirror.apply(vec![delete(&span("trace-c", "c1", 1))]);
        assert!(Arc::ptr_eq(
            &second,
            &mirror.snapshot("tenant-1", "default")
        ));
    }

    #[test]
    fn deleting_the_last_span_and_tombstone_empties_the_namespace() {
        let mut mirror = HotMirror::default();
        let only = span("trace-a", "a1", 1);
        let owner = TraceOwner::of(&only);
        mirror.apply(vec![
            put(&only),
            MirrorChange::PutTombstone {
                owner: owner.clone(),
                deleted_at_ns: 7,
            },
        ]);
        let before = mirror.snapshot("tenant-1", "default");
        assert_eq!(
            before.tombstones,
            vec![Tombstone {
                id: "trace-a".to_string(),
                deleted_at_ns: 7
            }]
        );

        mirror.apply(vec![delete(&only)]);
        let spans_gone = mirror.snapshot("tenant-1", "default");
        assert!(spans_gone.traces.is_empty());
        assert!(spans_gone.version > before.version);

        mirror.apply(vec![MirrorChange::DeleteTombstone { owner }]);
        let empty = mirror.snapshot("tenant-1", "default");
        assert!(empty.is_empty());
        assert_eq!(empty.version, 0);
        assert!(mirror.all_spans().is_empty());
    }

    #[test]
    fn lookups_return_the_stored_span_and_keys_in_order() {
        let mut mirror = HotMirror::default();
        let first = span("trace-a", "a1", 1);
        let second = span("trace-a", "a2", 2);
        mirror.apply(vec![put(&second), put(&first)]);

        let owner = TraceOwner::of(&first);
        let key = encode_span_storage_key(&first).unwrap();
        let stored = mirror
            .span(&owner, &key)
            .map(|raw| decode_span(raw).unwrap());
        assert_eq!(stored, Some(first.clone()));
        let trace: Vec<Span> = mirror
            .trace_spans(&owner)
            .into_iter()
            .map(|(_, raw)| decode_span(&raw).unwrap())
            .collect();
        assert_eq!(trace, vec![first.clone(), second.clone()]);
        assert_eq!(mirror.namespace_spans("tenant-1", "default").len(), 2);
        assert!(mirror.namespace_spans("tenant-1", "other").is_empty());
    }

    #[test]
    fn compaction_takes_whole_traces_up_to_a_bound() {
        let mut mirror = HotMirror::default();
        mirror.apply(vec![
            put(&span("trace-a", "a1", 1)),
            put(&span("trace-a", "a2", 2)),
            put(&span("trace-b", "b1", 3)),
            put(&span("trace-c", "c1", 4)),
        ]);
        let ids = |taken: Vec<PendingTrace>| -> Vec<String> {
            taken
                .iter()
                .flat_map(|trace| trace.spans().unwrap())
                .map(|span| span.span_id)
                .collect()
        };
        assert_eq!(
            ids(mirror.take_traces(1, |_, _, _| false)),
            vec!["a1", "a2"]
        );
        assert_eq!(
            ids(mirror.take_traces(3, |_, _, _| false)),
            vec!["a1", "a2", "b1"]
        );
        let skip_a = |_: &str, _: &str, trace_id: &str| trace_id == "trace-a";
        assert_eq!(ids(mirror.take_traces(2, skip_a)), vec!["b1", "c1"]);
        let all = mirror.take_traces(usize::MAX, |_, _, _| false);
        assert_eq!(all.len(), 3);
        assert_eq!(all[2].trace_id, "trace-c");
        assert_eq!(
            (all[2].tenant_id.as_str(), all[2].namespace.as_str()),
            ("tenant-1", "default")
        );
    }

    #[test]
    fn a_stored_span_is_readable_only_as_ingest_would_accept_it() {
        let mut good = span("trace-a", "a1", 1);
        good.input = Some(serde_json::json!("question"));
        let key = encode_span_storage_key(&good).unwrap();
        let raw = serde_json::to_vec(&good).unwrap();

        let (read, row) = stored_span(&key, &raw, true).expect("a written span reads back");
        assert_eq!(read, good);
        let previews = row.previews.expect("previews were asked for");
        assert_eq!(
            previews.input.map(|preview| preview.text),
            Some("question".to_string())
        );
        let (_, bare) = stored_span(&key, &raw, false).expect("also without previews");
        assert_eq!(bare.previews, None);

        let reason = |key: &[u8], raw: &[u8]| stored_span(key, raw, true).unwrap_err();
        assert!(reason(&key, b"not a span").contains("does not decode"));
        assert!(reason(&key, &raw[..raw.len() / 2]).contains("does not decode"));
        assert!(reason(&key, b"").contains("does not decode"));

        // The bytes of another span, and a key that is no span key.
        let other = encode_span_storage_key(&span("trace-a", "a2", 1)).unwrap();
        assert!(reason(&other, &raw).contains("another key"));
        assert!(reason(b"v1/t/tenant-1/ns/default/odd", &raw).contains("another key"));
        assert!(reason(b"v1/t/\xff", &raw).contains("another key"));

        // Ingest rejects an end time outside the nanosecond range; an older
        // store may hold one, under the key ingest would give it.
        let mut far = good.clone();
        far.end_time = Some(chrono::DateTime::<Utc>::MAX_UTC);
        let far_raw = serde_json::to_vec(&far).unwrap();
        assert!(reason(&key, &far_raw).contains("no search row"));
    }

    #[test]
    fn a_scanned_snapshot_gets_a_new_version_each_time() {
        let one = span("trace-a", "a1", 1);
        let key = encode_span_storage_key(&one).unwrap();
        let raw: RawSpan = Arc::from(serde_json::to_vec(&one).unwrap());
        let (first, _) = snapshot_from_scan(vec![(key.clone(), Arc::clone(&raw))], Vec::new());
        let (second, unreadable) = snapshot_from_scan(vec![(key, raw)], Vec::new());
        assert_ne!(first.version, second.version);
        assert_eq!(first.span_count(), 1);
        assert_eq!(first.traces[0].spans().unwrap(), vec![one]);
        assert!(unreadable.is_empty());
        let (empty, _) = snapshot_from_scan(Vec::new(), Vec::new());
        assert_eq!(empty.version, 0);
    }

    #[test]
    fn a_scanned_snapshot_leaves_out_a_span_it_cannot_read() {
        let good = span("trace-a", "a1", 1);
        let good_key = encode_span_storage_key(&good).unwrap();
        let bad_key = encode_span_storage_key(&span("trace-a", "a2", 2)).unwrap();
        let (snapshot, unreadable) = snapshot_from_scan(
            vec![
                (good_key, Arc::from(serde_json::to_vec(&good).unwrap())),
                (bad_key.clone(), Arc::from(&b"not a span"[..])),
            ],
            Vec::new(),
        );
        assert_eq!(snapshot.traces[0].spans().unwrap(), vec![good]);
        assert_eq!(unreadable.len(), 1);
        assert_eq!(unreadable[0].0, bad_key);
    }

    /// Resident memory of this process in bytes, from /proc/self/statm.
    fn resident_bytes() -> usize {
        const PAGE_BYTES: usize = 4096;
        let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
        let pages: usize = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
        pages * PAGE_BYTES
    }

    /// Measures what the mirror costs: the growth in resident memory while
    /// the spans of a generator corpus are added one by one, as a writer does
    /// when it opens a store. Run with
    /// `TRACELAKE_MIRROR_CORPUS=/path/spans.jsonl cargo test -p tracelake-ingest
    /// mirror_memory -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn mirror_memory() {
        use std::io::BufRead;
        let Ok(path) = std::env::var("TRACELAKE_MIRROR_CORPUS") else {
            return;
        };
        let file = std::io::BufReader::new(std::fs::File::open(path).unwrap());
        let mut mirror = HotMirror::default();
        let (mut spans, mut json_bytes) = (0usize, 0usize);
        let before = resident_bytes();
        for line in file.lines() {
            let line = line.unwrap();
            let span: Span = serde_json::from_str(&line).unwrap();
            let raw: RawSpan = Arc::from(serde_json::to_vec(&span).unwrap());
            json_bytes += raw.len();
            mirror.apply(vec![MirrorChange::PutSpan {
                key: encode_span_storage_key(&span).unwrap(),
                owner: TraceOwner::of(&span),
                raw,
                row: Arc::new(SpanRow::from_span(&span, true).unwrap()),
            }]);
            spans += 1;
        }
        let loaded = resident_bytes();
        let namespaces: Vec<(String, String)> = mirror.namespaces.keys().cloned().collect();
        let snapshots: Vec<Arc<HotNamespace>> = namespaces
            .iter()
            .map(|(tenant, namespace)| mirror.snapshot(tenant, namespace))
            .collect();
        let snapshotted = resident_bytes();
        println!(
            "mirror: {spans} spans, {json_bytes} stored JSON bytes ({} per span); \
             resident growth {} bytes ({} per span, {:.1} MB per 100k spans); \
             snapshots of {} namespaces add {} bytes",
            json_bytes / spans.max(1),
            loaded - before,
            (loaded - before) / spans.max(1),
            (loaded - before) as f64 / spans.max(1) as f64 * 100_000.0 / 1e6,
            snapshots.len(),
            snapshotted - loaded,
        );
    }
}

//! Property-based tests for the hot mirror and for compaction without a
//! watermark: after every write, delete, retention run, or bounded
//! compaction pass, the hot mirror equals a SlateDB scan, and the data a
//! reader sees (segments merged oldest first, hot spans last, tombstones
//! applied) equals a model of what was written.

use chrono::DateTime;
use proptest::prelude::*;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tracelake_compact::{Compactor, TracePackWriter, compacted_traces, read_manifest};
use tracelake_core::{SegmentFileKind, Span, SpanStatus, SpanType};
use tracelake_ingest::{HotNamespace, TraceLakeDb};

const BASE_PATH: &str = "tracelake/segments";
const TENANT: &str = "tenant-0";
const BASE_NANOS: i64 = 1_780_000_000_000_000_000;
const NAMESPACES: [&str; 2] = ["ns-0", "ns-1"];
/// Trace ids; "trace-0" sorts below the others, so late spans land under
/// keys already compacted.
const TRACES: [&str; 4] = ["trace-2", "trace-5", "trace-0", "trace-9"];
const SPAN_IDS: [&str; 3] = ["span-a", "span-b", "span-c"];

/// (namespace, trace, span id) → the span a reader must see.
type Model = BTreeMap<(String, String, String), Span>;

#[derive(Debug, Clone)]
enum Op {
    Put(Vec<(usize, usize, usize, u8)>),
    DeleteTrace(usize, usize),
    Retention(usize, i64),
    Compact(usize, usize),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => prop::collection::vec((0usize..2, 0usize..4, 0usize..3, any::<u8>()), 1..5)
            .prop_map(Op::Put),
        1 => (0usize..2, 0usize..4).prop_map(|(ns, trace)| Op::DeleteTrace(ns, trace)),
        1 => (0usize..2, 0i64..400).prop_map(|(ns, cutoff)| Op::Retention(ns, cutoff)),
        2 => (0usize..4, 0usize..3).prop_map(|(spans, segments)| Op::Compact(spans, segments)),
    ]
}

/// A span whose start time depends only on its trace and span id, so one
/// span id has one storage key.
fn build_span(namespace: usize, trace: usize, span: usize, tag: u8) -> Span {
    Span {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACES[namespace].to_string(),
        trace_id: TRACES[trace].to_string(),
        span_id: SPAN_IDS[span].to_string(),
        parent_span_id: None,
        span_type: SpanType::Llm,
        name: format!("v{tag}"),
        start_time: DateTime::from_timestamp_nanos(BASE_NANOS + (trace * 100 + span) as i64),
        end_time: None,
        status: SpanStatus::Ok,
        attributes: serde_json::json!({ "tag": tag }),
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

/// A namespace's hot traces and tombstone ids, without versions.
type Content = (Vec<(String, Vec<Span>)>, Vec<String>);

/// Last seen version and content per namespace.
type Versions = BTreeMap<String, (u64, Content)>;

fn content(hot: &HotNamespace) -> Content {
    let traces = hot
        .traces
        .iter()
        .map(|trace| (trace.trace_id.clone(), trace.spans().expect("spans decode")))
        .collect();
    let tombstones = hot
        .tombstones
        .iter()
        .map(|tombstone| tombstone.id.clone())
        .collect();
    (traces, tombstones)
}

/// What a reader sees in one namespace: segments oldest first, then the hot
/// spans, later layers winning a span id, deleted traces removed.
async fn visible(db: &TraceLakeDb, store: &Arc<dyn ObjectStore>, namespace: &str) -> Model {
    let hot = db.hot_namespace(TENANT, namespace).await.expect("hot read");
    let manifest = read_manifest(store, BASE_PATH, TENANT, namespace)
        .await
        .expect("manifest read");
    let mut deleted: BTreeSet<String> = hot.tombstones.iter().map(|t| t.id.clone()).collect();
    let mut view = Model::new();
    let packs = TracePackWriter::new(Arc::clone(store));
    for entry in manifest
        .iter()
        .flat_map(|manifest| manifest.segments.iter())
    {
        let pack = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .expect("segment has a pack");
        for trace_id in TRACES {
            for span in packs
                .read_trace(&pack.path, trace_id)
                .await
                .expect("pack read")
                .unwrap_or_default()
            {
                view.insert(
                    (
                        namespace.to_string(),
                        span.trace_id.clone(),
                        span.span_id.clone(),
                    ),
                    span,
                );
            }
        }
    }
    deleted.extend(
        manifest
            .iter()
            .flat_map(|manifest| manifest.deleted.iter().map(|t| t.id.clone())),
    );
    for span in hot
        .traces
        .iter()
        .flat_map(|trace| trace.spans().expect("spans decode"))
    {
        view.insert(
            (
                namespace.to_string(),
                span.trace_id.clone(),
                span.span_id.clone(),
            ),
            span.clone(),
        );
    }
    view.retain(|(_, trace_id, _), _| !deleted.contains(trace_id));
    view
}

/// Applies one operation to the store and to the model. A deleted trace id
/// is never written again, which keeps the model free of tombstone rules.
async fn apply(
    op: &Op,
    db: &TraceLakeDb,
    store: &Arc<dyn ObjectStore>,
    model: &mut Model,
    deleted: &mut BTreeSet<(String, String)>,
) {
    match op {
        Op::Put(specs) => {
            let spans: Vec<Span> = specs
                .iter()
                .map(|&(namespace, trace, span, tag)| build_span(namespace, trace, span, tag))
                .filter(|span| !deleted.contains(&(span.namespace.clone(), span.trace_id.clone())))
                .collect();
            if spans.is_empty() {
                return;
            }
            db.put_spans(&spans).await.expect("put");
            for span in spans {
                model.insert(
                    (
                        span.namespace.clone(),
                        span.trace_id.clone(),
                        span.span_id.clone(),
                    ),
                    span,
                );
            }
        }
        Op::DeleteTrace(namespace, trace) => {
            let (namespace, trace_id) = (NAMESPACES[*namespace], TRACES[*trace]);
            db.delete_trace(TENANT, namespace, trace_id)
                .await
                .expect("delete");
            forget(model, deleted, namespace, trace_id);
        }
        Op::Retention(namespace, cutoff) => {
            let namespace = NAMESPACES[*namespace];
            let cutoff = DateTime::from_timestamp_nanos(BASE_NANOS + cutoff);
            // A trace expires when all its spans, hot or compacted, start
            // before the cutoff. One span id has one start time here, so
            // the model's spans stand for every stored copy.
            let mut latest: BTreeMap<&str, DateTime<chrono::Utc>> = BTreeMap::new();
            for ((span_namespace, trace_id, _), span) in model.iter() {
                if span_namespace == namespace {
                    let known = latest.entry(trace_id).or_insert(span.start_time);
                    *known = (*known).max(span.start_time);
                }
            }
            let expired: Vec<String> = latest
                .into_iter()
                .filter(|(_, start)| *start < cutoff)
                .map(|(trace_id, _)| trace_id.to_string())
                .collect();
            let compacted = compacted_traces(store, BASE_PATH, db, TENANT, namespace)
                .await
                .expect("segments read");
            let count = db
                .delete_traces_before(TENANT, namespace, cutoff, &compacted)
                .await
                .expect("retention");
            assert_eq!(count, expired.len());
            for trace_id in expired {
                forget(model, deleted, namespace, &trace_id);
            }
        }
        Op::Compact(max_spans, max_segments) => {
            Compactor::new(Arc::clone(store), BASE_PATH)
                .with_max_spans_per_segment(*max_spans)
                .with_max_segments_per_pass(*max_segments)
                .compact(db)
                .await
                .expect("compact");
        }
    }
}

fn forget(
    model: &mut Model,
    deleted: &mut BTreeSet<(String, String)>,
    namespace: &str,
    trace_id: &str,
) {
    model.retain(|(ns, trace, _), _| !(ns == namespace && trace == trace_id));
    deleted.insert((namespace.to_string(), trace_id.to_string()));
}

async fn check(
    db: &TraceLakeDb,
    store: &Arc<dyn ObjectStore>,
    model: &Model,
    versions: &mut Versions,
) {
    let mut seen = Model::new();
    for namespace in NAMESPACES {
        let mirrored = db.hot_namespace(TENANT, namespace).await.expect("mirror");
        let scanned = db
            .scan_hot_namespace(TENANT, namespace)
            .await
            .expect("scan");
        assert_eq!(content(&mirrored), content(&scanned), "mirror equals scan");
        if let Some((version, before)) = versions.get(namespace)
            && *before != content(&mirrored)
        {
            assert_ne!(
                *version, mirrored.version,
                "changed content has a new version"
            );
        }
        versions.insert(
            namespace.to_string(),
            (mirrored.version, content(&mirrored)),
        );
        seen.extend(visible(db, store, namespace).await);
    }
    assert_eq!(
        &seen, model,
        "reads show every written span once, latest content"
    );
}

async fn run(ops: Vec<Op>) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = TraceLakeDb::open_in_memory("/prop-hot-mirror")
        .await
        .expect("db opens");
    let mut model = Model::new();
    let mut deleted = BTreeSet::new();
    let mut versions = BTreeMap::new();
    for op in &ops {
        apply(op, &db, &store, &mut model, &mut deleted).await;
        check(&db, &store, &model, &mut versions).await;
    }
    // An unbounded pass leaves nothing hot and loses nothing.
    apply(&Op::Compact(0, 0), &db, &store, &mut model, &mut deleted).await;
    check(&db, &store, &model, &mut versions).await;
    for namespace in NAMESPACES {
        let hot = db.hot_namespace(TENANT, namespace).await.expect("mirror");
        assert!(hot.traces.is_empty(), "every hot span is compacted");
        let manifest = read_manifest(&store, BASE_PATH, TENANT, namespace)
            .await
            .expect("manifest");
        assert!(manifest.is_none_or(|manifest| manifest.hot_deletes_pending.is_empty()));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// H-MIRROR: the mirror equals a SlateDB scan after every kind of write,
    /// and compaction keeps every written span readable exactly once with its
    /// latest content, whatever its key sorts below.
    #[test]
    fn mirror_and_reads_match_the_model(ops in prop::collection::vec(op(), 1..24)) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("runtime builds");
        runtime.block_on(run(ops));
    }
}

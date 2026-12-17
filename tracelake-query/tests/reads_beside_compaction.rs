//! Reads that compaction overtakes.
//!
//! Each test brings a store into a known state, starts one read, and lets a
//! compaction pass (in one case a delete and a pass) run at a chosen point
//! inside that read. The read must still answer with a state the store was
//! in: no acknowledged span missing, no deleted trace shown, no span twice,
//! no error.
//!
//! The chosen point is a read of the segment store. The test store below
//! runs an action just before, or just after, it serves the first read of a
//! path with a given ending, which is how a pass gets in between two steps
//! of a read.

use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use futures::stream::BoxStream;
use serde_json::{Value, json};
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult,
};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tracelake_compact::{
    Compactor, RecordCompactor, publish_manifest, put_schema, read_manifest, read_record_manifest,
};
use tracelake_core::{FieldType, Record, Span, SpanStatus, SpanType, TableSchema};
use tracelake_ingest::TraceLakeDb;
use tracelake_query::trace_search::SearchRequest;
use tracelake_query::{
    AggregateMetric, AggregateRequest, PathFilter, RecordQuery, TraceLakeReader, TraceSearch,
};

const BASE: &str = "tracelake/segments";
const TENANT: &str = "tenant-1";
const NAMESPACE: &str = "default";
const TABLE: &str = "notes";

/// What the trap runs.
type Action = Pin<Box<dyn Future<Output = ()> + Send>>;

/// When the trap's action runs.
#[derive(Clone, Copy, PartialEq)]
enum Moment {
    /// Before the store serves the read.
    Before,
    /// After the store has taken what the read returns. A pass that runs
    /// then finds the reader holding the old content.
    After,
}

/// A segment store that runs an action once, just before or just after it
/// serves the first read of a path with a given ending. It can be armed
/// with several actions, for one read each.
struct Trapped {
    inner: Arc<dyn ObjectStore>,
    trap: tokio::sync::Mutex<VecDeque<(&'static str, Moment, Action)>>,
    sprung: AtomicBool,
}

impl Trapped {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            trap: tokio::sync::Mutex::new(VecDeque::new()),
            sprung: AtomicBool::new(false),
        }
    }

    /// Arms the trap: `action` runs before the next read of a path that
    /// ends with `ending`.
    async fn before_read_of(
        &self,
        ending: &'static str,
        action: impl Future<Output = ()> + Send + 'static,
    ) {
        *self.trap.lock().await =
            VecDeque::from([(ending, Moment::Before, Box::pin(action) as Action)]);
        self.sprung.store(false, Ordering::SeqCst);
    }

    /// Arms the trap: `action` runs right after the next read of a path
    /// that ends with `ending`, before the reader gets what was read.
    async fn after_read_of(
        &self,
        ending: &'static str,
        action: impl Future<Output = ()> + Send + 'static,
    ) {
        self.after_reads_of(ending, vec![Box::pin(action) as Action])
            .await;
    }

    /// Arms the trap several times over: the first action runs right after
    /// the next read of a path that ends with `ending`, the second right
    /// after the read of such a path that follows, and so on.
    async fn after_reads_of(&self, ending: &'static str, actions: Vec<Action>) {
        *self.trap.lock().await = actions
            .into_iter()
            .map(|action| (ending, Moment::After, action))
            .collect();
        self.sprung.store(false, Ordering::SeqCst);
    }

    /// Whether every action has run.
    fn sprung(&self) -> bool {
        self.sprung.load(Ordering::SeqCst)
    }
}

impl std::fmt::Debug for Trapped {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Trapped({:?})", self.inner)
    }
}

impl std::fmt::Display for Trapped {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Trapped({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Trapped {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        let action = {
            let mut trap = self.trap.lock().await;
            match trap.front() {
                Some((ending, _, _)) if location.as_ref().ends_with(ending) => trap
                    .pop_front()
                    .map(|(_, moment, action)| (moment, action, trap.is_empty())),
                _ => None,
            }
        };
        match action {
            Some((Moment::Before, action, last)) => {
                action.await;
                self.sprung.fetch_or(last, Ordering::SeqCst);
                self.inner.get_opts(location, options).await
            }
            Some((Moment::After, action, last)) => {
                // The in-memory store hands out the object's bytes with the
                // result, so what the reader gets is what was there before
                // the action ran.
                let read = self.inner.get_opts(location, options).await;
                action.await;
                self.sprung.fetch_or(last, Ordering::SeqCst);
                read
            }
            None => self.inner.get_opts(location, options).await,
        }
    }

    async fn delete(&self, location: &Path) -> StoreResult<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> StoreResult<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> StoreResult<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// A hot store, a segment store, and a reader whose reads of the segment
/// store go through the trap. Compaction uses the segment store directly.
struct World {
    inner: Arc<dyn ObjectStore>,
    trapped: Arc<Trapped>,
    db: TraceLakeDb,
    reader: TraceLakeReader,
}

async fn world(name: &str) -> World {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let trapped = Arc::new(Trapped::new(Arc::clone(&inner)));
    let db = TraceLakeDb::open_in_memory(name)
        .await
        .expect("db should open");
    let reader = TraceLakeReader::new(
        db.clone(),
        Arc::clone(&trapped) as Arc<dyn ObjectStore>,
        BASE,
    );
    World {
        inner,
        trapped,
        db,
        reader,
    }
}

impl World {
    async fn compact(&self) {
        compact(Arc::clone(&self.inner), self.db.clone()).await;
    }

    async fn compact_records(&self) {
        compact_records(Arc::clone(&self.inner), self.db.clone()).await;
    }
}

async fn compact(store: Arc<dyn ObjectStore>, db: TraceLakeDb) {
    Compactor::new(store, BASE)
        .compact(&db)
        .await
        .expect("compaction should succeed");
}

async fn compact_records(store: Arc<dyn ObjectStore>, db: TraceLakeDb) {
    RecordCompactor::new(store, BASE)
        .compact(&db)
        .await
        .expect("record compaction should succeed");
}

/// A span whose status word is also its output text, so that every read
/// path can tell which version of a span it shows.
fn span(trace_id: &str, span_id: &str, second: u32, status: SpanStatus) -> Span {
    let word = status_word(&status);
    Span {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        trace_id: trace_id.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        span_type: SpanType::Llm,
        name: span_id.to_string(),
        start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, second).unwrap(),
        end_time: None,
        status,
        attributes: json!({ "kind": "x" }),
        input: None,
        output: Some(json!({ "text": word })),
        tokens: None,
        cost_usd: None,
        model: None,
        provider: None,
        error: None,
        tags: Vec::new(),
        scores: Vec::new(),
    }
}

fn status_word(status: &SpanStatus) -> &'static str {
    match status {
        SpanStatus::Ok => "ok",
        SpanStatus::Error => "error",
        SpanStatus::Timeout => "timeout",
    }
}

/// What a namespace must show: each trace's spans as (span id, status
/// word), in fetch order. A trace that is not listed must not be shown.
type Shown = BTreeMap<&'static str, Vec<(&'static str, &'static str)>>;

/// Every (trace, span) the tests write, for reads that ask span by span.
/// The first one asked is the one a trap overtakes; it is the span that is
/// hot where a test has hot and compacted spans of one trace.
const EVERY_SPAN: [(&str, &str); 5] = [
    ("t1", "c"),
    ("t1", "a"),
    ("t1", "b"),
    ("t2", "d"),
    ("t2", "e"),
];

/// The read paths of spans.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Read {
    Fetch,
    FetchMany,
    Payload,
    Search,
    OldSearch,
    Aggregate,
    AggregateFiltered,
    Values,
}

const READS: [Read; 8] = [
    Read::Fetch,
    Read::FetchMany,
    Read::Payload,
    Read::Search,
    Read::OldSearch,
    Read::Aggregate,
    Read::AggregateFiltered,
    Read::Values,
];

/// Endings of the segment store paths a read of spans can ask for.
const SPAN_PATHS: [&str; 8] = [
    "manifest.json",
    ".bloom",
    ".tracepack",
    ".summary",
    ".columns",
    ".paths",
    ".pathdir",
    ".stats",
];

fn pairs(spans: &[Span]) -> Vec<(String, String)> {
    spans
        .iter()
        .map(|span| (span.span_id.clone(), status_word(&span.status).to_string()))
        .collect()
}

fn owned(spans: &[(&str, &str)]) -> Vec<(String, String)> {
    spans
        .iter()
        .map(|(span_id, status)| (span_id.to_string(), status.to_string()))
        .collect()
}

/// Runs one read path and checks that it shows exactly `shown`.
async fn check(world: &World, read: Read, shown: &Shown, context: &str) {
    let reader = &world.reader;
    let trace_ids = ["t1", "t2"];
    match read {
        Read::Fetch => {
            for trace_id in trace_ids {
                let trace = reader
                    .get_trace(TENANT, NAMESPACE, trace_id)
                    .await
                    .unwrap_or_else(|error| panic!("{context}: fetch failed: {error}"));
                assert_eq!(
                    trace.map(|trace| pairs(&trace.spans)),
                    shown.get(trace_id).map(|spans| owned(spans)),
                    "{context}: fetch of {trace_id}"
                );
            }
        }
        Read::FetchMany => {
            let ids: Vec<String> = trace_ids.iter().map(|id| id.to_string()).collect();
            let traces = reader
                .get_traces(TENANT, NAMESPACE, &ids)
                .await
                .unwrap_or_else(|error| panic!("{context}: fetch failed: {error}"));
            let got: BTreeMap<String, Vec<(String, String)>> = traces
                .iter()
                .map(|(trace_id, spans)| (trace_id.clone(), pairs(spans)))
                .collect();
            let want: BTreeMap<String, Vec<(String, String)>> = shown
                .iter()
                .map(|(trace_id, spans)| (trace_id.to_string(), owned(spans)))
                .collect();
            assert_eq!(got, want, "{context}: fetch of several traces");
        }
        Read::Payload => {
            for (trace_id, span_id) in EVERY_SPAN {
                let payload = reader
                    .get_span_payload(TENANT, NAMESPACE, trace_id, span_id)
                    .await
                    .unwrap_or_else(|error| panic!("{context}: payload failed: {error}"));
                let got = payload.map(|payload| {
                    let output: Value =
                        serde_json::from_str(payload.output.expect("output").get()).unwrap();
                    output["text"].as_str().unwrap().to_string()
                });
                let want = shown.get(trace_id).and_then(|spans| {
                    spans
                        .iter()
                        .find(|(id, _)| *id == span_id)
                        .map(|(_, status)| status.to_string())
                });
                assert_eq!(got, want, "{context}: payload of {trace_id}/{span_id}");
            }
        }
        Read::Search => {
            let request: SearchRequest =
                serde_json::from_value(json!({ "tenant_id": TENANT, "namespace": NAMESPACE }))
                    .unwrap();
            let page = reader
                .search_page(request)
                .await
                .unwrap_or_else(|error| panic!("{context}: search failed: {error}"));
            let mut got: Vec<(String, usize)> = page
                .traces
                .iter()
                .map(|trace| (trace.trace_id.clone(), trace.span_count as usize))
                .collect();
            got.sort();
            assert_eq!(got, counts(shown), "{context}: search");
            assert_eq!(page.total, shown.len(), "{context}: search total");
        }
        Read::OldSearch => {
            let summaries = reader
                .search_traces(TENANT, NAMESPACE, &TraceSearch::default())
                .await
                .unwrap_or_else(|error| panic!("{context}: search failed: {error}"));
            let mut got: Vec<(String, usize)> = summaries
                .iter()
                .map(|summary| (summary.trace_id.clone(), summary.span_count as usize))
                .collect();
            got.sort();
            assert_eq!(got, counts(shown), "{context}: older search");
        }
        Read::Aggregate | Read::AggregateFiltered => {
            let filter: Option<PathFilter> = (read == Read::AggregateFiltered).then(|| {
                serde_json::from_value(json!({ "predicate": {
                    "scope": "any", "path": "attributes.kind", "op": "eq", "value": "x"
                } }))
                .unwrap()
            });
            let request = AggregateRequest {
                group_by: vec!["trace_id".to_string(), "status".to_string()],
                metrics: vec![AggregateMetric::Count],
                filter,
                limit: 100,
            };
            let result = reader
                .aggregate_spans(TENANT, NAMESPACE, &request)
                .await
                .unwrap_or_else(|error| panic!("{context}: aggregate failed: {error}"));
            let mut got: Vec<(String, String, i64)> = result
                .rows
                .iter()
                .map(|row| {
                    (
                        row["trace_id"].as_str().unwrap().to_string(),
                        row["status"].as_str().unwrap().to_string(),
                        row["count"].as_i64().unwrap(),
                    )
                })
                .collect();
            got.sort();
            let mut want: BTreeMap<(String, String), i64> = BTreeMap::new();
            for (trace_id, spans) in shown {
                for (_, status) in spans {
                    *want
                        .entry((trace_id.to_string(), status.to_string()))
                        .or_default() += 1;
                }
            }
            let want: Vec<(String, String, i64)> = want
                .into_iter()
                .map(|((trace_id, status), count)| (trace_id, status, count))
                .collect();
            assert_eq!(got, want, "{context}: aggregate");
        }
        Read::Values => {
            let values = reader
                .namespace_values(TENANT, NAMESPACE)
                .await
                .unwrap_or_else(|error| panic!("{context}: values failed: {error}"));
            assert_eq!(values.has_spans, !shown.is_empty(), "{context}: values");
            assert_eq!(values.span_types, ["llm"], "{context}: values");
        }
    }
}

fn counts(shown: &Shown) -> Vec<(String, usize)> {
    shown
        .iter()
        .map(|(trace_id, spans)| (trace_id.to_string(), spans.len()))
        .collect()
}

/// Trace t1 with spans a and b in one segment.
async fn one_compacted_trace(world: &World) {
    world
        .db
        .put_spans(&[
            span("t1", "a", 1, SpanStatus::Ok),
            span("t1", "b", 2, SpanStatus::Ok),
        ])
        .await
        .expect("spans should write");
    world.compact().await;
}

/// Traces t1 (a, b) and t2 (d, e) in one segment.
async fn two_compacted_traces(world: &World) {
    world
        .db
        .put_spans(&[
            span("t1", "a", 1, SpanStatus::Ok),
            span("t1", "b", 2, SpanStatus::Ok),
            span("t2", "d", 4, SpanStatus::Ok),
            span("t2", "e", 5, SpanStatus::Ok),
        ])
        .await
        .expect("spans should write");
    world.compact().await;
}

/// Runs every read path with the pass let in at every point of the read,
/// each in a world of its own built by `prepare`. `overtake` is what gets
/// in; `shown` is what the read must show whether or not it got in.
async fn overtaken_at_every_point<Prepare, Overtake>(
    name: &str,
    prepare: impl Fn(World) -> Prepare,
    overtake: impl Fn(Arc<dyn ObjectStore>, TraceLakeDb) -> Overtake,
    shown: &Shown,
) where
    Prepare: Future<Output = World>,
    Overtake: Future<Output = ()> + Send + 'static,
{
    for read in READS {
        let mut sprung = Vec::new();
        for ending in SPAN_PATHS {
            let world = prepare(world(&format!("/{name}-{read:?}-{ending}")).await).await;
            world
                .trapped
                .before_read_of(ending, overtake(Arc::clone(&world.inner), world.db.clone()))
                .await;
            let context = format!("{read:?} overtaken at its read of *{ending}");
            check(&world, read, shown, &context).await;
            if world.trapped.sprung() {
                sprung.push(ending);
                // The same answer once the pass is over.
                check(&world, read, shown, &format!("{context}, afterwards")).await;
            }
        }
        assert!(
            sprung.contains(&"manifest.json"),
            "{read:?} should read the manifest; sprung at {sprung:?}"
        );
        if read != Read::Values {
            assert!(
                sprung.len() > 1,
                "{read:?} should read a segment file; sprung at {sprung:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_pass_that_publishes_and_deletes_hot_copies_hides_no_span() {
    // One trace is compacted. Then one of its spans is sent again with
    // another status, a new span and a new trace arrive, and the pass that
    // moves all of that into a second segment runs inside the read.
    let shown: Shown = BTreeMap::from([
        ("t1", vec![("a", "error"), ("b", "ok"), ("c", "ok")]),
        ("t2", vec![("d", "ok"), ("e", "ok")]),
    ]);
    overtaken_at_every_point(
        "publish",
        |world: World| async move {
            one_compacted_trace(&world).await;
            world
                .db
                .put_spans(&[
                    span("t1", "a", 1, SpanStatus::Error),
                    span("t1", "c", 3, SpanStatus::Ok),
                    span("t2", "d", 4, SpanStatus::Ok),
                    span("t2", "e", 5, SpanStatus::Ok),
                ])
                .await
                .expect("spans should write");
            world
        },
        compact,
        &shown,
    )
    .await;
}

#[tokio::test]
async fn a_rewrite_that_deletes_the_files_a_read_follows_makes_it_start_over() {
    // Two traces are compacted and one is deleted. The pass that rewrites
    // the segment without it, and deletes the old files, runs inside the
    // read.
    let shown: Shown = BTreeMap::from([("t2", vec![("d", "ok"), ("e", "ok")])]);
    overtaken_at_every_point(
        "rewrite",
        |world: World| async move {
            two_compacted_traces(&world).await;
            world
                .db
                .delete_trace(TENANT, NAMESPACE, "t1")
                .await
                .expect("delete should succeed");
            world
        },
        compact,
        &shown,
    )
    .await;
}

#[tokio::test]
async fn a_delete_and_a_whole_pass_inside_a_read_show_no_half_trace() {
    // Trace t1 has two compacted spans and one hot span. Between the read
    // of the hot store and the read of the manifest, t1 is deleted and a
    // whole pass runs: tombstone into the manifest, segment rewritten
    // without t1, tombstone dropped. Hot spans from before the delete and
    // segments from after it would show t1 with its hot span alone.
    let shown: Shown = BTreeMap::from([("t2", vec![("d", "ok"), ("e", "ok")])]);
    for read in READS {
        let world = world(&format!("/delete-and-pass-{read:?}")).await;
        two_compacted_traces(&world).await;
        world
            .db
            .put_span(&span("t1", "c", 3, SpanStatus::Ok))
            .await
            .expect("span should write");
        let (store, db) = (Arc::clone(&world.inner), world.db.clone());
        world
            .trapped
            .before_read_of("manifest.json", async move {
                db.delete_trace(TENANT, NAMESPACE, "t1")
                    .await
                    .expect("delete should succeed");
                compact(store, db).await;
            })
            .await;

        check(&world, read, &shown, &format!("{read:?}")).await;
        assert!(world.trapped.sprung(), "{read:?}");
    }
}

/// Runs every read path with `overtake` let in right after the read's look
/// at the manifest, each in a world of its own built by `prepare`.
///
/// This is the point that tells the two halves of a read's first step
/// apart. A read that looked at the manifest first and at the hot store
/// second would now hold a manifest from before the pass and hot spans from
/// after it, and a span the pass moved would be in neither.
async fn overtaken_after_the_manifest_read<Prepare, Overtake>(
    name: &str,
    prepare: impl Fn(World) -> Prepare,
    overtake: impl Fn(Arc<dyn ObjectStore>, TraceLakeDb) -> Overtake,
    shown: &Shown,
) where
    Prepare: Future<Output = World>,
    Overtake: Future<Output = ()> + Send + 'static,
{
    for read in READS {
        let world = prepare(world(&format!("/{name}-after-manifest-{read:?}")).await).await;
        world
            .trapped
            .after_read_of(
                "manifest.json",
                overtake(Arc::clone(&world.inner), world.db.clone()),
            )
            .await;
        let context = format!("{read:?} overtaken after its read of the manifest");
        check(&world, read, shown, &context).await;
        assert!(world.trapped.sprung(), "{context}");
        check(&world, read, shown, &format!("{context}, afterwards")).await;
    }
}

#[tokio::test]
async fn the_first_pass_of_a_namespace_right_after_the_manifest_read_hides_no_span() {
    // Nothing is compacted yet: the read finds no manifest, and the pass
    // that moves every hot span into the first segment runs right then.
    let shown: Shown = BTreeMap::from([
        ("t1", vec![("a", "ok"), ("b", "ok"), ("c", "ok")]),
        ("t2", vec![("d", "ok"), ("e", "ok")]),
    ]);
    overtaken_after_the_manifest_read(
        "first-pass",
        |world: World| async move {
            world
                .db
                .put_spans(&[
                    span("t1", "a", 1, SpanStatus::Ok),
                    span("t1", "b", 2, SpanStatus::Ok),
                    span("t1", "c", 3, SpanStatus::Ok),
                    span("t2", "d", 4, SpanStatus::Ok),
                    span("t2", "e", 5, SpanStatus::Ok),
                ])
                .await
                .expect("spans should write");
            world
        },
        compact,
        &shown,
    )
    .await;
}

#[tokio::test]
async fn a_pass_right_after_the_manifest_read_hides_no_span_and_shows_no_deleted_trace() {
    // As the first test of this file: one trace is compacted, more spans
    // are hot, and the pass that moves them runs right after the manifest
    // was read.
    let shown: Shown = BTreeMap::from([
        ("t1", vec![("a", "error"), ("b", "ok"), ("c", "ok")]),
        ("t2", vec![("d", "ok"), ("e", "ok")]),
    ]);
    overtaken_after_the_manifest_read(
        "publish",
        |world: World| async move {
            one_compacted_trace(&world).await;
            world
                .db
                .put_spans(&[
                    span("t1", "a", 1, SpanStatus::Error),
                    span("t1", "c", 3, SpanStatus::Ok),
                    span("t2", "d", 4, SpanStatus::Ok),
                    span("t2", "e", 5, SpanStatus::Ok),
                ])
                .await
                .expect("spans should write");
            world
        },
        compact,
        &shown,
    )
    .await;

    // Two traces are compacted and one is deleted; the pass that moves the
    // tombstone into the manifest, rewrites the segment and deletes the old
    // files runs right after the manifest was read.
    let shown: Shown = BTreeMap::from([("t2", vec![("d", "ok"), ("e", "ok")])]);
    overtaken_after_the_manifest_read(
        "rewrite",
        |world: World| async move {
            two_compacted_traces(&world).await;
            world
                .db
                .delete_trace(TENANT, NAMESPACE, "t1")
                .await
                .expect("delete should succeed");
            world
        },
        compact,
        &shown,
    )
    .await;
}

/// How often a read looks at the hot store and the manifest before it goes
/// on with what it has: `MAX_READ_ATTEMPTS` of the reader.
const READ_ATTEMPTS: usize = 5;

/// What a reader can tell of a pass at work when the pass has nothing of
/// this namespace to move: keys leave the hot store.
async fn take_a_key_out_of_the_hot_store(db: TraceLakeDb) {
    let key = tracelake_core::encode_trace_tombstone_key(TENANT, NAMESPACE, "nobody")
        .expect("key should encode");
    db.delete_keys(&[key]).await.expect("key should delete");
}

/// The actions for a read that compaction overtakes at every attempt: keys
/// leave the hot store right after each look at the manifest but the last,
/// and `pass` runs right after the last.
fn overtaking_every_attempt(db: &TraceLakeDb, pass: Action) -> Vec<Action> {
    let mut actions: Vec<Action> = Vec::new();
    for _ in 1..READ_ATTEMPTS {
        actions.push(Box::pin(take_a_key_out_of_the_hot_store(db.clone())));
    }
    actions.push(pass);
    actions
}

#[tokio::test]
async fn a_read_overtaken_at_every_attempt_still_hides_no_span() {
    // Nothing is compacted. Compaction takes keys out of the hot store
    // after every look of the read at the manifest, so the read never gets
    // two looks that nothing came between, and goes on with its last pair.
    // Right after that last look a pass moves every hot span into the first
    // segment. Now only the order of the two looks keeps the answer whole:
    // the hot store was read first, so the read holds the spans.
    let shown: Shown = BTreeMap::from([
        ("t1", vec![("a", "ok"), ("b", "ok"), ("c", "ok")]),
        ("t2", vec![("d", "ok"), ("e", "ok")]),
    ]);
    for read in READS {
        let world = world(&format!("/every-attempt-{read:?}")).await;
        world
            .db
            .put_spans(&[
                span("t1", "a", 1, SpanStatus::Ok),
                span("t1", "b", 2, SpanStatus::Ok),
                span("t1", "c", 3, SpanStatus::Ok),
                span("t2", "d", 4, SpanStatus::Ok),
                span("t2", "e", 5, SpanStatus::Ok),
            ])
            .await
            .expect("spans should write");
        let pass = Box::pin(compact(Arc::clone(&world.inner), world.db.clone()));
        world
            .trapped
            .after_reads_of("manifest.json", overtaking_every_attempt(&world.db, pass))
            .await;
        let context = format!("{read:?} overtaken at every attempt");
        check(&world, read, &shown, &context).await;
        assert!(world.trapped.sprung(), "{context}");
        check(&world, read, &shown, &format!("{context}, afterwards")).await;
    }
}

#[tokio::test]
async fn a_tombstone_moved_into_the_manifest_still_hides_a_trace_of_several_segments() {
    // Trace t1 lives in two segments and the hot store is empty. A search
    // runs, then t1 is deleted, then a pass gets as far as publishing the
    // tombstone in the manifest and deleting the hot tombstone: the hot
    // store is empty again and the segments are the same as at the first
    // search. Nothing a search keeps from the first run may show t1 now.
    let world = world("/tombstone-in-manifest").await;
    world
        .db
        .put_span(&span("t1", "a", 1, SpanStatus::Ok))
        .await
        .unwrap();
    world.compact().await;
    world
        .db
        .put_spans(&[
            span("t1", "b", 2, SpanStatus::Ok),
            span("t2", "d", 4, SpanStatus::Ok),
            span("t2", "e", 5, SpanStatus::Ok),
        ])
        .await
        .unwrap();
    world.compact().await;
    let before: Shown = BTreeMap::from([
        ("t1", vec![("a", "ok"), ("b", "ok")]),
        ("t2", vec![("d", "ok"), ("e", "ok")]),
    ]);
    for read in READS {
        check(
            &world,
            read,
            &before,
            &format!("{read:?} before the delete"),
        )
        .await;
    }

    world
        .db
        .delete_trace(TENANT, NAMESPACE, "t1")
        .await
        .expect("delete should succeed");
    // The first half of the pass, as the compactor does it.
    let tombstones = world.db.scan_all_tombstones().await.unwrap();
    let mut manifest = read_manifest(&world.inner, BASE, TENANT, NAMESPACE)
        .await
        .unwrap()
        .unwrap();
    let values: Vec<_> = tombstones.iter().map(|(_, t)| t.clone()).collect();
    manifest.apply_tombstones(&values);
    publish_manifest(&world.inner, BASE, &manifest)
        .await
        .unwrap();
    let keys: Vec<Vec<u8>> = tombstones.into_iter().map(|(key, _)| key).collect();
    world.db.delete_keys(&keys).await.unwrap();

    let after: Shown = BTreeMap::from([("t2", vec![("d", "ok"), ("e", "ok")])]);
    for read in READS {
        check(&world, read, &after, &format!("{read:?} during the pass")).await;
    }
    world.compact().await;
    for read in READS {
        check(&world, read, &after, &format!("{read:?} after the pass")).await;
    }
}

#[tokio::test]
async fn aggregation_counts_the_version_of_a_span_that_fetch_shows() {
    // Twenty spans are compacted, sent again with another status and
    // compacted again, so each sits in two segments. One more is sent twice
    // with different start times before one pass, so both copies sit in one
    // segment.
    let world = world("/aggregate-versions").await;
    let ids: Vec<String> = (0..20).map(|index| format!("s{index:02}")).collect();
    let first: Vec<Span> = ids
        .iter()
        .map(|id| span("t1", id, 1, SpanStatus::Ok))
        .collect();
    world.db.put_spans(&first).await.unwrap();
    world.compact().await;
    let second: Vec<Span> = ids
        .iter()
        .map(|id| span("t1", id, 1, SpanStatus::Error))
        .collect();
    world.db.put_spans(&second).await.unwrap();
    world
        .db
        .put_spans(&[
            span("t1", "twice", 2, SpanStatus::Ok),
            span("t1", "twice", 3, SpanStatus::Timeout),
        ])
        .await
        .unwrap();
    world.compact().await;

    let fetched = world
        .reader
        .get_trace(TENANT, NAMESPACE, "t1")
        .await
        .unwrap()
        .expect("trace");
    let mut by_status: BTreeMap<String, i64> = BTreeMap::new();
    for span in &fetched.spans {
        *by_status
            .entry(status_word(&span.status).to_string())
            .or_default() += 1;
    }
    assert_eq!(
        by_status,
        BTreeMap::from([("error".to_string(), 20), ("timeout".to_string(), 1)])
    );

    let request = AggregateRequest {
        group_by: vec!["status".to_string()],
        metrics: vec![AggregateMetric::Count],
        filter: None,
        limit: 100,
    };
    let result = world
        .reader
        .aggregate_spans(TENANT, NAMESPACE, &request)
        .await
        .expect("aggregate");
    let aggregated: BTreeMap<String, i64> = result
        .rows
        .iter()
        .map(|row| {
            (
                row["status"].as_str().unwrap().to_string(),
                row["count"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(aggregated, by_status);
}

fn notes_schema() -> TableSchema {
    TableSchema::builder(TABLE)
        .field("id", FieldType::String)
        .field("body", FieldType::String)
        .primary_key("id")
        .build()
        .expect("schema builds")
}

fn note(id: &str, body: &str) -> Record {
    Record::new().set("id", json!(id)).set("body", json!(body))
}

/// Checks every read path of records: each id of `shown` with its body, and
/// no other of the ids the tests write.
async fn check_records(world: &World, shown: &BTreeMap<&str, &str>, context: &str) {
    for path in RECORD_READS {
        check_record_path(world, path, shown, context).await;
    }
}

/// The read paths of records.
const RECORD_READS: [&str; 3] = ["get", "query", "aggregate"];

/// Endings of the segment store paths a read of records can ask for.
const RECORD_PATHS: [&str; 4] = ["manifest.json", ".bloom", ".recordpack", ".columns"];

#[tokio::test]
async fn record_reads_overtaken_by_a_pass_hide_no_record_and_show_no_deleted_one() {
    let schema = notes_schema();
    for ending in RECORD_PATHS {
        // A pass that publishes a segment and deletes the hot records.
        let publish = world(&format!("/records-publish-{ending}")).await;
        put_schema(&publish.inner, BASE, TENANT, NAMESPACE, &schema)
            .await
            .expect("schema registers");
        publish
            .db
            .put_records(TENANT, NAMESPACE, &schema, &[note("r1", "one")])
            .await
            .unwrap();
        publish.compact_records().await;
        publish
            .db
            .put_records(
                TENANT,
                NAMESPACE,
                &schema,
                &[note("r2", "two"), note("r3", "three")],
            )
            .await
            .unwrap();
        publish
            .trapped
            .before_read_of(
                ending,
                compact_records(Arc::clone(&publish.inner), publish.db.clone()),
            )
            .await;
        let shown = BTreeMap::from([("r1", "one"), ("r2", "two"), ("r3", "three")]);
        check_records(&publish, &shown, &format!("publish at *{ending}")).await;
        assert!(publish.trapped.sprung(), "publish at *{ending}");

        // A pass that rewrites the segment without a deleted record and
        // deletes the old files.
        let rewrite = world(&format!("/records-rewrite-{ending}")).await;
        put_schema(&rewrite.inner, BASE, TENANT, NAMESPACE, &schema)
            .await
            .expect("schema registers");
        rewrite
            .db
            .put_records(
                TENANT,
                NAMESPACE,
                &schema,
                &[note("r1", "one"), note("r2", "two")],
            )
            .await
            .unwrap();
        rewrite.compact_records().await;
        rewrite
            .db
            .delete_record(TENANT, NAMESPACE, &schema, "r1")
            .await
            .unwrap();
        rewrite
            .trapped
            .before_read_of(
                ending,
                compact_records(Arc::clone(&rewrite.inner), rewrite.db.clone()),
            )
            .await;
        let shown = BTreeMap::from([("r2", "two")]);
        check_records(&rewrite, &shown, &format!("rewrite at *{ending}")).await;
        assert!(rewrite.trapped.sprung(), "rewrite at *{ending}");
    }
}

#[tokio::test]
async fn the_first_record_pass_right_after_the_manifest_read_hides_no_record() {
    // Nothing of the table is compacted yet: the read finds no manifest,
    // and the pass that moves every hot record into the first segment runs
    // right then.
    let schema = notes_schema();
    let shown = BTreeMap::from([("r1", "one"), ("r2", "two")]);
    for path in RECORD_READS {
        let world = world(&format!("/records-first-pass-{path}")).await;
        put_schema(&world.inner, BASE, TENANT, NAMESPACE, &schema)
            .await
            .expect("schema registers");
        world
            .db
            .put_records(
                TENANT,
                NAMESPACE,
                &schema,
                &[note("r1", "one"), note("r2", "two")],
            )
            .await
            .unwrap();
        world
            .trapped
            .after_read_of(
                "manifest.json",
                compact_records(Arc::clone(&world.inner), world.db.clone()),
            )
            .await;
        let context = format!("{path} overtaken after its read of the manifest");
        check_record_path(&world, path, &shown, &context).await;
        assert!(world.trapped.sprung(), "{context}");
        check_records(&world, &shown, &format!("{context}, afterwards")).await;
    }
}

#[tokio::test]
async fn a_record_read_overtaken_at_every_attempt_still_hides_no_record() {
    // As for spans: the read goes on with its last pair of looks, and the
    // pass that moves every hot record runs right after the last look at
    // the manifest.
    let schema = notes_schema();
    let shown = BTreeMap::from([("r1", "one"), ("r2", "two")]);
    for path in RECORD_READS {
        let world = world(&format!("/records-every-attempt-{path}")).await;
        put_schema(&world.inner, BASE, TENANT, NAMESPACE, &schema)
            .await
            .expect("schema registers");
        world
            .db
            .put_records(
                TENANT,
                NAMESPACE,
                &schema,
                &[note("r1", "one"), note("r2", "two")],
            )
            .await
            .unwrap();
        let pass = Box::pin(compact_records(Arc::clone(&world.inner), world.db.clone()));
        world
            .trapped
            .after_reads_of("manifest.json", overtaking_every_attempt(&world.db, pass))
            .await;
        let context = format!("{path} overtaken at every attempt");
        check_record_path(&world, path, &shown, &context).await;
        assert!(world.trapped.sprung(), "{context}");
        check_records(&world, &shown, &format!("{context}, afterwards")).await;
    }
}

#[tokio::test]
async fn a_record_tombstone_moved_into_the_manifest_still_hides_the_record() {
    // Two records are compacted and one is deleted: the segment holds the
    // record and the hot tombstone says that it is deleted. Then a pass
    // gets as far as publishing the tombstone in the table's manifest and
    // deleting the hot tombstone: the segment still holds the record, and
    // only the manifest says that it is deleted.
    let schema = notes_schema();
    let world = world("/record-tombstone-in-manifest").await;
    put_schema(&world.inner, BASE, TENANT, NAMESPACE, &schema)
        .await
        .expect("schema registers");
    world
        .db
        .put_records(
            TENANT,
            NAMESPACE,
            &schema,
            &[note("r1", "one"), note("r2", "two")],
        )
        .await
        .unwrap();
    world.compact_records().await;
    check_records(
        &world,
        &BTreeMap::from([("r1", "one"), ("r2", "two")]),
        "before the delete",
    )
    .await;

    world
        .db
        .delete_record(TENANT, NAMESPACE, &schema, "r1")
        .await
        .expect("delete should succeed");
    let after = BTreeMap::from([("r2", "two")]);
    // Only the hot tombstone says so yet.
    check_records(&world, &after, "after the delete").await;

    // The first half of the pass, as the compactor does it.
    let tombstones = world.db.scan_all_tombstones().await.unwrap();
    let mut manifest = read_record_manifest(&world.inner, BASE, TENANT, NAMESPACE, TABLE)
        .await
        .unwrap()
        .unwrap();
    let values: Vec<_> = tombstones.iter().map(|(_, t)| t.clone()).collect();
    manifest.apply_tombstones(&values);
    publish_manifest(&world.inner, BASE, &manifest)
        .await
        .unwrap();
    let keys: Vec<Vec<u8>> = tombstones.into_iter().map(|(key, _)| key).collect();
    world.db.delete_keys(&keys).await.unwrap();

    check_records(&world, &after, "during the pass").await;
    world.compact_records().await;
    check_records(&world, &after, "after the pass").await;
}

/// Checks one read path of records, one of [`RECORD_READS`]: each id of
/// `shown` with its body, and no other of the ids the tests write.
async fn check_record_path(world: &World, path: &str, shown: &BTreeMap<&str, &str>, context: &str) {
    let reader = &world.reader;
    match path {
        "get" => {
            // The first get springs the trap; all of them must be right.
            for id in ["r1", "r2", "r3"] {
                let record = reader
                    .get_record(TENANT, NAMESPACE, TABLE, id)
                    .await
                    .unwrap_or_else(|error| panic!("{context}: get failed: {error}"));
                let body = record.map(|record| record.fields["body"].as_str().unwrap().to_string());
                assert_eq!(
                    body.as_deref(),
                    shown.get(id).copied(),
                    "{context}: record {id}"
                );
            }
        }
        "query" => {
            let query = RecordQuery {
                projection: vec!["body".to_string()],
                ..RecordQuery::default()
            };
            let listed = reader
                .query_records(TENANT, NAMESPACE, TABLE, &query)
                .await
                .unwrap_or_else(|error| panic!("{context}: query failed: {error}"));
            let got: BTreeMap<String, String> = listed
                .records
                .iter()
                .map(|record| {
                    (
                        record.fields["id"].as_str().unwrap().to_string(),
                        record.fields["body"].as_str().unwrap().to_string(),
                    )
                })
                .collect();
            let want: BTreeMap<String, String> = shown
                .iter()
                .map(|(id, body)| (id.to_string(), body.to_string()))
                .collect();
            assert_eq!(got, want, "{context}: query");
        }
        _ => {
            let request = AggregateRequest {
                group_by: vec!["body".to_string()],
                metrics: vec![AggregateMetric::Count],
                filter: None,
                limit: 100,
            };
            let result = reader
                .aggregate_records(TENANT, NAMESPACE, TABLE, &request)
                .await
                .unwrap_or_else(|error| panic!("{context}: aggregate failed: {error}"));
            let mut got: Vec<(String, i64)> = result
                .rows
                .iter()
                .map(|row| {
                    (
                        row["body"].as_str().unwrap().to_string(),
                        row["count"].as_i64().unwrap(),
                    )
                })
                .collect();
            got.sort();
            let mut want: Vec<(String, i64)> =
                shown.values().map(|body| (body.to_string(), 1)).collect();
            want.sort();
            assert_eq!(got, want, "{context}: aggregate");
        }
    }
}

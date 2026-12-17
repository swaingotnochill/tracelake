//! HTTP tests of `POST /v1/retention`: traces that are hot, compacted, or
//! both, read back through fetch, search and aggregation before and after
//! compaction and after the store is opened again.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{DateTime, Duration, TimeZone, Utc};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use std::collections::BTreeMap;
use std::sync::Arc;
use tower::ServiceExt;
use tracelake_compact::read_manifest;
use tracelake_core::{Span, SpanStatus, SpanType};
use tracelake_ingest::TraceLakeDb;
use tracelake_server::{AppState, build_router};

const BASE_PATH: &str = "tracelake/segments";
const TENANT: &str = "tenant-1";
const NAMESPACE: &str = "default";

/// Every trace id the tests write.
const TRACES: [&str; 9] = [
    "hot-old",
    "hot-new",
    "segment-old",
    "segment-new",
    "both-old",
    "two-segments-old",
    "two-segments-late",
    "late-hot",
    "late-compacted",
];

async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(
            body.map(|value| value.to_string()).unwrap_or_default(),
        ))
        .expect("request builds");
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("request completes");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body reads")
        .to_bytes();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("body is JSON")
    };
    (status, value)
}

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap()
}

/// A span that starts `second` seconds after [`t0`].
fn span(trace_id: &str, span_id: &str, second: i64) -> Span {
    Span {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        trace_id: trace_id.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        span_type: SpanType::Llm,
        name: span_id.to_string(),
        start_time: t0() + Duration::seconds(second),
        end_time: None,
        status: SpanStatus::Ok,
        attributes: Value::Null,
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

async fn ingest(app: &axum::Router, spans: &[Span]) {
    let (status, body) = call(app, "POST", "/v1/spans", Some(json!({ "spans": spans }))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn compact(app: &axum::Router) {
    let (status, body) = call(app, "POST", "/v1/compact", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// Runs retention with a cutoff `second` seconds after [`t0`] and returns
/// the number of traces the server says it deleted.
async fn retention(app: &axum::Router, second: i64) -> u64 {
    let before = (t0() + Duration::seconds(second)).to_rfc3339();
    let body = json!({ "tenant_id": TENANT, "namespace": NAMESPACE, "before": before });
    let (status, body) = call(app, "POST", "/v1/retention", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["deleted_traces"]
        .as_u64()
        .expect("deleted_traces is a number")
}

/// Trace id to span count.
type Counts = BTreeMap<String, u64>;

fn counts(traces: &[(&str, u64)]) -> Counts {
    traces
        .iter()
        .map(|(trace_id, spans)| (trace_id.to_string(), *spans))
        .collect()
}

/// The traces a fetch of every known id returns, with their span counts.
async fn fetched(app: &axum::Router) -> Counts {
    let mut found = Counts::new();
    for trace_id in TRACES {
        let uri = format!("/v1/traces/{TENANT}/{NAMESPACE}/{trace_id}");
        let (status, body) = call(app, "GET", &uri, None).await;
        match status {
            StatusCode::OK => {
                let spans = body["spans"].as_array().expect("spans is a list").len();
                found.insert(trace_id.to_string(), spans as u64);
            }
            StatusCode::NOT_FOUND => {}
            other => panic!("fetch of {trace_id} answered {other}: {body}"),
        }
    }
    found
}

/// The traces a search of the namespace lists, with their span counts.
async fn searched(app: &axum::Router) -> Counts {
    let body = json!({ "tenant_id": TENANT, "namespace": NAMESPACE, "limit": 1000 });
    let (status, body) = call(app, "POST", "/v1/traces/search", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let traces = body["traces"].as_array().expect("traces is a list");
    let found: Counts = traces
        .iter()
        .map(|trace| {
            let trace_id = trace["trace_id"].as_str().expect("trace_id is a string");
            let spans = trace["span_count"]
                .as_u64()
                .expect("span_count is a number");
            (trace_id.to_string(), spans)
        })
        .collect();
    assert_eq!(found.len(), traces.len(), "no trace is listed twice");
    found
}

/// The span count an aggregation gives for each trace of the namespace.
async fn aggregated(app: &axum::Router) -> Counts {
    let body = json!({
        "tenant_id": TENANT,
        "namespace": NAMESPACE,
        "group_by": ["trace_id"],
        "metrics": ["count"],
        "limit": 1000
    });
    let (status, body) = call(app, "POST", "/v1/spans/aggregate", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = body["rows"].as_array().cloned().unwrap_or_default();
    let found: Counts = rows
        .iter()
        .map(|row| {
            let trace_id = row["trace_id"].as_str().expect("trace_id is a string");
            (
                trace_id.to_string(),
                row["count"].as_u64().expect("a count"),
            )
        })
        .collect();
    assert_eq!(found.len(), rows.len(), "no trace has two rows");
    found
}

/// Checks that fetch, search and aggregation all show exactly `expected`.
async fn assert_reads(app: &axum::Router, expected: &Counts, when: &str) {
    assert_eq!(&fetched(app).await, expected, "fetch, {when}");
    assert_eq!(&searched(app).await, expected, "search, {when}");
    assert_eq!(&aggregated(app).await, expected, "aggregation, {when}");
}

/// A server over `store`, and its hot store handle for closing it.
async fn open(store: &Arc<dyn ObjectStore>) -> (axum::Router, TraceLakeDb) {
    let db = TraceLakeDb::open(Arc::clone(store), "/hot")
        .await
        .expect("db opens");
    db.hot_loaded().await.expect("hot store loads");
    let state = AppState::new(db.clone(), Arc::clone(store), BASE_PATH);
    (build_router(state), db)
}

/// Writes the nine traces: two compaction passes, then hot spans on top.
async fn write_traces(app: &axum::Router) {
    ingest(
        app,
        &[
            span("segment-old", "a", 10),
            span("segment-old", "b", 11),
            span("segment-new", "a", 300),
            span("both-old", "a", 5),
            span("two-segments-old", "a", 5),
            span("two-segments-late", "a", 5),
            span("late-hot", "a", 5),
            span("late-compacted", "a", 150),
        ],
    )
    .await;
    compact(app).await;
    ingest(
        app,
        &[
            span("two-segments-old", "b", 6),
            span("two-segments-late", "b", 150),
        ],
    )
    .await;
    compact(app).await;
    ingest(
        app,
        &[
            span("hot-old", "a", 1),
            span("hot-old", "b", 99),
            span("hot-new", "a", 200),
            span("both-old", "b", 50),
            span("late-hot", "b", 150),
            span("late-compacted", "b", 5),
        ],
    )
    .await;
}

fn all_traces() -> Counts {
    counts(&[
        ("hot-old", 2),
        ("hot-new", 1),
        ("segment-old", 2),
        ("segment-new", 1),
        ("both-old", 2),
        ("two-segments-old", 2),
        ("two-segments-late", 2),
        ("late-hot", 2),
        ("late-compacted", 2),
    ])
}

/// What a cutoff at second 100 leaves: every trace with a span at or after
/// it, hot or compacted, whole.
fn kept_traces() -> Counts {
    counts(&[
        ("hot-new", 1),
        ("segment-new", 1),
        ("two-segments-late", 2),
        ("late-hot", 2),
        ("late-compacted", 2),
    ])
}

#[tokio::test]
async fn retention_deletes_hot_and_compacted_traces_and_they_stay_gone() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (app, db) = open(&store).await;
    write_traces(&app).await;
    let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE).await;
    let manifest = manifest.expect("manifest reads").expect("manifest exists");
    assert_eq!(manifest.segments.len(), 2, "two segments and a hot layer");
    assert_reads(&app, &all_traces(), "before retention").await;

    // A cutoff before every span deletes nothing.
    assert_eq!(retention(&app, 0).await, 0);
    assert_reads(&app, &all_traces(), "after a cutoff before everything").await;

    // hot-old, segment-old, both-old and two-segments-old have no span at
    // or after second 100. They are gone from every read at once, while
    // their compacted spans are still in the segments.
    assert_eq!(retention(&app, 100).await, 4);
    assert_reads(&app, &kept_traces(), "right after retention").await;

    // The same call again deletes nothing.
    assert_eq!(retention(&app, 100).await, 0);
    assert_reads(&app, &kept_traces(), "after a second run").await;

    // A restart before compaction: the tombstones are in the hot store.
    db.close().await.expect("db closes");
    let (app, db) = open(&store).await;
    assert_reads(&app, &kept_traces(), "after a restart").await;
    assert_eq!(retention(&app, 100).await, 0);

    // Compaction rewrites the segments without the deleted traces.
    compact(&app).await;
    assert_reads(&app, &kept_traces(), "after compaction").await;
    assert_eq!(retention(&app, 100).await, 0);
    compact(&app).await;
    assert_reads(&app, &kept_traces(), "after a second compaction").await;

    db.close().await.expect("db closes");
    let (app, _db) = open(&store).await;
    assert_reads(&app, &kept_traces(), "after compaction and a restart").await;

    // A cutoff after every span deletes all that is left.
    assert_eq!(retention(&app, 1000).await, 5);
    assert_reads(&app, &Counts::new(), "after a cutoff after everything").await;
    compact(&app).await;
    assert_reads(&app, &Counts::new(), "after the last compaction").await;
    assert_eq!(retention(&app, 1000).await, 0);
}

#[tokio::test]
async fn retention_counts_only_traces_it_deletes() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (app, _db) = open(&store).await;
    write_traces(&app).await;

    // A trace deleted one by one is not deleted again by retention, whether
    // its tombstone is still hot or already in the manifest.
    for trace_id in ["segment-old", "hot-old"] {
        let uri = format!("/v1/traces/{TENANT}/{NAMESPACE}/{trace_id}");
        let (status, body) = call(&app, "DELETE", &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    compact(&app).await;
    let uri = format!("/v1/traces/{TENANT}/{NAMESPACE}/both-old");
    let (status, body) = call(&app, "DELETE", &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    assert_eq!(retention(&app, 100).await, 1, "only two-segments-old");
    assert_reads(&app, &kept_traces(), "after deletes and retention").await;
}

#[tokio::test]
async fn retention_on_a_read_only_server_answers_503() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (app, db) = open(&store).await;
    ingest(&app, &[span("hot-old", "a", 1)]).await;
    db.flush().await.expect("db flushes");

    let reader = TraceLakeDb::open_read_only(Arc::clone(&store), "/hot")
        .await
        .expect("reader opens");
    let read_only = build_router(AppState::new(reader, Arc::clone(&store), BASE_PATH));
    let before = (t0() + Duration::seconds(100)).to_rfc3339();
    let body = json!({ "tenant_id": TENANT, "namespace": NAMESPACE, "before": before });
    let (status, _) = call(&read_only, "POST", "/v1/retention", Some(body)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(fetched(&app).await, counts(&[("hot-old", 1)]));
}

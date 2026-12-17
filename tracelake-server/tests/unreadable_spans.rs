//! HTTP tests of a server whose hot store holds span values it cannot read:
//! it serves every other span, takes writes, deletes, retention and
//! compaction, counts only what it can read, and keeps the unreadable bytes.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{Duration, TimeZone, Utc};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use std::collections::BTreeMap;
use std::sync::Arc;
use tower::ServiceExt;
use tracelake_core::{Span, SpanStatus, SpanType, encode_span_storage_key};
use tracelake_ingest::TraceLakeDb;
use tracelake_server::{AppState, build_router};

const BASE_PATH: &str = "tracelake/segments";
const TENANT: &str = "tenant-1";
const NAMESPACE: &str = "default";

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

/// A span that starts the given number of seconds into the test's hour.
fn span(trace_id: &str, span_id: &str, second: i64) -> Span {
    Span {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        trace_id: trace_id.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        span_type: SpanType::Llm,
        name: span_id.to_string(),
        start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap()
            + Duration::seconds(second),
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

/// The bytes stored in place of one span.
fn damaged(index: usize) -> Vec<u8> {
    format!("damaged span {index} \u{0}\u{1}").into_bytes()
}

/// A hot store as damage leaves it: every span of `good` as it was
/// written, and under the key of every span of `bad` bytes that are no
/// span. Returns the store and the unreadable entries as (key, value).
async fn damaged_store(
    good: &[Span],
    bad: &[Span],
) -> (Arc<dyn ObjectStore>, Vec<(Vec<u8>, Vec<u8>)>) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let raw = slatedb::Db::builder("/hot", Arc::clone(&store))
        .build()
        .await
        .expect("slatedb opens");
    let mut batch = slatedb::WriteBatch::new();
    for span in good {
        let key = encode_span_storage_key(span).expect("key encodes");
        batch.put(key, serde_json::to_vec(span).expect("span serializes"));
    }
    let mut unreadable = Vec::new();
    for (index, span) in bad.iter().enumerate() {
        let key = encode_span_storage_key(span).expect("key encodes");
        batch.put(&key, damaged(index));
        unreadable.push((key, damaged(index)));
    }
    raw.write(batch).await.expect("entries write");
    raw.close().await.expect("slatedb closes");
    unreadable.sort();
    (store, unreadable)
}

/// Trace id to span count.
type Counts = BTreeMap<String, u64>;

fn counts(traces: &[(&str, u64)]) -> Counts {
    traces
        .iter()
        .map(|(trace_id, spans)| (trace_id.to_string(), *spans))
        .collect()
}

/// Fetches each trace and returns those found, with their span counts.
async fn fetched(app: &axum::Router, trace_ids: &[&str]) -> Counts {
    let mut found = Counts::new();
    for trace_id in trace_ids {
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

async fn searched(app: &axum::Router) -> Counts {
    let body = json!({ "tenant_id": TENANT, "namespace": NAMESPACE, "limit": 1000 });
    let (status, body) = call(app, "POST", "/v1/traces/search", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let traces = body["traces"].as_array().expect("traces is a list");
    traces
        .iter()
        .map(|trace| {
            let trace_id = trace["trace_id"].as_str().expect("trace_id is a string");
            let spans = trace["span_count"]
                .as_u64()
                .expect("span_count is a number");
            (trace_id.to_string(), spans)
        })
        .collect()
}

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
    rows.iter()
        .map(|row| {
            let trace_id = row["trace_id"].as_str().expect("trace_id is a string");
            (
                trace_id.to_string(),
                row["count"].as_u64().expect("a count"),
            )
        })
        .collect()
}

/// The span count `GET /v1/namespaces` reports for the test namespace.
async fn listed_span_count(app: &axum::Router) -> u64 {
    let (status, body) = call(app, "GET", "/v1/namespaces", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let namespaces = body["namespaces"].as_array().expect("a list");
    let entry = namespaces
        .iter()
        .find(|entry| entry["tenant_id"] == TENANT && entry["namespace"] == NAMESPACE)
        .expect("the namespace is listed");
    entry["span_count"]
        .as_u64()
        .expect("span_count is a number")
}

async fn quarantined(db: &TraceLakeDb) -> Vec<(Vec<u8>, Vec<u8>)> {
    let entries = db.quarantined().await.expect("quarantine reads");
    let mut pairs: Vec<_> = entries
        .into_iter()
        .map(|entry| (entry.key, entry.value))
        .collect();
    pairs.sort();
    pairs
}

#[tokio::test]
async fn a_server_with_one_unreadable_span_serves_and_writes_everything_else() {
    let good = [
        span("old", "a", 1),
        span("old", "b", 2),
        span("other", "a", 200),
    ];
    let (store, unreadable) = damaged_store(&good, &[span("old", "c", 3)]).await;
    let db = TraceLakeDb::open(Arc::clone(&store), "/hot")
        .await
        .expect("the hot store opens");
    let app = build_router(AppState::new(db.clone(), Arc::clone(&store), BASE_PATH));
    let ids = ["old", "other", "new"];

    // Reads show every span that can be read, and count nothing else.
    let before = counts(&[("old", 2), ("other", 1)]);
    assert_eq!(fetched(&app, &ids).await, before);
    assert_eq!(searched(&app).await, before);
    assert_eq!(aggregated(&app).await, before);
    assert_eq!(listed_span_count(&app).await, 3);
    assert_eq!(quarantined(&db).await, unreadable);

    // Writes, a delete and retention go through.
    let body = json!({ "spans": [span("new", "a", 300), span("new", "b", 301)] });
    let (status, body) = call(&app, "POST", "/v1/spans", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let uri = format!("/v1/traces/{TENANT}/{NAMESPACE}/other");
    let (status, body) = call(&app, "DELETE", &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["deleted_spans"], 1);
    let body =
        json!({ "tenant_id": TENANT, "namespace": NAMESPACE, "before": "2026-06-16T10:01:00Z" });
    let (status, body) = call(&app, "POST", "/v1/retention", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["deleted_traces"], 1,
        "the trace with the unreadable span"
    );
    let after = counts(&[("new", 2)]);
    assert_eq!(fetched(&app, &ids).await, after);
    assert_eq!(searched(&app).await, after);
    assert_eq!(aggregated(&app).await, after);

    // So does compaction, and the counts stay exact.
    let (status, body) = call(&app, "POST", "/v1/compact", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["segments"].as_array().map(Vec::len), Some(1));
    assert_eq!(fetched(&app, &ids).await, after);
    assert_eq!(searched(&app).await, after);
    assert_eq!(aggregated(&app).await, after);
    assert_eq!(listed_span_count(&app).await, 2);
    assert!(
        db.scan_all_spans()
            .await
            .expect("hot spans read")
            .is_empty()
    );

    // The unreadable bytes are still there after all of it.
    assert_eq!(quarantined(&db).await, unreadable);
}

#[tokio::test]
async fn a_server_with_many_unreadable_spans_serves_the_rest() {
    let mut good = Vec::new();
    let mut bad = Vec::new();
    for index in 0..300i64 {
        let trace_id = format!("trace-{:02}", index % 30);
        let span = span(&trace_id, &format!("span-{index}"), index);
        match index % 3 {
            0 => bad.push(span),
            _ => good.push(span),
        }
    }
    let (store, unreadable) = damaged_store(&good, &bad).await;
    assert_eq!(unreadable.len(), 100);
    let db = TraceLakeDb::open(Arc::clone(&store), "/hot")
        .await
        .expect("the hot store opens");
    let app = build_router(AppState::new(db.clone(), Arc::clone(&store), BASE_PATH));

    let mut expected = Counts::new();
    for span in &good {
        *expected.entry(span.trace_id.clone()).or_default() += 1;
    }
    assert_eq!(expected.values().sum::<u64>(), 200);
    assert_eq!(searched(&app).await, expected);
    assert_eq!(aggregated(&app).await, expected);
    assert_eq!(listed_span_count(&app).await, 200);

    let (status, body) = call(&app, "POST", "/v1/compact", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(searched(&app).await, expected);
    assert_eq!(aggregated(&app).await, expected);
    assert_eq!(listed_span_count(&app).await, 200);
    assert_eq!(quarantined(&db).await, unreadable);
}

#[tokio::test]
async fn a_read_only_server_passes_over_an_unreadable_span() {
    let good = [
        span("old", "a", 1),
        span("old", "b", 2),
        span("other", "a", 200),
    ];
    let (store, _) = damaged_store(&good, &[span("old", "c", 3), span("bad-only", "a", 4)]).await;
    let reader = TraceLakeDb::open_read_only(Arc::clone(&store), "/hot")
        .await
        .expect("the hot store opens read-only");
    let app = build_router(AppState::new(reader.clone(), Arc::clone(&store), BASE_PATH));

    let expected = counts(&[("old", 2), ("other", 1)]);
    assert_eq!(fetched(&app, &["old", "other", "bad-only"]).await, expected);
    assert_eq!(searched(&app).await, expected);
    assert_eq!(aggregated(&app).await, expected);
    assert_eq!(listed_span_count(&app).await, 3);
    // A read-only server cannot move anything: the entries stay in place.
    assert!(
        reader
            .quarantined()
            .await
            .expect("quarantine reads")
            .is_empty()
    );
}

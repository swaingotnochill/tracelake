//! HTTP tests of requests whose client goes away before the answer: the
//! server drops the handler wherever it is waiting. Whatever the request had
//! reached by then, the hot mirror the server reads from must hold exactly
//! what the hot store holds.

use axum::body::Body;
use axum::http::Request;
use chrono::{Duration, TimeZone, Utc};
use serde_json::{Value, json};
use slatedb::object_store::memory::InMemory;
use std::sync::Arc;
use tower::ServiceExt;
use tracelake_core::{Span, SpanStatus, SpanType};
use tracelake_ingest::{HotNamespace, TraceLakeDb};
use tracelake_server::{AppState, build_router};

const BASE_PATH: &str = "tracelake/segments";
const TENANT: &str = "tenant-1";
const NAMESPACE: &str = "default";

/// Each kind of request is abandoned after one, two, ... up to this many
/// polls, so at each of the first places where it waits. The first is the
/// one that matters most: a request that writes waits first for SlateDB to
/// take its batch.
const MOST_POLLS: usize = 4;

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

fn request(method: &str, uri: &str, body: Option<Value>) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(
            body.map(|value| value.to_string()).unwrap_or_default(),
        ))
        .expect("request builds")
}

/// Sends a request and waits for its answer.
async fn send(app: &axum::Router, method: &str, uri: &str, body: Option<Value>) {
    let response = app.clone().oneshot(request(method, uri, body)).await;
    assert!(response.expect("request completes").status().is_success());
}

/// Polls a request `polls` times, letting what it waits for run in between,
/// and then drops it wherever it is waiting, as the server drops the handler
/// of a client that has gone away. Returns whether it was dropped unfinished.
async fn abandon(
    app: &axum::Router,
    polls: usize,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> bool {
    let mut call = Box::pin(app.clone().oneshot(request(method, uri, body)));
    for _ in 0..polls {
        let finished = std::future::poll_fn(|context| {
            std::task::Poll::Ready(call.as_mut().poll(context).is_ready())
        })
        .await;
        if finished {
            return false;
        }
        tokio::task::yield_now().await;
    }
    true
}

/// A namespace's hot traces (id and stored spans) and tombstone ids.
type Content = (Vec<(String, Vec<String>)>, Vec<String>);

fn content(hot: &HotNamespace) -> Content {
    let traces = hot
        .traces
        .iter()
        .map(|trace| {
            let spans = trace
                .raw
                .iter()
                .map(|raw| String::from_utf8_lossy(raw).into_owned());
            let spans = spans.collect();
            (trace.trace_id.clone(), spans)
        })
        .collect();
    let tombstones = hot.tombstones.iter().map(|tombstone| tombstone.id.clone());
    (traces, tombstones.collect())
}

/// Waits until the mirror and a scan of the hot store agree, and fails if
/// they do not within two seconds. A write that the abandoned request had
/// handed over may still be on its way for a moment; a mirror that missed
/// the write never catches up.
async fn assert_mirror_is_the_store(db: &TraceLakeDb, after: &str) {
    let mut last = None;
    for _ in 0..200 {
        let mirrored = db
            .hot_namespace(TENANT, NAMESPACE)
            .await
            .expect("mirror reads");
        let scanned = db
            .scan_hot_namespace(TENANT, NAMESPACE)
            .await
            .expect("store scans");
        if content(&mirrored) == content(&scanned) {
            return;
        }
        last = Some((content(&mirrored), content(&scanned)));
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("after {after}: the mirror and the store differ: {last:?}");
}

#[tokio::test]
async fn an_abandoned_request_never_leaves_the_mirror_behind_the_store() {
    let db = TraceLakeDb::open_in_memory("/abandoned")
        .await
        .expect("db opens");
    db.hot_loaded().await.expect("hot store loads");
    let store = Arc::new(InMemory::new());
    let app = build_router(AppState::new(db.clone(), store, BASE_PATH));

    let mut abandoned = 0;
    for polls in 1..=MOST_POLLS {
        // An ingest.
        let trace_id = format!("trace-{polls}");
        let body = json!({ "spans": [span(&trace_id, "a", 1), span(&trace_id, "b", 2)] });
        abandoned += usize::from(abandon(&app, polls, "POST", "/v1/spans", Some(body)).await);
        assert_mirror_is_the_store(&db, &format!("an ingest abandoned after {polls} polls")).await;

        // A delete of a trace that is there.
        let kept = format!("kept-{polls}");
        let body = json!({ "spans": [span(&kept, "a", 1)] });
        send(&app, "POST", "/v1/spans", Some(body)).await;
        let uri = format!("/v1/traces/{TENANT}/{NAMESPACE}/{kept}");
        abandoned += usize::from(abandon(&app, polls, "DELETE", &uri, None).await);
        assert_mirror_is_the_store(&db, &format!("a delete abandoned after {polls} polls")).await;

        // A retention run that expires a trace.
        let old = format!("old-{polls}");
        let body = json!({ "spans": [span(&old, "a", 1)] });
        send(&app, "POST", "/v1/spans", Some(body)).await;
        let body = json!({ "tenant_id": TENANT, "namespace": NAMESPACE, "before": "2026-06-16T10:00:02Z" });
        abandoned += usize::from(abandon(&app, polls, "POST", "/v1/retention", Some(body)).await);
        assert_mirror_is_the_store(&db, &format!("retention abandoned after {polls} polls")).await;

        // A compaction pass with spans to move and tombstones to take over.
        let body = json!({ "spans": [span(&format!("new-{polls}"), "a", 100)] });
        send(&app, "POST", "/v1/spans", Some(body)).await;
        abandoned += usize::from(abandon(&app, polls, "POST", "/v1/compact", None).await);
        assert_mirror_is_the_store(&db, &format!("compaction abandoned after {polls} polls")).await;
    }
    assert!(
        abandoned >= MOST_POLLS,
        "requests were dropped while waiting"
    );

    // Whatever was abandoned where, the store still works as a whole.
    send(&app, "POST", "/v1/compact", None).await;
    assert_mirror_is_the_store(&db, "a last compaction").await;
}

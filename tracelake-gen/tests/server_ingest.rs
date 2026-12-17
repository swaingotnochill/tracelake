//! The batch files are accepted by the real `POST /v1/spans` handler, and the
//! traces read back are the generated ones, before and after compaction.

mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::{by_trace, files, write};
use http_body_util::BodyExt;
use serde_json::Value;
use slatedb::object_store::memory::InMemory;
use std::collections::HashMap;
use std::sync::Arc;
use tower::ServiceExt;
use tracelake_core::{Span, Trace};
use tracelake_gen::{BatchInfo, GenConfig, JSONL_FILE, SERVER_MAX_REQUEST_BYTES};
use tracelake_server::{AppState, build_router};

async fn call(app: &axum::Router, method: &str, uri: &str, body: Vec<u8>) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body))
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
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn sorted(mut spans: Vec<Span>) -> Vec<Span> {
    spans.sort_by(|left, right| left.span_id.cmp(&right.span_id));
    spans
}

async fn post_batches(
    app: &axum::Router,
    out: &std::path::Path,
    listed: &[BatchInfo],
    prefix: &str,
) {
    for (name, body) in files(out)
        .into_iter()
        .filter(|(name, _)| name.starts_with(prefix))
    {
        let batch = listed
            .iter()
            .find(|batch| batch.file == name)
            .expect("batch listed");
        let (status, reply) = call(app, "POST", "/v1/spans", body).await;
        assert_eq!(status, StatusCode::OK, "{name}: {reply}");
        assert_eq!(reply["written"], batch.spans);
    }
}

async fn check_traces(
    app: &axum::Router,
    config: &GenConfig,
    generated: &HashMap<String, Vec<Span>>,
    phase: &str,
) {
    for (trace_id, spans) in generated {
        let uri = format!(
            "/v1/traces/{}/{}/{trace_id}",
            config.tenant_id, config.namespace
        );
        let (status, body) = call(app, "GET", &uri, Vec::new()).await;
        assert_eq!(status, StatusCode::OK, "{phase} {trace_id}");
        let trace: Trace = serde_json::from_value(body).expect("trace decodes");
        assert_eq!(
            sorted(trace.spans),
            sorted(spans.clone()),
            "{phase} {trace_id}"
        );
    }
}

async fn ingest_and_check(out_of_order: bool) {
    let config = GenConfig {
        traces: 40,
        twins: 3,
        error_rate: 0.05,
        ..GenConfig::default()
    };
    let (dir, manifest) = write(&config, |output| {
        output.out_of_order = out_of_order;
        output.batch_spans = 60;
    });
    let out = dir.path().join("out");
    let db = tracelake_ingest::TraceLakeDb::open_in_memory("/gen-test")
        .await
        .expect("db opens");
    let app = build_router(AppState::new(
        db,
        Arc::new(InMemory::new()),
        "tracelake/segments",
    ));
    post_batches(&app, &out, &manifest.batches, "batch-").await;

    let generated = by_trace(&common::batch_spans(&out));
    check_traces(&app, &config, &generated, "hot").await;
    let (status, _) = call(&app, "POST", "/v1/compact", Vec::new()).await;
    assert_eq!(status, StatusCode::OK);
    check_traces(&app, &config, &generated, "compacted").await;
}

#[tokio::test]
async fn in_order_batches_ingest_and_read_back() {
    ingest_and_check(false).await;
}

#[tokio::test]
async fn out_of_order_batches_ingest_and_read_back() {
    ingest_and_check(true).await;
}

fn jsonl_traces(out: &std::path::Path) -> HashMap<String, Vec<Span>> {
    let text = std::fs::read_to_string(out.join(JSONL_FILE)).expect("jsonl exists");
    let spans: Vec<Span> = text
        .lines()
        .map(|line| serde_json::from_str(line).expect("span line"))
        .collect();
    by_trace(&spans)
}

/// Late spans posted after compaction merge with the compacted ones: every trace
/// then matches the JSONL export, before and after a second compaction.
#[tokio::test]
async fn late_spans_posted_after_compaction_complete_every_trace() {
    let config = GenConfig {
        traces: 40,
        twins: 3,
        ..GenConfig::default()
    };
    let (dir, manifest) = write(&config, |output| {
        output.late_rate = 0.3;
        output.out_of_order = true;
        output.batch_spans = 60;
    });
    let out = dir.path().join("out");
    let db = tracelake_ingest::TraceLakeDb::open_in_memory("/gen-late")
        .await
        .expect("db opens");
    let app = build_router(AppState::new(
        db,
        Arc::new(InMemory::new()),
        "tracelake/segments",
    ));
    post_batches(&app, &out, &manifest.batches, "batch-").await;
    let (status, _) = call(&app, "POST", "/v1/compact", Vec::new()).await;
    assert_eq!(status, StatusCode::OK);
    let on_time = by_trace(&common::batch_spans(&out));
    check_traces(&app, &config, &on_time, "compacted, late spans missing").await;

    post_batches(&app, &out, &manifest.late_batches, "late-").await;
    let expected = jsonl_traces(&out);
    assert_eq!(expected.len(), manifest.counts.traces);
    check_traces(&app, &config, &expected, "compacted plus late hot spans").await;
    let (status, _) = call(&app, "POST", "/v1/compact", Vec::new()).await;
    assert_eq!(status, StatusCode::OK);
    check_traces(&app, &config, &expected, "compacted twice").await;
}

#[test]
fn the_batch_limit_matches_the_server() {
    assert_eq!(
        SERVER_MAX_REQUEST_BYTES,
        tracelake_server::MAX_REQUEST_BYTES
    );
}

//! HTTP tests of `POST /v1/traces/search`, the span payload endpoint, and
//! the namespace schema endpoint.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{DateTime, Duration, TimeZone, Utc};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use slatedb::object_store::memory::InMemory;
use std::collections::BTreeSet;
use std::sync::Arc;
use tower::ServiceExt;
use tracelake_core::{EvalScore, Span, SpanStatus, SpanType, TokenUsage};
use tracelake_ingest::TraceLakeDb;
use tracelake_server::{AppState, build_router};

const BASE_PATH: &str = "tracelake/segments";
const TENANT: &str = "tenant-1";
const NAMESPACE: &str = "default";

async fn app() -> axum::Router {
    let db = TraceLakeDb::open_in_memory("/search-api")
        .await
        .expect("db opens");
    build_router(AppState::new(db, Arc::new(InMemory::new()), BASE_PATH))
}

async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    call_with(app, method, uri, body, None).await
}

async fn call_with(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let request = request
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
        serde_json::from_slice(&bytes)
            .unwrap_or(Value::String(String::from_utf8_lossy(&bytes).to_string()))
    };
    (status, value)
}

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap()
}

fn span(
    trace_id: &str,
    span_id: &str,
    parent: Option<&str>,
    start_ms: i64,
    duration_ms: Option<i64>,
) -> Span {
    let start = t0() + Duration::milliseconds(start_ms);
    Span {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        trace_id: trace_id.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: parent.map(str::to_string),
        span_type: SpanType::Llm,
        name: span_id.to_string(),
        start_time: start,
        end_time: duration_ms.map(|ms| start + Duration::milliseconds(ms)),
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

const HOUR_MS: i64 = 3_600_000;

/// Trace A: an agent run with an LLM and a tool call (compacted), plus a late
/// span that arrives hot after compaction. Trace B: a failing chat (compacted).
/// Trace C: an unfinished evaluation that timed out (hot only).
fn trace_a() -> Vec<Span> {
    let mut root = span("trace-a", "a-root", None, 0, Some(2_000));
    root.span_type = SpanType::Agent;
    root.name = "agent-run".to_string();
    root.input = Some(json!("\u{e9}".repeat(300)));
    root.output = Some(json!({ "answer": "refund approved" }));
    root.attributes = json!({ "user": "u1", "items": ["x"], "note": "first refund" });
    let mut llm = span("trace-a", "a-llm", Some("a-root"), 10, Some(900));
    llm.model = Some("gpt-4o".to_string());
    llm.tokens = Some(TokenUsage {
        prompt: 60,
        completion: 40,
        total: 100,
    });
    llm.cost_usd = Some(0.01);
    llm.tags = vec!["prod".to_string()];
    llm.scores = vec![EvalScore {
        name: "quality".to_string(),
        value: 0.9,
    }];
    llm.input = Some(json!("what is the refund policy"));
    llm.attributes = json!({ "user": "u1", "n": 3 });
    let mut tool = span("trace-a", "a-tool", Some("a-root"), 950, Some(50));
    tool.span_type = SpanType::Tool;
    tool.attributes = json!({ "n": 8 });
    vec![root, llm, tool]
}

fn trace_a_late() -> Span {
    let mut late = span("trace-a", "a-late", Some("a-root"), 1_500, Some(100));
    late.model = Some("gpt-4o-mini".to_string());
    late.cost_usd = Some(0.002);
    late.tokens = Some(TokenUsage {
        prompt: 5,
        completion: 5,
        total: 10,
    });
    late.attributes = json!({ "n": 1 });
    late
}

fn trace_b() -> Vec<Span> {
    let mut root = span("trace-b", "b-root", None, HOUR_MS, Some(4_000));
    root.name = "chat".to_string();
    root.model = Some("claude".to_string());
    root.status = SpanStatus::Error;
    root.error = Some("rate limited".to_string());
    root.cost_usd = Some(0.2);
    root.tokens = Some(TokenUsage {
        prompt: 500,
        completion: 0,
        total: 500,
    });
    root.tags = vec!["dev".to_string()];
    root.scores = vec![EvalScore {
        name: "quality".to_string(),
        value: 0.2,
    }];
    root.input = Some(json!({ "messages": ["hello there"] }));
    root.attributes = json!({ "user": "u2", "items": ["x", "y"], "note": "second" });
    vec![root]
}

fn trace_c() -> Vec<Span> {
    let mut root = span("trace-c", "c-root", None, 2 * HOUR_MS, None);
    root.name = "agent-eval".to_string();
    root.span_type = SpanType::Custom("judge".to_string());
    root.status = SpanStatus::Timeout;
    root.scores = vec![EvalScore {
        name: "faithfulness".to_string(),
        value: 0.5,
    }];
    root.input = Some(json!("grade the refund answer"));
    vec![root]
}

async fn post_spans(app: &axum::Router, spans: Vec<Span>) {
    let (status, _) = call(app, "POST", "/v1/spans", Some(json!({ "spans": spans }))).await;
    assert_eq!(status, StatusCode::OK);
}

async fn compact(app: &axum::Router) {
    let (status, _) = call(app, "POST", "/v1/compact", None).await;
    assert_eq!(status, StatusCode::OK);
}

/// A and B compacted, then C and A's late span hot.
async fn loaded_app() -> axum::Router {
    let app = app().await;
    post_spans(&app, [trace_a(), trace_b()].concat()).await;
    compact(&app).await;
    post_spans(&app, [trace_c(), vec![trace_a_late()]].concat()).await;
    app
}

async fn search(app: &axum::Router, body: Value) -> (StatusCode, Value) {
    let mut full = json!({ "tenant_id": TENANT, "namespace": NAMESPACE });
    if let (Value::Object(full), Value::Object(body)) = (&mut full, body) {
        full.extend(body);
    }
    call(app, "POST", "/v1/traces/search", Some(full)).await
}

async fn ids(app: &axum::Router, body: Value) -> Vec<String> {
    let (status, response) = search(app, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body}: {response}");
    response["traces"]
        .as_array()
        .expect("traces")
        .iter()
        .map(|trace| trace["trace_id"].as_str().unwrap_or_default().to_string())
        .collect()
}

fn predicate(scope: &str, path: &str, op: &str, value: Option<Value>) -> Value {
    let mut predicate = json!({ "scope": scope, "path": path, "op": op });
    if let Some(value) = value {
        predicate["value"] = value;
    }
    json!({ "filter": { "predicate": predicate } })
}

#[tokio::test]
async fn every_filter_selects_the_expected_traces() {
    let app = loaded_app().await;
    let at = |ms: i64| (t0() + Duration::milliseconds(ms)).to_rfc3339();
    let cases: Vec<(Value, Vec<&str>)> = vec![
        (json!({}), vec!["trace-c", "trace-b", "trace-a"]),
        (json!({ "status": "error" }), vec!["trace-b"]),
        (
            json!({ "status": ["ok", "timeout"] }),
            vec!["trace-c", "trace-a"],
        ),
        (json!({ "model": "gpt-4o-mini" }), vec!["trace-a"]),
        (
            json!({ "models": ["claude", "gpt-4o"] }),
            vec!["trace-b", "trace-a"],
        ),
        (json!({ "span_type": "tool" }), vec!["trace-a"]),
        (
            json!({ "span_types": ["custom:judge", "agent"] }),
            vec!["trace-c", "trace-a"],
        ),
        (json!({ "tag": "dev" }), vec!["trace-b"]),
        (
            json!({ "tags": ["prod", "dev"] }),
            vec!["trace-b", "trace-a"],
        ),
        (
            json!({ "root_name_prefix": "agent" }),
            vec!["trace-c", "trace-a"],
        ),
        (
            json!({ "root_name_prefix": ["chat", "nope"] }),
            vec!["trace-b"],
        ),
        (
            json!({ "time_start": at(HOUR_MS), "time_end": at(2 * HOUR_MS) }),
            vec!["trace-c", "trace-b"],
        ),
        (json!({ "time_end": at(0) }), vec!["trace-a"]),
        (json!({ "span_latency_ms": { "max": 60 } }), vec!["trace-a"]),
        (
            json!({ "span_latency_ms": { "min": 3_000 } }),
            vec!["trace-b"],
        ),
        (
            json!({ "trace_latency_ms": { "min": 1_000, "max": 3_000 } }),
            vec!["trace-a"],
        ),
        (json!({ "span_cost_usd": { "min": 0.1 } }), vec!["trace-b"]),
        (
            json!({ "trace_cost_usd": { "max": 0.05 } }),
            vec!["trace-a"],
        ),
        (
            json!({ "scores": [{ "name": "quality", "scope": "span", "min": 0.5 }] }),
            vec!["trace-a"],
        ),
        (
            json!({ "scores": [{ "name": "quality", "scope": "trace", "max": 0.5 }] }),
            vec!["trace-b"],
        ),
        (
            json!({ "scores": [{ "name": "faithfulness", "scope": "trace" }] }),
            vec!["trace-c"],
        ),
        (
            json!({ "text_query": "refund" }),
            vec!["trace-c", "trace-a"],
        ),
        (
            json!({ "text_query": "refund AND policy" }),
            vec!["trace-a"],
        ),
        (
            json!({ "text_query": "policy OR hello" }),
            vec!["trace-b", "trace-a"],
        ),
        (
            json!({ "text_query": "\"refund answer\"" }),
            vec!["trace-c"],
        ),
        (json!({ "text_query": "limited" }), vec!["trace-b"]),
        (
            predicate("any", "attributes.user", "eq", Some(json!("u1"))),
            vec!["trace-a"],
        ),
        (
            predicate("root", "attributes.user", "ne", Some(json!("u1"))),
            vec!["trace-b"],
        ),
        (
            predicate("all", "attributes.n", "gt", Some(json!(0))),
            vec![],
        ),
        (
            predicate("any", "attributes.n", "lt", Some(json!(2))),
            vec!["trace-a"],
        ),
        (
            predicate("span", "attributes.items", "contains", Some(json!("y"))),
            vec!["trace-b"],
        ),
        (
            predicate("any", "attributes.note", "contains", Some(json!("refund"))),
            vec!["trace-a"],
        ),
        (
            predicate("any", "attributes.note", "exists", None),
            vec!["trace-b", "trace-a"],
        ),
        (
            predicate("trace", "trace.span_count", "ge", Some(json!(4))),
            vec!["trace-a"],
        ),
        (json!({ "model": "gpt-4o", "status": "error" }), vec![]),
    ];
    for (body, want) in cases {
        assert_eq!(ids(&app, body.clone()).await, want, "{body}");
    }
}

#[tokio::test]
async fn a_result_carries_the_merged_summary_of_its_trace() {
    let app = loaded_app().await;
    let (status, body) = search(&app, json!({ "model": "gpt-4o" })).await;
    assert_eq!(status, StatusCode::OK);
    let trace = &body["traces"][0];
    assert_eq!(trace["trace_id"], "trace-a");
    assert_eq!(trace["span_count"], 4, "the hot late span is merged in");
    assert_eq!(trace["error_count"], 0);
    assert_eq!(trace["status"], "ok");
    assert_eq!(trace["tokens"], 110);
    assert!((trace["cost_usd"].as_f64().unwrap() - 0.012).abs() < 1e-12);
    assert_eq!(trace["models"], json!(["gpt-4o", "gpt-4o-mini"]));
    assert_eq!(trace["tags"], json!(["prod"]));
    assert_eq!(trace["span_types"], json!(["agent", "llm", "tool"]));
    assert_eq!(
        trace["scores"],
        json!([{ "name": "quality", "min": 0.9, "max": 0.9, "count": 1 }])
    );
    assert_eq!(trace["first_error"], Value::Null);
    assert_eq!(trace["start_time"], "2026-06-16T10:00:00Z");
    assert_eq!(trace["end_time"], "2026-06-16T10:00:02Z");
    assert_eq!(trace["duration_ms"], 2000.0);
    let root = &trace["root"];
    assert_eq!(root["span_id"], "a-root");
    assert_eq!(root["name"], "agent-run");
    assert_eq!(root["span_type"], "agent");
    let preview = root["input_preview"].as_str().unwrap();
    assert_eq!(preview.len(), 512, "600 bytes cut at a char boundary");
    assert_eq!(root["input_truncated"], true);
    assert_eq!(root["output_preview"], "{\"answer\":\"refund approved\"}");
    assert_eq!(root["output_truncated"], false);

    let (_, body) = search(&app, json!({ "status": "error" })).await;
    let b = &body["traces"][0];
    assert_eq!(
        b["first_error"],
        json!({ "span_id": "b-root", "name": "chat", "message": "rate limited" })
    );
    assert_eq!(
        b["root"]["input_preview"],
        "{\"messages\":[\"hello there\"]}"
    );
    let (_, body) = search(&app, json!({ "status": "timeout" })).await;
    let c = &body["traces"][0];
    assert_eq!(c["end_time"], Value::Null);
    assert_eq!(c["duration_ms"], Value::Null);
    assert_eq!(c["root"]["span_type"], "custom:judge");
    assert_eq!(
        c["root"]["input_preview"], "grade the refund answer",
        "hot previews"
    );
    assert_eq!(c["root"]["output_preview"], Value::Null);
    assert_eq!(body["hot_traces"], 2);
}

#[tokio::test]
async fn every_sort_orders_with_missing_values_last() {
    let app = loaded_app().await;
    let sort = |by: &str, order: &str| json!({ "sort": { "by": by, "order": order } });
    assert_eq!(
        ids(&app, sort("date", "asc")).await,
        ["trace-a", "trace-b", "trace-c"]
    );
    assert_eq!(
        ids(&app, sort("duration", "desc")).await,
        ["trace-b", "trace-a", "trace-c"]
    );
    assert_eq!(
        ids(&app, sort("duration", "asc")).await,
        ["trace-a", "trace-b", "trace-c"]
    );
    assert_eq!(
        ids(&app, sort("cost", "desc")).await,
        ["trace-b", "trace-a", "trace-c"]
    );
    assert_eq!(
        ids(&app, sort("cost", "asc")).await,
        ["trace-a", "trace-b", "trace-c"]
    );
    assert_eq!(
        ids(&app, sort("tokens", "asc")).await,
        ["trace-a", "trace-b", "trace-c"]
    );
    assert_eq!(
        ids(&app, sort("score", "desc")).await,
        ["trace-a", "trace-c", "trace-b"]
    );
    for order in ["desc", "asc"] {
        let (status, body) = search(&app, sort("errors", order)).await;
        assert_eq!(status, StatusCode::OK);
        let rows: Vec<(u64, String)> = body["traces"]
            .as_array()
            .expect("traces")
            .iter()
            .map(|row| {
                (
                    row["error_count"].as_u64().expect("error_count"),
                    row["trace_id"].as_str().expect("trace_id").to_string(),
                )
            })
            .collect();
        let mut want = rows.clone();
        want.sort_by(|a, b| {
            let by_count = if order == "desc" {
                b.0.cmp(&a.0)
            } else {
                a.0.cmp(&b.0)
            };
            by_count.then_with(|| a.1.cmp(&b.1))
        });
        assert_eq!(rows.len(), 3, "errors {order}");
        assert_eq!(rows, want, "errors {order}");
        assert!(rows.iter().any(|row| row.0 > 0), "some trace has an error");
    }
    let by_name = json!({ "sort": { "by": "score", "order": "asc", "score_name": "quality" } });
    assert_eq!(ids(&app, by_name).await, ["trace-b", "trace-a", "trace-c"]);
}

#[tokio::test]
async fn search_requires_a_json_content_type() {
    let app = app().await;
    let body = json!({ "tenant_id": TENANT, "namespace": NAMESPACE }).to_string();
    for content_type in [None, Some("text/plain")] {
        let mut request = Request::builder().method("POST").uri("/v1/traces/search");
        if let Some(content_type) = content_type {
            request = request.header("content-type", content_type);
        }
        let response = app
            .clone()
            .oneshot(
                request
                    .body(Body::from(body.clone()))
                    .expect("request builds"),
            )
            .await
            .expect("request completes");
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert_eq!(
            response
                .headers()
                .get("content-type")
                .expect("content type"),
            "application/json"
        );
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body reads")
            .to_bytes();
        let error: Value = serde_json::from_slice(&bytes).expect("error is JSON");
        assert_eq!(error["error"], "content-type must be application/json");
    }
    let request = Request::builder()
        .method("POST")
        .uri("/v1/traces/search")
        .header("content-type", "application/json; charset=utf-8")
        .body(Body::from(body))
        .expect("request builds");
    let response = app.oneshot(request).await.expect("request completes");
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn malformed_searches_are_400s() {
    let app = loaded_app().await;
    let (_, first) = search(&app, json!({ "limit": 1 })).await;
    let cursor = first["next_cursor"].as_str().expect("cursor").to_string();
    let bad = vec![
        json!({ "unknown_field": 1 }),
        json!({ "include_paths": ["attributes.user"] }),
        json!({ "limit": 0 }),
        json!({ "limit": 1001 }),
        json!({ "status": [] }),
        json!({ "status": "broken" }),
        json!({ "model": "a", "models": ["b"] }),
        json!({ "span_type": "robot" }),
        json!({ "time_start": "not a time" }),
        json!({ "trace_cost_usd": { "min": 2, "max": 1 } }),
        json!({ "sort": { "by": "name" } }),
        json!({ "sort": { "by": "date", "score_name": "quality" } }),
        json!({ "text_query": "(unclosed" }),
        json!({ "cursor": "not-a-cursor" }),
        json!({ "cursor": cursor, "status": "error" }),
        json!({ "cursor": cursor, "sort": { "by": "cost" } }),
        predicate("any", "input.prompt", "exists", None),
        predicate("any", "attributes.items", "contains", Some(json!(["x"]))),
        predicate("any", "attributes.user", "eq", None),
    ];
    for body in bad {
        let (status, response) = search(&app, body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {response}");
        assert!(response["error"].is_string(), "{body}");
    }
    let (status, _) = call(&app, "POST", "/v1/traces/search", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = search(&app, json!({ "cursor": cursor })).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the cursor works with its own search"
    );
}

#[tokio::test]
async fn pruning_is_counted_and_never_drops_a_trace() {
    let app = loaded_app().await;
    // Segment 1 holds A and B. A search for a model no segment has prunes it.
    let (_, body) = search(&app, json!({ "model": "nope" })).await;
    assert_eq!(
        (
            body["segments_total"].as_u64(),
            body["segments_pruned"].as_u64()
        ),
        (Some(1), Some(1))
    );
    assert_eq!(body["segments_examined"], 0);
    assert_eq!(body["total"], 0);
    assert_eq!(body["next_cursor"], Value::Null);
    // gpt-4o-mini exists only in A's hot late span; the segment is pruned but
    // A is still found, merged from both layers.
    let (_, body) = search(&app, json!({ "model": "gpt-4o-mini" })).await;
    assert_eq!(body["segments_pruned"], 1);
    assert_eq!(body["traces"][0]["trace_id"], "trace-a");
    assert_eq!(body["traces"][0]["span_count"], 4);
    compact(&app).await;
    // After a second compaction the late span sits in segment 2; a time
    // filter that excludes A's start prunes segment 1 but not segment 2.
    let (_, body) = search(
        &app,
        json!({ "time_start": (t0() + Duration::hours(1)).to_rfc3339() }),
    )
    .await;
    assert_eq!(body["segments_total"], 2);
    let got: BTreeSet<&str> = body["traces"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["trace_id"].as_str().unwrap())
        .collect();
    assert_eq!(got, BTreeSet::from(["trace-b", "trace-c"]));
    let (_, body) = search(&app, json!({ "model": "gpt-4o-mini" })).await;
    assert_eq!(
        body["segments_pruned"], 1,
        "segment 1 has no gpt-4o-mini span"
    );
    assert_eq!(body["traces"][0]["span_count"], 4);
}

fn bulk_trace(n: usize) -> Span {
    let mut span = span(
        &format!("bulk-{n:05}"),
        "root",
        None,
        n as i64 * 1_000,
        Some(10),
    );
    span.cost_usd = Some((n % 97) as f64 / 100.0);
    span
}

#[tokio::test]
async fn scrolling_while_ingesting_neither_repeats_nor_loses_traces() {
    let app = app().await;
    post_spans(&app, (0..300).map(bulk_trace).collect()).await;
    compact(&app).await;
    post_spans(&app, (300..450).map(bulk_trace).collect()).await;
    let mut next_new = 10_000;
    for (by, order) in [("date", "desc"), ("cost", "asc")] {
        let mut seen = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut body = json!({ "sort": { "by": by, "order": order }, "limit": 40 });
            if let Some(cursor) = &cursor {
                body["cursor"] = json!(cursor);
            }
            let (status, page) = search(&app, body).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                page["total"],
                450 + (next_new - 10_000),
                "total counts new traces too"
            );
            seen.extend(
                page["traces"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|t| t["trace_id"].as_str().unwrap().to_string()),
            );
            // New traces arrive between pages.
            post_spans(&app, vec![bulk_trace(next_new)]).await;
            next_new += 1;
            match page["next_cursor"].as_str() {
                Some(next) => cursor = Some(next.to_string()),
                None => break,
            }
        }
        let unique: BTreeSet<&String> = seen.iter().collect();
        assert_eq!(unique.len(), seen.len(), "{by}: no repeats");
        for n in 0..450 {
            assert!(
                unique.contains(&format!("bulk-{n:05}")),
                "{by}: bulk-{n:05} was lost"
            );
        }
    }
}

#[tokio::test]
async fn totals_are_capped_at_ten_thousand() {
    let app = app().await;
    for chunk in (0..10_050).collect::<Vec<_>>().chunks(2_000) {
        post_spans(&app, chunk.iter().map(|n| bulk_trace(*n)).collect()).await;
    }
    let (status, body) = search(&app, json!({ "limit": 2 })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["total"], 10_000);
    assert_eq!(body["total_capped"], true);
    assert_eq!(body["traces"].as_array().map(Vec::len), Some(2));
    let (_, body) = search(
        &app,
        json!({ "limit": 2, "trace_cost_usd": { "max": 0.0 } }),
    )
    .await;
    assert_eq!(body["total"], 104, "n % 97 == 0 for 104 of 10,050 traces");
    assert_eq!(body["total_capped"], false);
}

#[tokio::test]
async fn payloads_are_served_per_span() {
    let app = loaded_app().await;
    let uri = |trace: &str, span: &str| {
        format!("/v1/traces/{TENANT}/{NAMESPACE}/{trace}/spans/{span}/payload")
    };
    let (status, body) = call(&app, "GET", &uri("trace-a", "a-root"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["trace_id"], "trace-a");
    assert_eq!(body["span_id"], "a-root");
    assert_eq!(
        body["input"],
        json!("\u{e9}".repeat(300)),
        "the full payload, not the preview"
    );
    assert_eq!(body["output"], json!({ "answer": "refund approved" }));
    let (status, body) = call(&app, "GET", &uri("trace-c", "c-root"), None).await;
    assert_eq!(status, StatusCode::OK, "hot spans too");
    assert_eq!(body["output"], Value::Null);
    let (status, _) = call(&app, "GET", &uri("trace-a", "nope"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = call(&app, "GET", &uri("trace-zzz", "a-root"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = call(
        &app,
        "DELETE",
        &format!("/v1/traces/{TENANT}/{NAMESPACE}/trace-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = call(&app, "GET", &uri("trace-a", "a-root"), None).await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "a deleted trace has no payloads"
    );
}

#[tokio::test]
async fn payloads_need_a_token_for_their_tenant() {
    let db = TraceLakeDb::open_in_memory("/search-api-auth")
        .await
        .expect("db opens");
    let state = AppState::new(db, Arc::new(InMemory::new()), BASE_PATH)
        .with_tenant_tokens(&format!("{TENANT}:reader-1:read,other:reader-2:read"));
    let app = build_router(state);
    let uri = format!("/v1/traces/{TENANT}/{NAMESPACE}/trace-a/spans/a-root/payload");
    let (status, _) = call(&app, "GET", &uri, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = call_with(&app, "GET", &uri, None, Some("reader-2")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = call_with(&app, "GET", &uri, None, Some("reader-1")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_schema_lists_paths_models_tags_span_types_and_scores() {
    let app = loaded_app().await;
    let (status, body) = call(
        &app,
        "GET",
        &format!("/v1/namespaces/{TENANT}/{NAMESPACE}/schema"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["paths"]["attributes.user"].is_object(), "{body}");
    assert_eq!(body["tenant_id"], TENANT);
    assert_eq!(body["models"], json!(["claude", "gpt-4o", "gpt-4o-mini"]));
    assert_eq!(body["tags"], json!(["dev", "prod"]));
    assert_eq!(
        body["span_types"],
        json!(["agent", "custom:judge", "llm", "tool"])
    );
    assert_eq!(body["score_names"], json!(["faithfulness", "quality"]));
}

#[tokio::test]
async fn a_namespace_without_attributes_has_an_empty_schema_and_no_data_is_404() {
    let app = app().await;
    let uri = format!("/v1/namespaces/{TENANT}/{NAMESPACE}/schema");
    let (status, _) = call(&app, "GET", &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    post_spans(&app, vec![span("plain", "root", None, 0, Some(1))]).await;
    let (status, body) = call(&app, "GET", &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["paths"], json!({}));
    assert_eq!(body["span_types"], json!(["llm"]));
    compact(&app).await;
    let (status, body) = call(&app, "GET", &uri, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["span_types"], json!(["llm"]));
}

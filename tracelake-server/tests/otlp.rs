//! HTTP tests of `POST /otlp/v1/traces`: hand-built protobuf and OTLP/JSON
//! bodies, gzip, every mapping line read back through the API, partial
//! success, re-export, tenant tokens, the span rate, and trees whose spans
//! arrive out of order.

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use flate2::Compression;
use flate2::write::GzEncoder;
use http_body_util::BodyExt;
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::{Event, SpanKind};
use opentelemetry_proto::tonic::trace::v1::status::StatusCode as OtlpStatusCode;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span as OtlpSpan, Status};
use prost::Message;
use serde_json::{Value, json};
use slatedb::config::{FlushOptions, FlushType};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path;
use std::io::Write;
use std::sync::Arc;
use tower::ServiceExt;
use tracelake_ingest::TraceLakeDb;
use tracelake_server::otlp::{MAX_ATTRIBUTE_BYTES, OtlpSettings};
use tracelake_server::{AppState, MAX_REQUEST_BYTES, build_router};

const BASE_PATH: &str = "tracelake/segments";
const ROUTE: &str = "/otlp/v1/traces";
const PROTOBUF: &str = "application/x-protobuf";
const JSON: &str = "application/json";
const TENANT: &str = "acme";
const NAMESPACE: &str = "support";
/// 2026-11-25T12:00:00Z in unix nanoseconds.
const T0: u64 = 1_795_608_000_000_000_000;
const MS: u64 = 1_000_000;
const ADMIN_TOKEN: &str = "admin-token";

// ---------------------------------------------------------------- server

async fn app_with(settings: OtlpSettings, tenant_tokens: Option<&str>) -> axum::Router {
    let db = TraceLakeDb::open_in_memory("/otlp-api")
        .await
        .expect("db opens");
    db.hot_loaded().await.expect("hot store loads");
    let mut state = AppState::new(db, Arc::new(InMemory::new()), BASE_PATH).with_otlp(settings);
    if let Some(spec) = tenant_tokens {
        state = state
            .with_api_token(Some(ADMIN_TOKEN.to_string()))
            .with_tenant_tokens(spec);
    }
    build_router(state)
}

async fn app() -> axum::Router {
    app_with(OtlpSettings::default(), None).await
}

/// A response: status, headers, and raw body.
struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("JSON body")
    }

    fn protobuf(&self) -> ExportTraceServiceResponse {
        ExportTraceServiceResponse::decode(self.body.as_slice()).expect("protobuf body")
    }
}

async fn post(app: &axum::Router, body: Vec<u8>, headers: &[(&str, &str)]) -> Reply {
    let mut request = Request::builder().method("POST").uri(ROUTE);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body)).expect("request builds"))
        .await
        .expect("request completes");
    let status = response.status();
    let headers = response.headers().clone();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body reads")
        .to_bytes()
        .to_vec();
    Reply {
        status,
        headers,
        body,
    }
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(bytes).expect("compresses");
    encoder.finish().expect("finishes")
}

async fn export(app: &axum::Router, request: &ExportTraceServiceRequest) -> Reply {
    post(app, request.encode_to_vec(), &[("content-type", PROTOBUF)]).await
}

async fn export_as(app: &axum::Router, request: &ExportTraceServiceRequest, token: &str) -> Reply {
    let bearer = format!("Bearer {token}");
    post(
        app,
        request.encode_to_vec(),
        &[("content-type", PROTOBUF), ("authorization", &bearer)],
    )
    .await
}

async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", JSON)
        .header("authorization", format!("Bearer {ADMIN_TOKEN}"))
        .body(Body::from(
            body.map(|body| body.to_string()).unwrap_or_default(),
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
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

async fn get_trace(app: &axum::Router, tenant: &str, namespace: &str, trace: u8) -> Value {
    let uri = format!("/v1/traces/{tenant}/{namespace}/{}", trace_hex(trace));
    let (status, body) = call(app, "GET", &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

/// The spans of a stored trace by span id number.
async fn spans_by_id(app: &axum::Router, trace: u8) -> std::collections::BTreeMap<String, Value> {
    get_trace(app, TENANT, NAMESPACE, trace).await["spans"]
        .as_array()
        .expect("spans")
        .iter()
        .map(|span| {
            (
                span["span_id"].as_str().expect("id").to_string(),
                span.clone(),
            )
        })
        .collect()
}

async fn namespaces(app: &axum::Router) -> Value {
    let (status, body) = call(app, "GET", "/v1/namespaces", None).await;
    assert_eq!(status, StatusCode::OK);
    body
}

async fn search(app: &axum::Router, extra: Value) -> Value {
    let mut body = json!({"tenant_id": TENANT, "namespace": NAMESPACE, "limit": 1000});
    if let (Some(body), Some(extra)) = (body.as_object_mut(), extra.as_object()) {
        body.extend(extra.clone());
    }
    let (status, body) = call(app, "POST", "/v1/traces/search", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

/// The data files SlateDB has written for the hot store at `/hot`.
async fn data_files(store: &Arc<dyn ObjectStore>) -> Vec<Path> {
    let listing = store
        .list_with_delimiter(Some(&Path::from("hot/compacted")))
        .await
        .expect("store lists");
    listing
        .objects
        .into_iter()
        .map(|object| object.location)
        .collect()
}

async fn compact(app: &axum::Router) {
    let (status, body) = call(app, "POST", "/v1/compact", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

// ------------------------------------------------------- OTLP messages

fn text(value: &str) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::StringValue(value.to_string())),
    }
}

fn int(value: i64) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::IntValue(value)),
    }
}

fn double(value: f64) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::DoubleValue(value)),
    }
}

fn kv(key: &str, value: AnyValue) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(value),
        key_strindex: 0,
    }
}

fn trace_id(number: u8) -> Vec<u8> {
    let mut id = vec![0x4b; 16];
    id[15] = number;
    id
}

fn span_id(number: u8) -> Vec<u8> {
    vec![0x5a, 0, 0, 0, 0, 0, 0, number]
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn trace_hex(number: u8) -> String {
    hex(&trace_id(number))
}

fn span_hex(number: u8) -> String {
    hex(&span_id(number))
}

/// A span of trace `trace`, from `start_ms` to `end_ms` after T0.
fn span(trace: u8, id: u8, parent: Option<u8>, start_ms: u64, end_ms: u64) -> OtlpSpan {
    OtlpSpan {
        trace_id: trace_id(trace),
        span_id: span_id(id),
        parent_span_id: parent.map(span_id).unwrap_or_default(),
        name: format!("span-{id}"),
        kind: SpanKind::Internal as i32,
        start_time_unix_nano: T0 + start_ms * MS,
        end_time_unix_nano: T0 + end_ms * MS,
        ..OtlpSpan::default()
    }
}

fn named(mut span: OtlpSpan, name: &str, kind: SpanKind, attributes: Vec<KeyValue>) -> OtlpSpan {
    span.name = name.to_string();
    span.kind = kind as i32;
    span.attributes = attributes;
    span
}

fn resource(tenant: Option<&str>, namespace: &str) -> Vec<KeyValue> {
    let mut attributes = vec![
        kv("service.name", text("support-agent")),
        kv("tracelake.namespace", text(namespace)),
        kv("deployment.environment", text("prod")),
    ];
    if let Some(tenant) = tenant {
        attributes.push(kv("tracelake.tenant", text(tenant)));
    }
    attributes
}

fn request_for(resource: Vec<KeyValue>, spans: Vec<OtlpSpan>) -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: resource,
                ..Resource::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "support-agent".to_string(),
                    version: "0.3.0".to_string(),
                    ..InstrumentationScope::default()
                }),
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

fn request(spans: Vec<OtlpSpan>) -> ExportTraceServiceRequest {
    request_for(resource(Some(TENANT), NAMESPACE), spans)
}

/// One agent run with a span for every mapping line.
fn agent_run(trace: u8) -> Vec<OtlpSpan> {
    let input = r#"[{"role":"user","parts":[{"type":"text","content":"Where is my order?"}]}]"#;
    let output = r#"[{"role":"assistant","parts":[{"type":"text","content":"It ships today."}]}]"#;
    let root = named(
        span(trace, 1, None, 0, 4000),
        "invoke_agent support",
        SpanKind::Server,
        vec![
            kv("gen_ai.operation.name", text("invoke_agent")),
            kv("tracelake.cost_usd", text("0.0123")),
            kv("tracelake.score.helpfulness", double(0.9)),
            kv("tracelake.tags", text("prod, vip")),
            kv("user.id", text("u-42")),
        ],
    );
    let chat = named(
        span(trace, 2, Some(1), 100, 1600),
        "chat gpt-4o",
        SpanKind::Client,
        vec![
            kv("gen_ai.operation.name", text("chat")),
            kv("gen_ai.request.model", text("gpt-4o")),
            kv("gen_ai.provider.name", text("openai")),
            kv("gen_ai.usage.input_tokens", int(120)),
            kv("gen_ai.usage.output_tokens", int(30)),
            kv("gen_ai.input.messages", text(input)),
            kv("gen_ai.output.messages", text(output)),
            kv("gen_ai.response.id", text("chatcmpl-1")),
        ],
    );
    let mut tool = named(
        span(trace, 3, Some(1), 1700, 2700),
        "execute_tool lookup_order",
        SpanKind::Internal,
        vec![
            kv("gen_ai.operation.name", text("execute_tool")),
            kv("gen_ai.tool.name", text("lookup_order")),
        ],
    );
    tool.status = Some(Status {
        code: OtlpStatusCode::Error as i32,
        message: String::new(),
    });
    tool.events = vec![Event {
        time_unix_nano: T0 + 2600 * MS,
        name: "exception".to_string(),
        attributes: vec![
            kv("exception.type", text("TimeoutError")),
            kv("exception.message", text("orders API took 30 s")),
        ],
        dropped_attributes_count: 0,
    }];
    let embed = named(
        span(trace, 4, Some(1), 2800, 2900),
        "embeddings",
        SpanKind::Client,
        vec![
            kv("gen_ai.operation.name", text("embeddings")),
            kv("gen_ai.system", text("openai")),
        ],
    );
    let planner = named(
        span(trace, 5, Some(1), 2950, 3000),
        "plan",
        SpanKind::Internal,
        vec![kv("tracelake.span_type", text("custom:planner"))],
    );
    let mut queue = named(
        span(trace, 6, Some(1), 3100, 3200),
        "enqueue",
        SpanKind::Producer,
        vec![],
    );
    queue.status = Some(Status {
        code: OtlpStatusCode::Error as i32,
        message: "queue full".to_string(),
    });
    vec![root, chat, tool, embed, planner, queue]
}

// ------------------------------------------------------------- mapping

#[tokio::test]
async fn every_mapping_line_round_trips_through_the_api() {
    let app = app().await;
    let reply = export(&app, &request(agent_run(1))).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["content-type"], PROTOBUF);
    assert_eq!(reply.protobuf(), ExportTraceServiceResponse::default());

    let spans = spans_by_id(&app, 1).await;
    let root = &spans[&span_hex(1)];
    assert_eq!(root["tenant_id"], TENANT);
    assert_eq!(root["namespace"], NAMESPACE);
    assert_eq!(root["parent_span_id"], Value::Null);
    assert_eq!(root["span_type"], "agent", "from gen_ai.operation.name");
    assert_eq!(root["name"], "invoke_agent support");
    assert_eq!(root["start_time"], "2026-11-25T12:00:00Z");
    assert_eq!(root["end_time"], "2026-11-25T12:00:04Z");
    assert_eq!(root["status"], "ok");
    assert_eq!(root["cost_usd"], 0.0123);
    assert_eq!(
        root["scores"],
        json!([{"name": "helpfulness", "value": 0.9}])
    );
    assert_eq!(root["tags"], json!(["prod", "vip"]));
    assert_eq!(
        root["attributes"],
        json!({
            "gen_ai": {"operation": {"name": "invoke_agent"}},
            "user": {"id": "u-42"},
            "resource": {
                "service": {"name": "support-agent"},
                "tracelake": {"namespace": NAMESPACE, "tenant": TENANT},
                "deployment": {"environment": "prod"}
            },
            "otel": {"span_kind": "server", "scope": {"name": "support-agent", "version": "0.3.0"}}
        })
    );

    let chat = &spans[&span_hex(2)];
    assert_eq!(chat["parent_span_id"], span_hex(1));
    assert_eq!(chat["span_type"], "llm");
    assert_eq!(chat["model"], "gpt-4o");
    assert_eq!(chat["provider"], "openai");
    assert_eq!(
        chat["tokens"],
        json!({"prompt": 120, "completion": 30, "total": 150})
    );
    assert_eq!(
        chat["input"],
        json!([{"role": "user", "parts": [{"type": "text", "content": "Where is my order?"}]}])
    );
    assert_eq!(chat["output"][0]["parts"][0]["content"], "It ships today.");
    assert_eq!(
        chat["attributes"]["gen_ai"],
        json!({"operation": {"name": "chat"}, "response": {"id": "chatcmpl-1"}})
    );
    assert_eq!(chat["start_time"], "2026-11-25T12:00:00.100Z");

    let tool = &spans[&span_hex(3)];
    assert_eq!(tool["span_type"], "tool");
    assert_eq!(tool["status"], "error");
    assert_eq!(tool["error"], "TimeoutError: orders API took 30 s");
    assert_eq!(
        tool["attributes"]["otel"]["events"],
        json!([{
            "name": "exception",
            "time": "2026-11-25T12:00:02.600Z",
            "attributes": {"exception": {"type": "TimeoutError", "message": "orders API took 30 s"}}
        }])
    );

    let embed = &spans[&span_hex(4)];
    assert_eq!(embed["span_type"], "retriever");
    assert_eq!(embed["provider"], "openai", "gen_ai.system is the fallback");
    assert_eq!(
        spans[&span_hex(5)]["span_type"],
        json!({"custom": "planner"})
    );
    let queue = &spans[&span_hex(6)];
    assert_eq!(queue["span_type"], "system", "from the PRODUCER kind");
    assert_eq!(queue["error"], "queue full");
}

#[tokio::test]
async fn the_search_summary_sees_the_mapped_fields() {
    let app = app().await;
    export(&app, &request(agent_run(1))).await;

    let found = search(
        &app,
        json!({"span_types": "tool", "models": ["gpt-4o"], "tags": ["vip"]}),
    )
    .await;
    let trace = &found["traces"][0];
    assert_eq!(found["total"], 1);
    assert_eq!(trace["trace_id"], trace_hex(1));
    assert_eq!(trace["span_count"], 6);
    assert_eq!(trace["status"], "error");
    assert_eq!(trace["tokens"], 150);
    assert_eq!(trace["root"]["span_id"], span_hex(1));
    assert_eq!(
        trace["first_error"]["message"],
        "TimeoutError: orders API took 30 s"
    );
}

#[tokio::test]
async fn otlp_json_stores_exactly_what_protobuf_stores() {
    let from_protobuf = app().await;
    let from_json = app().await;
    let otlp = request(agent_run(1));
    export(&from_protobuf, &otlp).await;
    let body = serde_json::to_vec(&otlp).expect("OTLP/JSON");
    let reply = post(&from_json, body, &[("content-type", JSON)]).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["content-type"], JSON);
    assert_eq!(reply.json(), json!({}));

    assert_eq!(
        get_trace(&from_json, TENANT, NAMESPACE, 1).await,
        get_trace(&from_protobuf, TENANT, NAMESPACE, 1).await
    );
}

#[tokio::test]
async fn hand_written_otlp_json_with_gzip_is_read() {
    let app = app().await;
    let body = json!({"resourceSpans": [{
        "resource": {"attributes": [
            {"key": "service.namespace", "value": {"stringValue": TENANT}},
            {"key": "service.name", "value": {"stringValue": NAMESPACE}}
        ]},
        "scopeSpans": [{"scope": {"name": "hand"}, "spans": [{
            "traceId": trace_hex(9),
            "spanId": span_hex(1),
            "parentSpanId": "",
            "name": "chat",
            "kind": 3,
            "startTimeUnixNano": (T0 + 5).to_string(),
            "endTimeUnixNano": (T0 + 7 * MS).to_string(),
            "attributes": [
                {"key": "gen_ai.operation.name", "value": {"stringValue": "chat"}},
                {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "11"}},
                {"key": "big", "value": {"intValue": "9007199254740993"}},
                {"key": "ok", "value": {"boolValue": true}},
                {"key": "raw", "value": {"bytesValue": "AQID"}},
                {"key": "list", "value": {"arrayValue": {"values": [{"doubleValue": 1.5}]}}},
                {"key": "map", "value": {"kvlistValue": {"values": [{"key": "k.x", "value": {"stringValue": "v"}}]}}}
            ],
            "status": {"code": 2, "message": "bad"}
        }]}]
    }]});
    let reply = post(
        &app,
        gzip(body.to_string().as_bytes()),
        &[("content-type", JSON), ("content-encoding", "gzip")],
    )
    .await;
    assert_eq!(
        reply.status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&reply.body)
    );

    let span = &get_trace(&app, TENANT, NAMESPACE, 9).await["spans"][0];
    assert_eq!(span["start_time"], "2026-11-25T12:00:00.000000005Z");
    assert_eq!(span["span_type"], "llm");
    assert_eq!(span["status"], "error");
    assert_eq!(span["error"], "bad");
    assert_eq!(span["tokens"]["prompt"], 11);
    assert_eq!(span["attributes"]["big"], "9007199254740993");
    assert_eq!(span["attributes"]["ok"], true);
    assert_eq!(span["attributes"]["raw"], "AQID");
    assert_eq!(span["attributes"]["list"], json!([1.5]));
    assert_eq!(span["attributes"]["map"], json!({"k.x": "v"}));
    assert_eq!(span["attributes"]["otel"]["span_kind"], "client");
}

/// What opentelemetry-exporter-otlp-json-http 0.66b1 (Python SDK 1.45.2)
/// sent for four spans with attributes `{"empty.list": []}`,
/// `{"f": NaN}`, `{"f": inf}`, and `{"ok": 1}`, byte for byte.
const PYTHON_JSON_EXPORTER_BODIES: [&str; 4] = [
    r#"{"resourceSpans": [{"resource": {"attributes": [{"key": "telemetry.sdk.language", "value": {"stringValue": "python"}}, {"key": "telemetry.sdk.name", "value": {"stringValue": "opentelemetry"}}, {"key": "telemetry.sdk.version", "value": {"stringValue": "1.45.2"}}, {"key": "service.instance.id", "value": {"stringValue": "c8b78b51-7749-4c17-9708-7c19ee22c06a"}}, {"key": "tracelake.tenant", "value": {"stringValue": "acme"}}, {"key": "tracelake.namespace", "value": {"stringValue": "pyjson"}}, {"key": "service.name", "value": {"stringValue": "unknown_service:python"}}]}, "scopeSpans": [{"scope": {"name": "x"}, "spans": [{"traceId": "8bbf0226f84bef5343063d0137bf1151", "spanId": "132456283e0ecd9f", "flags": 256, "name": "empty-list", "kind": 1, "startTimeUnixNano": "1795612453272486041", "endTimeUnixNano": "1795612453272526548", "attributes": [{"key": "empty.list", "value": {"arrayValue": {}}}], "status": {}}]}]}]}"#,
    r#"{"resourceSpans": [{"resource": {"attributes": [{"key": "telemetry.sdk.language", "value": {"stringValue": "python"}}, {"key": "telemetry.sdk.name", "value": {"stringValue": "opentelemetry"}}, {"key": "telemetry.sdk.version", "value": {"stringValue": "1.45.2"}}, {"key": "service.instance.id", "value": {"stringValue": "c8b78b51-7749-4c17-9708-7c19ee22c06a"}}, {"key": "tracelake.tenant", "value": {"stringValue": "acme"}}, {"key": "tracelake.namespace", "value": {"stringValue": "pyjson"}}, {"key": "service.name", "value": {"stringValue": "unknown_service:python"}}]}, "scopeSpans": [{"scope": {"name": "x"}, "spans": [{"traceId": "00500a3b58676f3d8de25611ff724d7c", "spanId": "d4f032c76368d07b", "flags": 256, "name": "nan", "kind": 1, "startTimeUnixNano": "1795612453287064200", "endTimeUnixNano": "1795612453287100202", "attributes": [{"key": "f", "value": {"doubleValue": "NaN"}}], "status": {}}]}]}]}"#,
    r#"{"resourceSpans": [{"resource": {"attributes": [{"key": "telemetry.sdk.language", "value": {"stringValue": "python"}}, {"key": "telemetry.sdk.name", "value": {"stringValue": "opentelemetry"}}, {"key": "telemetry.sdk.version", "value": {"stringValue": "1.45.2"}}, {"key": "service.instance.id", "value": {"stringValue": "c8b78b51-7749-4c17-9708-7c19ee22c06a"}}, {"key": "tracelake.tenant", "value": {"stringValue": "acme"}}, {"key": "tracelake.namespace", "value": {"stringValue": "pyjson"}}, {"key": "service.name", "value": {"stringValue": "unknown_service:python"}}]}, "scopeSpans": [{"scope": {"name": "x"}, "spans": [{"traceId": "5c17694f8db96511171279a407e99fb3", "spanId": "09be4dea1b70c025", "flags": 256, "name": "inf", "kind": 1, "startTimeUnixNano": "1795612453288956835", "endTimeUnixNano": "1795612453288979527", "attributes": [{"key": "f", "value": {"doubleValue": "Infinity"}}], "status": {}}]}]}]}"#,
    r#"{"resourceSpans": [{"resource": {"attributes": [{"key": "telemetry.sdk.language", "value": {"stringValue": "python"}}, {"key": "telemetry.sdk.name", "value": {"stringValue": "opentelemetry"}}, {"key": "telemetry.sdk.version", "value": {"stringValue": "1.45.2"}}, {"key": "service.instance.id", "value": {"stringValue": "c8b78b51-7749-4c17-9708-7c19ee22c06a"}}, {"key": "tracelake.tenant", "value": {"stringValue": "acme"}}, {"key": "tracelake.namespace", "value": {"stringValue": "pyjson"}}, {"key": "service.name", "value": {"stringValue": "unknown_service:python"}}]}, "scopeSpans": [{"scope": {"name": "x"}, "spans": [{"traceId": "df3586cc627bfec0e8e1c030841aba0b", "spanId": "66da9982518c55e1", "flags": 256, "name": "plain", "kind": 1, "startTimeUnixNano": "1795612453290294028", "endTimeUnixNano": "1795612453290312284", "attributes": [{"key": "ok", "value": {"intValue": "1"}}], "status": {}}]}]}]}"#,
];

#[tokio::test]
async fn what_the_python_json_exporter_writes_is_stored() {
    let app = app().await;
    for body in PYTHON_JSON_EXPORTER_BODIES {
        let reply = post(&app, body.as_bytes().to_vec(), &[("content-type", JSON)]).await;
        assert_eq!(
            reply.status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
        assert_eq!(reply.json(), json!({}));
    }
    let (_, found) = call(
        &app,
        "POST",
        "/v1/traces/search",
        Some(json!({"tenant_id": TENANT, "namespace": "pyjson"})),
    )
    .await;
    let mut values = Vec::new();
    for trace in found["traces"].as_array().expect("traces") {
        let uri = format!(
            "/v1/traces/{TENANT}/pyjson/{}",
            trace["trace_id"].as_str().expect("id")
        );
        let (_, body) = call(&app, "GET", &uri, None).await;
        let span = &body["spans"][0];
        let mut attributes = span["attributes"].clone();
        if let Some(map) = attributes.as_object_mut() {
            map.retain(|key, _| !matches!(key.as_str(), "resource" | "otel"));
        }
        values.push((
            span["name"].as_str().unwrap_or_default().to_string(),
            attributes,
        ));
    }
    values.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        values,
        vec![
            ("empty-list".to_string(), json!({"empty": {"list": []}})),
            ("inf".to_string(), json!({"f": "Infinity"})),
            ("nan".to_string(), json!({"f": "NaN"})),
            ("plain".to_string(), json!({"ok": 1})),
        ]
    );
}

#[tokio::test]
async fn gzipped_protobuf_is_read() {
    let app = app().await;
    let body = gzip(&request(agent_run(2)).encode_to_vec());
    let reply = post(
        &app,
        body,
        &[("content-type", PROTOBUF), ("content-encoding", "gzip")],
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(spans_by_id(&app, 2).await.len(), 6);
}

#[tokio::test]
async fn values_over_one_mebibyte_are_cut_and_listed() {
    let app = app().await;
    let big = format!("[\"{}\"]", "x".repeat(2 * MAX_ATTRIBUTE_BYTES));
    let chat = named(
        span(3, 1, None, 0, 10),
        "chat",
        SpanKind::Client,
        vec![
            kv("gen_ai.input.messages", text(&big)),
            kv("note", text("small")),
        ],
    );
    let body = gzip(&request(vec![chat]).encode_to_vec());
    let reply = post(
        &app,
        body,
        &[("content-type", PROTOBUF), ("content-encoding", "gzip")],
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);

    let span = &get_trace(&app, TENANT, NAMESPACE, 3).await["spans"][0];
    let input = span["input"].as_str().expect("cut to text");
    assert_eq!(input.len(), MAX_ATTRIBUTE_BYTES);
    assert!(big.starts_with(input));
    assert_eq!(
        span["attributes"]["otel"]["truncated"],
        json!([{"key": "gen_ai.input.messages", "original_bytes": big.len()}])
    );
    assert_eq!(span["attributes"]["note"], "small");
}

// --------------------------------------------------- partial success

/// 100 spans of which 3 are invalid: a short trace id, an end before the
/// start, and an all-zero span id.
fn batch_with_three_invalid() -> ExportTraceServiceRequest {
    let mut spans: Vec<OtlpSpan> = (1..=100)
        .map(|id| span(4, id, None, u64::from(id), u64::from(id) + 5))
        .collect();
    spans[9].trace_id = vec![1; 8];
    spans[49].end_time_unix_nano = spans[49].start_time_unix_nano - 1;
    spans[89].span_id = vec![0; 8];
    request(spans)
}

fn expected_rejections() -> String {
    format!(
        "3 of 100 spans rejected: {}/{}: trace_id must be 16 bytes, got 8; {}/{}: end time is before start time; {}/{}: span_id is all zero",
        "01".repeat(8),
        span_hex(10),
        trace_hex(4),
        span_hex(50),
        trace_hex(4),
        "00".repeat(8),
    )
}

#[tokio::test]
async fn ninety_seven_of_a_hundred_are_stored_and_three_reported_in_protobuf() {
    let app = app().await;
    let reply = export(&app, &batch_with_three_invalid()).await;
    assert_eq!(reply.status, StatusCode::OK);
    let partial = reply.protobuf().partial_success.expect("partial success");
    assert_eq!(partial.rejected_spans, 3);
    assert_eq!(partial.error_message, expected_rejections());

    let spans = spans_by_id(&app, 4).await;
    assert_eq!(spans.len(), 97);
    for missing in [10, 50, 90] {
        assert!(!spans.contains_key(&span_hex(missing)));
    }
    assert_eq!(namespaces(&app).await["namespaces"][0]["span_count"], 97);
}

#[tokio::test]
async fn ninety_seven_of_a_hundred_are_stored_and_three_reported_in_json() {
    let app = app().await;
    let body = serde_json::to_vec(&batch_with_three_invalid()).expect("OTLP/JSON");
    let reply = post(&app, body, &[("content-type", JSON)]).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.json(),
        json!({"partialSuccess": {"rejectedSpans": "3", "errorMessage": expected_rejections()}})
    );
    assert_eq!(spans_by_id(&app, 4).await.len(), 97);
}

#[tokio::test]
async fn a_resource_without_tenant_or_namespace_has_its_spans_rejected() {
    let app = app().await;
    let nameless = request_for(
        vec![kv("service.name", text("bot"))],
        vec![span(5, 1, None, 0, 1)],
    );
    let reply = export(&app, &nameless).await;
    let partial = reply.protobuf().partial_success.expect("partial success");
    assert_eq!(partial.rejected_spans, 1);
    assert!(
        partial.error_message.contains("no tenant"),
        "{}",
        partial.error_message
    );

    let defaults = OtlpSettings {
        default_tenant: Some("fallback".to_string()),
        ..OtlpSettings::default()
    };
    let app = app_with(defaults, None).await;
    assert_eq!(
        export(&app, &nameless).await.protobuf(),
        ExportTraceServiceResponse::default()
    );
    get_trace(&app, "fallback", "bot", 5).await;
}

// ------------------------------------------------------------ re-export

/// Everything a re-export must leave as it is.
async fn observable_state(app: &axum::Router) -> Value {
    json!({
        "namespaces": namespaces(app).await,
        "search": search(app, json!({})).await,
        "text": search(app, json!({"text_query": "ships"})).await,
        "trace": get_trace(app, TENANT, NAMESPACE, 1).await,
    })
}

#[tokio::test]
async fn re_exporting_a_batch_changes_nothing_while_hot() {
    let app = app().await;
    let batch = request(agent_run(1));
    export(&app, &batch).await;
    let before = observable_state(&app).await;
    assert_eq!(before["namespaces"]["namespaces"][0]["span_count"], 6);

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let reply = export(&app, &batch).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.protobuf(), ExportTraceServiceResponse::default());
    let body = serde_json::to_vec(&batch).expect("OTLP/JSON");
    assert_eq!(
        post(&app, body, &[("content-type", JSON)]).await.status,
        StatusCode::OK
    );

    assert_eq!(observable_state(&app).await, before);
}

#[tokio::test]
async fn re_exporting_a_compacted_batch_changes_nothing() {
    let app = app().await;
    let batch = request(agent_run(1));
    export(&app, &batch).await;
    compact(&app).await;
    let before = observable_state(&app).await;
    assert_eq!(before["namespaces"]["namespaces"][0]["span_count"], 6);
    assert_eq!(before["search"]["hot_traces"], 0);

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    export(&app, &batch).await;
    assert_eq!(observable_state(&app).await, before);
    compact(&app).await;
    assert_eq!(
        observable_state(&app).await,
        before,
        "nothing new to compact"
    );
}

#[tokio::test]
async fn a_changed_span_is_written_as_an_update() {
    let app = app().await;
    export(&app, &request(agent_run(1))).await;
    compact(&app).await;

    let mut changed = agent_run(1);
    changed[1]
        .attributes
        .push(kv("gen_ai.response.finish_reasons", text("stop")));
    export(&app, &request(changed)).await;

    let spans = spans_by_id(&app, 1).await;
    assert_eq!(spans.len(), 6);
    assert_eq!(
        spans[&span_hex(2)]["attributes"]["gen_ai"]["response"]["finish_reasons"],
        "stop"
    );
    assert_eq!(
        search(&app, json!({})).await["hot_traces"],
        1,
        "one span went hot again"
    );
}

#[tokio::test]
async fn a_changed_span_replacing_a_hot_copy_keeps_the_count_exact() {
    let app = app().await;
    export(&app, &request(agent_run(1))).await;
    let written = namespaces(&app).await["namespaces"][0].clone();

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let mut changed = agent_run(1);
    changed[1]
        .attributes
        .push(kv("gen_ai.response.finish_reasons", text("stop")));
    export(&app, &request(changed)).await;
    let updated = namespaces(&app).await["namespaces"][0].clone();
    assert_eq!(updated["span_count"], 6);
    assert_ne!(
        updated["last_write_time"], written["last_write_time"],
        "an update is a write"
    );

    export(&app, &request(agent_run(1))).await;
    assert_eq!(
        namespaces(&app).await["namespaces"][0]["span_count"],
        6,
        "and back again"
    );
    let spans = spans_by_id(&app, 1).await;
    assert!(
        spans[&span_hex(2)]["attributes"]["gen_ai"]["response"]
            .get("finish_reasons")
            .is_none()
    );
}

// ------------------------------------------------------------- tokens

const TOKENS: &str = "acme:tok-acme,globex:tok-globex,acme:tok-acme-read:read";

#[tokio::test]
async fn a_tenant_token_takes_precedence_over_the_tenant_a_resource_names() {
    let app = app_with(OtlpSettings::default(), Some(TOKENS)).await;
    let foreign = request_for(
        resource(Some("globex"), NAMESPACE),
        vec![span(6, 1, None, 0, 1)],
    );
    let mixed = ExportTraceServiceRequest {
        resource_spans: [
            request_for(
                resource(Some(TENANT), NAMESPACE),
                vec![span(6, 2, None, 0, 1)],
            )
            .resource_spans,
            request_for(
                resource(Some("globex"), NAMESPACE),
                vec![span(6, 3, None, 0, 1)],
            )
            .resource_spans,
        ]
        .concat(),
    };

    for batch in [&foreign, &mixed] {
        let reply = export_as(&app, batch, "tok-acme").await;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.protobuf(), ExportTraceServiceResponse::default());
    }

    // Every span is in the token's tenant; what the resource said is kept as an attribute.
    let trace = get_trace(&app, TENANT, NAMESPACE, 6).await;
    let spans = trace["spans"].as_array().expect("spans");
    assert_eq!(spans.len(), 3);
    assert!(spans.iter().all(|span| span["tenant_id"] == TENANT));
    let named: Vec<&Value> = spans
        .iter()
        .map(|span| &span["attributes"]["resource"]["tracelake"]["tenant"])
        .collect();
    assert_eq!(named.iter().filter(|name| **name == "globex").count(), 2);

    // Nothing was written to the other tenant.
    let listed = namespaces(&app).await;
    let tenants: Vec<&Value> = listed["namespaces"]
        .as_array()
        .expect("namespaces")
        .iter()
        .map(|entry| &entry["tenant_id"])
        .collect();
    assert_eq!(tenants, [TENANT]);
    let (status, _) = call(
        &app,
        "GET",
        &format!("/v1/traces/globex/{NAMESPACE}/{}", trace_hex(6)),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_tenant_token_overrides_the_resource_fallbacks() {
    let app = app_with(OtlpSettings::default(), Some(TOKENS)).await;
    let fallback_only = request_for(
        vec![
            kv("service.namespace", text("someone-else")),
            kv("service.name", text(NAMESPACE)),
        ],
        vec![span(7, 1, None, 0, 1)],
    );
    assert_eq!(
        export_as(&app, &fallback_only, "tok-acme").await.status,
        StatusCode::OK
    );
    get_trace(&app, TENANT, NAMESPACE, 7).await;

    let own = request_for(
        resource(Some(TENANT), NAMESPACE),
        vec![span(7, 2, None, 0, 1)],
    );
    assert_eq!(
        export_as(&app, &own, "tok-acme").await.status,
        StatusCode::OK
    );
    let globex = request_for(
        resource(Some("globex"), NAMESPACE),
        vec![span(8, 1, None, 0, 1)],
    );
    assert_eq!(
        export_as(&app, &globex, "tok-globex").await.status,
        StatusCode::OK
    );
    assert_eq!(
        export_as(&app, &globex, ADMIN_TOKEN).await.status,
        StatusCode::OK,
        "admin: the resource decides"
    );
}

#[tokio::test]
async fn read_tokens_and_missing_tokens_are_refused() {
    let app = app_with(OtlpSettings::default(), Some(TOKENS)).await;
    let own = request(vec![span(7, 1, None, 0, 1)]);
    assert_eq!(
        export_as(&app, &own, "tok-acme-read").await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        export_as(&app, &own, "unknown").await.status,
        StatusCode::UNAUTHORIZED
    );
    let anonymous = post(&app, own.encode_to_vec(), &[("content-type", PROTOBUF)]).await;
    assert_eq!(anonymous.status, StatusCode::UNAUTHORIZED);
}

// --------------------------------------------------------- availability

#[tokio::test]
async fn a_tenant_over_its_span_rate_gets_429_with_retry_after() {
    // One span per second refills so slowly that a slow test run cannot
    // refill the five spans the second request needs.
    let settings = OtlpSettings {
        spans_per_second: 1,
        burst_spans: 10,
        ..OtlpSettings::default()
    };
    let app = app_with(settings, None).await;
    let ten: Vec<OtlpSpan> = (1..=10).map(|id| span(1, id, None, 0, 1)).collect();
    assert_eq!(export(&app, &request(ten)).await.status, StatusCode::OK);

    let five: Vec<OtlpSpan> = (1..=5).map(|id| span(2, id, None, 0, 1)).collect();
    let more = request(five);
    let reply = export(&app, &more).await;
    assert_eq!(reply.status, StatusCode::TOO_MANY_REQUESTS);
    let retry_after: u64 = reply.headers["retry-after"]
        .to_str()
        .ok()
        .and_then(|value| value.parse().ok())
        .expect("Retry-After in seconds");
    assert!((1..=5).contains(&retry_after), "{retry_after}");
    let json = post(
        &app,
        serde_json::to_vec(&more).expect("JSON"),
        &[("content-type", JSON)],
    )
    .await;
    assert_eq!(json.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(
        json.json()["error"]
            .as_str()
            .is_some_and(|error| error.contains("rate"))
    );
    let (status, _) = call(
        &app,
        "GET",
        &format!("/v1/traces/{TENANT}/{NAMESPACE}/{}", trace_hex(2)),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "nothing was stored");

    let other = request_for(
        resource(Some("globex"), NAMESPACE),
        vec![span(3, 1, None, 0, 1)],
    );
    assert_eq!(
        export(&app, &other).await.status,
        StatusCode::OK,
        "the limit is per tenant"
    );
}

#[tokio::test]
async fn a_read_only_server_answers_503_with_retry_after() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = TraceLakeDb::open(Arc::clone(&store), "/hot")
        .await
        .expect("writer opens");
    writer.flush().await.expect("flushes");
    let reader = TraceLakeDb::open_read_only(Arc::clone(&store), "/hot")
        .await
        .expect("reader opens");
    let app = build_router(AppState::new(reader, store, BASE_PATH));

    let reply = export(&app, &request(vec![span(1, 1, None, 0, 1)])).await;
    assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(reply.headers["retry-after"], "5");
}

#[tokio::test]
async fn an_unreadable_span_in_the_hot_store_does_not_stop_exports() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let raw = slatedb::Db::builder("/hot", Arc::clone(&store))
        .build()
        .await
        .expect("slatedb opens");
    let key = "v1/t/acme/ns/support/tr/t1/sp/00000000000000000001/s1";
    raw.put(key.as_bytes(), b"not a span")
        .await
        .expect("writes");
    raw.close().await.expect("closes");

    let db = TraceLakeDb::open(Arc::clone(&store), "/hot")
        .await
        .expect("db opens");
    db.hot_loaded()
        .await
        .expect("the undecodable span does not fail the load");
    let app = build_router(AppState::new(db.clone(), store, BASE_PATH));

    let reply = export(&app, &request(vec![span(1, 1, None, 0, 1)])).await;
    assert_eq!(reply.status, StatusCode::OK);
    let stored = get_trace(&app, TENANT, NAMESPACE, 1).await;
    assert_eq!(stored["spans"].as_array().map(Vec::len), Some(1));

    // The bytes are kept aside, under the key they were found at.
    let quarantined = db.quarantined().await.expect("quarantine reads");
    assert_eq!(quarantined.len(), 1);
    assert_eq!(quarantined[0].key, key.as_bytes());
    assert_eq!(quarantined[0].value, b"not a span");
}

#[tokio::test]
async fn an_export_is_stored_whole_when_the_stored_copies_cannot_be_read() {
    // A batch is exported and compacted. Then a file of its segment is
    // lost: the manifest names it, and every read of the segment fails.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = TraceLakeDb::open(Arc::clone(&store), "/hot")
        .await
        .expect("db opens");
    db.hot_loaded().await.expect("hot store loads");
    let app = build_router(AppState::new(db.clone(), Arc::clone(&store), BASE_PATH));
    let batch = request(vec![span(1, 1, None, 0, 1), span(1, 2, Some(1), 1, 2)]);
    assert_eq!(export(&app, &batch).await.status, StatusCode::OK);
    compact(&app).await;
    assert!(
        db.scan_all_spans()
            .await
            .expect("hot spans read")
            .is_empty()
    );
    let segments = Path::from(format!("{BASE_PATH}/{TENANT}/{NAMESPACE}"));
    let listing = store
        .list_with_delimiter(Some(&segments))
        .await
        .expect("store lists");
    let bloom = listing
        .objects
        .iter()
        .find(|object| object.location.as_ref().ends_with(".bloom"))
        .expect("the segment has a bloom file");
    store.delete(&bloom.location).await.expect("file deletes");

    // The same batch again with one new span. The step that would leave out
    // the two stored spans cannot read them, so all three are written: the
    // damage in the segment store does not cost the exporter its spans.
    let again = request(vec![
        span(1, 1, None, 0, 1),
        span(1, 2, Some(1), 1, 2),
        span(1, 3, Some(1), 2, 3),
    ]);
    let reply = export(&app, &again).await;
    assert_eq!(reply.status, StatusCode::OK);
    let hot = db.scan_all_spans().await.expect("hot spans read");
    assert_eq!(hot.len(), 3, "every span of the export is stored");
}

#[tokio::test]
async fn a_failed_hot_store_load_answers_500_without_retry_after() {
    // A hot store that lost a data file. SlateDB opens, because it reads
    // data files when they are needed, and the scan of the start-up load
    // then fails.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let raw = slatedb::Db::builder("/hot", Arc::clone(&store))
        .build()
        .await
        .expect("slatedb opens");
    let key = "v1/t/acme/ns/support/tr/t1/sp/00000000000000000001/s1";
    raw.put(key.as_bytes(), b"{}").await.expect("writes");
    let to_data_file = FlushOptions {
        flush_type: FlushType::MemTable,
    };
    raw.flush_with_options(to_data_file).await.expect("flushes");
    let span_files = data_files(&store).await;
    assert!(!span_files.is_empty(), "the span is in a data file");
    // The key that says the namespace statistics are complete goes into a
    // second data file, so that opening the store does not count the spans,
    // which would read the first one.
    raw.put(tracelake_core::namespace_stats_marker_key(), b"2")
        .await
        .expect("writes");
    raw.close().await.expect("closes");
    for file in &span_files {
        store.delete(file).await.expect("deletes");
    }

    let db = TraceLakeDb::open(Arc::clone(&store), "/hot")
        .await
        .expect("db opens");
    assert!(
        db.hot_loaded().await.is_err(),
        "the missing data file fails the load"
    );
    let app = build_router(AppState::new(db, store, BASE_PATH));

    let body = serde_json::to_vec(&request(vec![span(1, 1, None, 0, 1)])).expect("JSON");
    let reply = post(&app, body, &[("content-type", JSON)]).await;
    assert_eq!(reply.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(reply.headers.get("retry-after").is_none());
    assert!(
        reply.json()["error"]
            .as_str()
            .is_some_and(|error| error.contains("failed to load")),
        "{}",
        reply.json()
    );
}

// ------------------------------------------------------------- errors

/// `google.rpc.Status`, as a protobuf client reads a failure.
#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

#[tokio::test]
async fn unsupported_and_malformed_bodies_are_refused() {
    let app = app().await;
    let plain = post(&app, b"hello".to_vec(), &[("content-type", "text/plain")]).await;
    assert_eq!(plain.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert!(
        plain.json()["error"]
            .as_str()
            .is_some_and(|error| error.contains("text/plain"))
    );

    let brotli = post(
        &app,
        b"{}".to_vec(),
        &[("content-type", JSON), ("content-encoding", "br")],
    )
    .await;
    assert_eq!(brotli.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);

    let bad_json = post(
        &app,
        b"{\"resourceSpans\": 7}".to_vec(),
        &[("content-type", JSON)],
    )
    .await;
    assert_eq!(bad_json.status, StatusCode::BAD_REQUEST);
    assert!(
        bad_json.json()["error"]
            .as_str()
            .is_some_and(|error| error.contains("OTLP/JSON"))
    );

    let bad_protobuf = post(&app, vec![0x0a, 0xff, 0xff], &[("content-type", PROTOBUF)]).await;
    assert_eq!(bad_protobuf.status, StatusCode::BAD_REQUEST);
    let status = RpcStatus::decode(bad_protobuf.body.as_slice()).expect("google.rpc.Status");
    assert_eq!(status.code, 3);

    let bad_gzip = post(
        &app,
        b"nope".to_vec(),
        &[("content-type", PROTOBUF), ("content-encoding", "gzip")],
    )
    .await;
    assert_eq!(bad_gzip.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn an_oversized_raw_body_gets_413_at_the_bounded_read() {
    let app = app().await;
    let reply = post(
        &app,
        vec![b' '; MAX_REQUEST_BYTES + 1],
        &[("content-type", JSON)],
    )
    .await;
    assert_eq!(reply.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(reply.body.len() < 512);
    assert!(
        reply.json()["error"]
            .as_str()
            .is_some_and(|error| error.contains(&MAX_REQUEST_BYTES.to_string()))
    );
}

#[tokio::test]
async fn a_large_invalid_json_value_has_a_bounded_error_response() {
    let app = app().await;
    let body = json!({"resourceSpans": [{"scopeSpans": [{"spans": [{
        "startTimeUnixNano": "x".repeat(1024 * 1024)
    }]}]}]});
    let reply = post(
        &app,
        body.to_string().into_bytes(),
        &[("content-type", JSON)],
    )
    .await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    assert!(reply.body.len() < 1024, "{} bytes", reply.body.len());
    assert!(
        reply.json()["error"]
            .as_str()
            .is_some_and(|error| error.contains('…'))
    );
}

#[tokio::test]
async fn concurrent_gzip_bombs_are_bounded_by_admission_and_decompression_caps() {
    let app = app().await;
    let bomb = gzip(&vec![0u8; 40 * 1024 * 1024]);
    let replies = futures_join_all((0..8).map(|_| {
        let (app, bomb) = (app.clone(), bomb.clone());
        async move {
            post(
                &app,
                bomb,
                &[("content-type", PROTOBUF), ("content-encoding", "gzip")],
            )
            .await
        }
    }))
    .await;
    let mut rejected = 0;
    for reply in replies {
        match reply.status {
            StatusCode::PAYLOAD_TOO_LARGE => {}
            StatusCode::SERVICE_UNAVAILABLE => {
                rejected += 1;
                assert_eq!(reply.headers["retry-after"], "5");
            }
            status => panic!("unexpected response {status}: {}", reply.json()),
        }
    }
    assert!(rejected > 0, "excess requests do not queue for a decode");
    assert_eq!(
        export(&app, &request(vec![span(1, 1, None, 0, 1)]))
            .await
            .status,
        StatusCode::OK
    );
}

/// Runs futures at the same time on the test runtime.
async fn futures_join_all<F: std::future::Future<Output = Reply> + Send + 'static>(
    futures: impl Iterator<Item = F>,
) -> Vec<Reply> {
    let handles: Vec<_> = futures.map(tokio::spawn).collect();
    let mut replies = Vec::new();
    for handle in handles {
        replies.push(handle.await.expect("request task"));
    }
    replies
}

#[tokio::test]
async fn an_empty_request_is_accepted() {
    let app = app().await;
    let reply = export(&app, &ExportTraceServiceRequest::default()).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.protobuf(), ExportTraceServiceResponse::default());
}

// ---------------------------------------------------------------- depth

/// A server over `store`, whose hot store has finished loading.
async fn app_on(store: &Arc<dyn ObjectStore>) -> axum::Router {
    let db = TraceLakeDb::open(Arc::clone(store), "/hot")
        .await
        .expect("db opens");
    db.hot_loaded().await.expect("hot store loads");
    build_router(AppState::new(db, Arc::clone(store), BASE_PATH))
}

/// Everything that reads a stored span: fetch, search, text search.
async fn assert_readable(app: &axum::Router, trace: u8) {
    get_trace(app, TENANT, NAMESPACE, trace).await;
    assert_eq!(search(app, json!({})).await["total"], 1);
    search(app, json!({"text_query": "anything"})).await;
}

#[tokio::test]
async fn deep_keys_and_values_stay_readable_hot_compacted_and_after_a_restart() {
    let deep_key = vec!["k"; 127].join(".");
    // Arrays in arrays, 40 deep: two protobuf messages a level, inside the
    // 100 levels prost decodes.
    let deep_value = (0..40).fold(int(1), |inner, _| AnyValue {
        value: Some(any_value::Value::ArrayValue(
            opentelemetry_proto::tonic::common::v1::ArrayValue {
                values: vec![inner],
            },
        )),
    });
    let otlp = named(
        span(1, 1, None, 0, 1),
        "deep",
        SpanKind::Internal,
        vec![kv(&deep_key, text("d")), kv("nested", deep_value)],
    );
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = app_on(&store).await;
    assert_eq!(
        export(&app, &request(vec![otlp.clone()])).await.status,
        StatusCode::OK
    );

    let stored = &get_trace(&app, TENANT, NAMESPACE, 1).await["spans"][0];
    assert_eq!(
        stored["attributes"][&deep_key], "d",
        "a long key stays flat"
    );
    assert!(stored["attributes"]["nested"].is_string());
    assert_eq!(
        stored["attributes"]["otel"]["flattened"],
        json!([{"key": "nested", "depth": 40}])
    );
    assert_readable(&app, 1).await;
    assert_eq!(
        export(&app, &request(vec![otlp])).await.status,
        StatusCode::OK,
        "re-export"
    );

    let restarted = app_on(&store).await;
    assert_readable(&restarted, 1).await;
    compact(&restarted).await;
    assert_readable(&restarted, 1).await;
    let again = app_on(&store).await;
    assert_readable(&again, 1).await;
}

#[tokio::test]
async fn the_deepest_span_post_v1_spans_accepts_stays_readable() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = app_on(&store).await;
    let mut deepest = None;
    for depth in 110..=130 {
        let attributes = (0..depth).fold(json!("leaf"), |inner, _| json!({"a": inner}));
        let body = json!({"spans": [{
            "tenant_id": TENANT, "namespace": NAMESPACE, "trace_id": format!("deep-{depth}"),
            "span_id": "s", "parent_span_id": null, "span_type": "llm", "name": "n",
            "start_time": "2026-11-25T12:00:00Z", "end_time": null, "status": "ok",
            "attributes": attributes, "input": null, "output": null, "tokens": null,
            "cost_usd": null, "model": null, "provider": null, "error": null
        }]});
        let (status, _) = call(&app, "POST", "/v1/spans", Some(body)).await;
        if status == StatusCode::OK {
            deepest = Some(depth);
        }
    }
    let deepest = deepest.expect("some depth is accepted");
    assert!(deepest < 130, "the parser refuses the deepest bodies");

    let fetch = |app: axum::Router| async move {
        let uri = format!("/v1/traces/{TENANT}/{NAMESPACE}/deep-{deepest}");
        let (status, body) = call(&app, "GET", &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    };
    fetch(app.clone()).await;
    let restarted = app_on(&store).await;
    fetch(restarted.clone()).await;
    compact(&restarted).await;
    fetch(restarted).await;
    fetch(app_on(&store).await).await;
}

/// Attributes with arrays nested deeper than a path may reach (16
/// segments), and arrays and objects mixed.
fn deep_array_attributes() -> Value {
    let arrays = (0..20).fold(json!(1), |inner, _| json!([inner]));
    let mixed = (0..12).fold(json!("x"), |inner, _| json!([{"a": inner}]));
    json!({"deep": arrays, "mixed": mixed})
}

async fn assert_compacts_and_filters(app: &axum::Router, deep_trace: &str) {
    compact(app).await;
    // 16 segments, the most a path may have: the deep value is still found.
    let longest = format!("attributes.mixed{}", "[].a".repeat(7));
    let found = search(
        app,
        json!({"filter": {"predicate": {
        "scope": "any", "path": longest, "op": "exists"}}}),
    )
    .await;
    assert_eq!(found["total"], 1);
    let uri = format!("/v1/traces/{TENANT}/{NAMESPACE}/{deep_trace}");
    let (status, body) = call(app, "GET", &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["spans"][0]["attributes"]["deep"],
        deep_array_attributes()["deep"]
    );

    let by_user = json!({"filter": {"predicate": {
        "scope": "any", "path": "attributes.user.id", "op": "eq", "value": "u-1"}}});
    let found = search(app, by_user).await;
    assert_eq!(
        found["total"], 1,
        "the other span in the segment is filterable"
    );
    assert_eq!(found["traces"][0]["trace_id"], trace_hex(2));

    // 26 segments, past the 16 a path may have.
    let too_long = format!("attributes.mixed{}", "[].a".repeat(12));
    let body = json!({"tenant_id": TENANT, "namespace": NAMESPACE, "filter": {"predicate": {
        "scope": "any", "path": too_long, "op": "eq", "value": 1}}});
    let (status, answer) = call(app, "POST", "/v1/traces/search", Some(body)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
}

#[tokio::test]
async fn deep_arrays_from_otlp_compact_and_stay_filterable_around_them() {
    let app = app().await;
    let json_body = json!({"resourceSpans": [{
        "resource": {"attributes": [
            {"key": "tracelake.tenant", "value": {"stringValue": TENANT}},
            {"key": "tracelake.namespace", "value": {"stringValue": NAMESPACE}}]},
        "scopeSpans": [{"spans": [
            {"traceId": trace_hex(1), "spanId": span_hex(1), "name": "deep",
             "startTimeUnixNano": T0.to_string(), "endTimeUnixNano": (T0 + MS).to_string(),
             "attributes": [
                {"key": "deep", "value": otlp_json_value(&deep_array_attributes()["deep"])},
                {"key": "mixed", "value": otlp_json_value(&deep_array_attributes()["mixed"])}]},
            {"traceId": trace_hex(2), "spanId": span_hex(1), "name": "plain",
             "startTimeUnixNano": T0.to_string(), "endTimeUnixNano": (T0 + MS).to_string(),
             "attributes": [{"key": "user.id", "value": {"stringValue": "u-1"}}]}
        ]}]
    }]});
    let reply = post(
        &app,
        json_body.to_string().into_bytes(),
        &[("content-type", JSON)],
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.json(), json!({}));
    assert_compacts_and_filters(&app, &trace_hex(1)).await;
}

/// A JSON value as an OTLP/JSON `AnyValue`.
fn otlp_json_value(value: &Value) -> Value {
    match value {
        Value::Array(items) => {
            json!({"arrayValue": {"values": items.iter().map(otlp_json_value).collect::<Vec<_>>()}})
        }
        Value::Object(map) => json!({"kvlistValue": {"values": map
            .iter()
            .map(|(key, value)| json!({"key": key, "value": otlp_json_value(value)}))
            .collect::<Vec<_>>()}}),
        Value::String(text) => json!({"stringValue": text}),
        other => json!({"intValue": other.to_string()}),
    }
}

#[tokio::test]
async fn deep_arrays_from_post_v1_spans_compact_and_stay_filterable_around_them() {
    let app = app().await;
    let span = |trace_id: &str, attributes: Value| {
        json!({
            "tenant_id": TENANT, "namespace": NAMESPACE, "trace_id": trace_id,
            "span_id": "s", "parent_span_id": null, "span_type": "llm", "name": "n",
            "start_time": "2026-11-25T12:00:00Z", "end_time": null, "status": "ok",
            "attributes": attributes, "input": null, "output": null, "tokens": null,
            "cost_usd": null, "model": null, "provider": null, "error": null
        })
    };
    let body = json!({"spans": [
        span("deep-trace", deep_array_attributes()),
        span(&trace_hex(2), json!({"user": {"id": "u-1"}})),
    ]});
    let (status, answer) = call(&app, "POST", "/v1/spans", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_compacts_and_filters(&app, "deep-trace").await;
}

// ---------------------------------------------------------------- trees

/// A tree whose spans arrive in two batches, children first, with a child
/// that starts before its parent and a grandchild before both:
/// root(1) → child(2) → grandchild(3), root → late(4).
fn scrambled_tree() -> (ExportTraceServiceRequest, ExportTraceServiceRequest) {
    let grandchild = span(5, 3, Some(2), 50, 60);
    let child = span(5, 2, Some(1), 40, 900);
    let late = span(5, 4, Some(1), 950, 990);
    let root = named(
        span(5, 1, None, 100, 1000),
        "root",
        SpanKind::Server,
        vec![],
    );
    (request(vec![late, grandchild, child]), request(vec![root]))
}

async fn assert_tree(app: &axum::Router) {
    let spans = spans_by_id(app, 5).await;
    let parent = |id: u8| spans[&span_hex(id)]["parent_span_id"].clone();
    assert_eq!(parent(1), Value::Null);
    assert_eq!(parent(2), span_hex(1));
    assert_eq!(parent(3), span_hex(2));
    assert_eq!(parent(4), span_hex(1));

    let found = search(app, json!({})).await;
    let trace = &found["traces"][0];
    assert_eq!(trace["span_count"], 4);
    assert_eq!(trace["root"]["span_id"], span_hex(1));
    assert_eq!(trace["root"]["name"], "root");
    assert_eq!(
        trace["start_time"], "2026-11-25T12:00:00.040Z",
        "the earliest span, not the root"
    );
}

#[tokio::test]
async fn spans_out_of_order_still_form_their_tree_hot_and_compacted() {
    let app = app().await;
    let (children, root) = scrambled_tree();
    export(&app, &children).await;
    let found = search(&app, json!({})).await;
    assert_eq!(
        found["traces"][0]["span_count"], 3,
        "a tree without its root yet"
    );
    export(&app, &root).await;
    assert_tree(&app).await;

    compact(&app).await;
    assert_tree(&app).await;
}

#[tokio::test]
async fn a_root_compacted_before_its_children_arrive_still_heads_the_tree() {
    let app = app().await;
    let (children, root) = scrambled_tree();
    export(&app, &root).await;
    compact(&app).await;
    export(&app, &children).await;
    assert_tree(&app).await;
}

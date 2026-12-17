//! The spans a plan writes.
//!
//! Every span is generated in the form the server must return it in (its
//! *expected stored form*). A span of the JSON family is posted to
//! `POST /v1/spans` exactly as generated. A span of the OTLP family is built
//! inside the subset that the OTLP mapping of `docs/otlp.md` can produce, and
//! `crate::otlp` derives the export request from it, so the harness knows
//! what the server must store without calling the server's mapping code.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tracelake_core::{EvalScore, Span, SpanStatus, SpanType, TokenUsage};

use crate::rng::{Rng, hash_text};

/// Start of the time line the spans live on: 2026-01-01T00:00:00Z.
pub const BASE_TIME_NS: i64 = 1_767_225_600 * NS_PER_SEC;

/// Nanoseconds in a second.
pub const NS_PER_SEC: i64 = 1_000_000_000;

/// Each trace owns one slot of this length on the time line; trace number
/// `n` starts at `BASE_TIME_NS + n * TRACE_SLOT_NS`. Retention cutoffs fall
/// between slots, so older traces expire first unless a late span moved
/// them.
pub const TRACE_SLOT_NS: i64 = 10 * NS_PER_SEC;

/// Span starts are spread over this part of the trace's slot.
const SPAN_SPREAD_NS: u64 = 8 * NS_PER_SEC as u64;

/// Longest span duration generated.
const MAX_DURATION_NS: u64 = 4 * NS_PER_SEC as u64;

/// Size range of the occasional large payload, in bytes.
const LARGE_PAYLOAD_BYTES: (u64, u64) = (8_000, 40_000);

/// One (tenant, namespace) a plan writes to.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Namespace {
    pub tenant_id: String,
    pub namespace: String,
}

impl Namespace {
    /// `tenant/namespace`, as in the API's paths.
    pub fn path(&self) -> String {
        format!("{}/{}", self.tenant_id, self.namespace)
    }
}

/// Which write route a span belongs to. A span keeps its family for every
/// later version, because an OTLP export cannot express every JSON span.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Family {
    /// `POST /v1/spans`.
    Json,
    /// `POST /otlp/v1/traces`.
    Otlp,
}

/// Where a new span goes.
#[derive(Debug, Clone, Copy)]
pub struct Seat<'a> {
    pub namespace: &'a Namespace,
    pub trace_id: &'a str,
    pub trace_no: u32,
    pub span_no: u32,
    pub start_ns: i64,
}

/// The id of trace number `trace_no` (from 1) of a run: 32 hex digits, so
/// that the same trace can be written through both routes. The run's seed
/// comes first, the namespace index and the trace number last, which keeps
/// ids readable in a report.
pub fn trace_id(seed: u64, namespace_index: usize, trace_no: u32) -> String {
    format!("{seed:016x}{namespace_index:08x}{trace_no:08x}")
}

/// The id of span number `span_no` (from 1) of a trace: 16 hex digits.
pub fn span_id(trace_no: u32, span_no: u32) -> String {
    format!("{trace_no:08x}{span_no:08x}")
}

/// A start time inside the slot of trace `trace_no`.
pub fn start_in_slot(rng: &mut Rng, trace_no: u32) -> i64 {
    BASE_TIME_NS + i64::from(trace_no) * TRACE_SLOT_NS + rng.below(SPAN_SPREAD_NS) as i64
}

const NAMES: &[&str] = &[
    "plan",
    "retrieve",
    "call-llm",
    "search-tool",
    "rerank",
    "summarize",
    "route",
    "judge",
];
const MODELS: &[&str] = &["gpt-4o", "claude-3-5-sonnet", "gemini-1.5-pro"];
/// The random stream that gives a revision its status and model.
const REVISION_STREAM: u64 = 0x7265_7669_7369_6f6e;
const PROVIDERS: &[&str] = &["openai", "anthropic", "google"];
const TAGS: &[&str] = &["prod", "canary", "vip", "batch", "replay"];
const SCORE_NAMES: &[&str] = &["quality", "relevance", "safety"];
const ENVS: &[&str] = &["prod", "staging", "dev"];
const WORDS: &[&str] = &[
    "refund", "policy", "order", "invoice", "shipment", "delayed", "customer", "asked", "about",
    "the", "status", "of", "an", "upgrade", "timeout", "retry", "answer", "summary",
];
const ERRORS: &[&str] = &[
    "timeout after 30s",
    "rate limited by provider",
    "tool returned malformed JSON",
    "context window exceeded",
];

fn sentence(rng: &mut Rng) -> String {
    let words = rng.range(3, 12);
    let mut text = String::new();
    for index in 0..words {
        if index > 0 {
            text.push(' ');
        }
        text.push_str(rng.pick(WORDS));
    }
    text
}

fn large_text(rng: &mut Rng) -> String {
    let target = rng.range(LARGE_PAYLOAD_BYTES.0, LARGE_PAYLOAD_BYTES.1) as usize;
    let mut text = String::with_capacity(target + 16);
    while text.len() < target {
        text.push_str(rng.pick(WORDS));
        text.push(' ');
    }
    text
}

fn time(ns: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_nanos(ns)
}

fn parent(rng: &mut Rng, seat: &Seat<'_>) -> Option<String> {
    (seat.span_no > 1).then(|| {
        span_id(
            seat.trace_no,
            rng.range(1, u64::from(seat.span_no) - 1) as u32,
        )
    })
}

fn tokens(rng: &mut Rng) -> Option<TokenUsage> {
    rng.chance(50).then(|| {
        let prompt = rng.range(1, 4000) as u32;
        let completion = rng.range(0, 2000) as u32;
        TokenUsage {
            prompt,
            completion,
            total: prompt + completion,
        }
    })
}

/// A cost with four decimals, which JSON text carries exactly.
fn cost(rng: &mut Rng) -> f64 {
    rng.range(1, 50_000) as f64 / 10_000.0
}

fn tags(rng: &mut Rng) -> Vec<String> {
    let count = rng.weighted(&[50, 30, 15, 5]);
    (0..count).map(|_| (*rng.pick(TAGS)).to_string()).collect()
}

fn scores(rng: &mut Rng) -> Vec<EvalScore> {
    let count = rng.weighted(&[60, 30, 10]);
    SCORE_NAMES
        .iter()
        .take(count)
        .map(|name| EvalScore {
            name: (*name).to_string(),
            value: rng.range(0, 100) as f64 / 100.0,
        })
        .collect()
}

/// A new span of the JSON family: any shape `POST /v1/spans` accepts.
pub fn json_span(rng: &mut Rng, seat: &Seat<'_>) -> Span {
    let status = match rng.weighted(&[75, 15, 10]) {
        0 => SpanStatus::Ok,
        1 => SpanStatus::Error,
        _ => SpanStatus::Timeout,
    };
    let span_type = match rng.index(8) {
        0 => SpanType::Llm,
        1 => SpanType::Tool,
        2 => SpanType::Retriever,
        3 => SpanType::Agent,
        4 => SpanType::Chain,
        5 => SpanType::Eval,
        6 => SpanType::System,
        _ => SpanType::Custom("workflow_step".to_string()),
    };
    let end_time =
        (!rng.chance(20)).then(|| time(seat.start_ns + rng.range(1, MAX_DURATION_NS) as i64));
    Span {
        tenant_id: seat.namespace.tenant_id.clone(),
        namespace: seat.namespace.namespace.clone(),
        trace_id: seat.trace_id.to_string(),
        span_id: span_id(seat.trace_no, seat.span_no),
        parent_span_id: parent(rng, seat),
        span_type,
        name: format!("{} {}", rng.pick(NAMES), seat.span_no),
        start_time: time(seat.start_ns),
        end_time,
        error: (status == SpanStatus::Error).then(|| (*rng.pick(ERRORS)).to_string()),
        status,
        attributes: json_attributes(rng, seat),
        input: json_payload(rng),
        output: json_payload(rng),
        tokens: tokens(rng),
        cost_usd: rng.chance(50).then(|| cost(rng)),
        model: rng.chance(60).then(|| (*rng.pick(MODELS)).to_string()),
        provider: rng.chance(50).then(|| (*rng.pick(PROVIDERS)).to_string()),
        tags: tags(rng),
        scores: scores(rng),
    }
}

fn json_attributes(rng: &mut Rng, seat: &Seat<'_>) -> Value {
    if rng.chance(20) {
        return Value::Null;
    }
    let mut attributes = Map::new();
    attributes.insert("env".to_string(), json!(rng.pick(ENVS)));
    attributes.insert("user_id".to_string(), json!(format!("u{}", rng.below(50))));
    attributes.insert("step".to_string(), json!(seat.span_no));
    if rng.chance(40) {
        attributes.insert("flags".to_string(), json!([rng.pick(TAGS), rng.pick(TAGS)]));
    }
    if rng.chance(40) {
        attributes.insert(
            "nested".to_string(),
            json!({"depth": {"leaf": rng.below(1000), "label": rng.pick(WORDS)}}),
        );
    }
    Value::Object(attributes)
}

fn json_payload(rng: &mut Rng) -> Option<Value> {
    match rng.weighted(&[25, 25, 25, 20, 5]) {
        0 => None,
        1 => Some(json!(sentence(rng))),
        2 => Some(json!({"prompt": sentence(rng), "n": rng.below(10)})),
        3 => Some(json!([{"role": "user", "content": sentence(rng)}])),
        _ => Some(json!(large_text(rng))),
    }
}

/// The span kinds of OTLP, by their number, as `attributes.otel.span_kind`
/// names them.
pub const OTLP_KIND_NAMES: [&str; 6] = [
    "unspecified",
    "internal",
    "server",
    "client",
    "producer",
    "consumer",
];

/// The `gen_ai.operation.name` values that decide a span type.
pub const OTLP_OPERATIONS: [(&str, SpanType); 5] = [
    ("chat", SpanType::Llm),
    ("text_completion", SpanType::Llm),
    ("execute_tool", SpanType::Tool),
    ("embeddings", SpanType::Retriever),
    ("invoke_agent", SpanType::Agent),
];

/// The span type an OTLP span kind gives when nothing else names one.
pub fn otlp_kind_type(kind: usize) -> SpanType {
    if kind >= 2 {
        SpanType::System
    } else {
        SpanType::Chain
    }
}

/// A new span of the OTLP family, in the form the mapping stores it:
/// `attributes` always holds `resource` and `otel`, the span has an end
/// time, its status is `ok` or `error`, and ids are lower-case hex.
pub fn otlp_span(rng: &mut Rng, seat: &Seat<'_>) -> Span {
    let kind = rng.index(OTLP_KIND_NAMES.len());
    let (span_type, operation) = match rng.weighted(&[45, 25, 30]) {
        0 => {
            let (operation, span_type) = rng.pick(&OTLP_OPERATIONS).clone();
            (span_type, Some(operation))
        }
        1 => (otlp_named_type(rng), None),
        _ => (otlp_kind_type(kind), None),
    };
    let failed = rng.chance(20);
    Span {
        tenant_id: seat.namespace.tenant_id.clone(),
        namespace: seat.namespace.namespace.clone(),
        trace_id: seat.trace_id.to_string(),
        span_id: span_id(seat.trace_no, seat.span_no),
        parent_span_id: parent(rng, seat),
        span_type,
        name: format!("{} {}", rng.pick(NAMES), seat.span_no),
        start_time: time(seat.start_ns),
        end_time: Some(time(seat.start_ns + rng.range(0, MAX_DURATION_NS) as i64)),
        status: if failed {
            SpanStatus::Error
        } else {
            SpanStatus::Ok
        },
        error: (failed && rng.chance(80)).then(|| (*rng.pick(ERRORS)).to_string()),
        attributes: otlp_attributes(rng, seat, kind, operation),
        input: otlp_payload(rng),
        output: otlp_payload(rng),
        tokens: tokens(rng),
        cost_usd: rng.chance(50).then(|| cost(rng)),
        model: rng.chance(60).then(|| (*rng.pick(MODELS)).to_string()),
        provider: rng.chance(50).then(|| (*rng.pick(PROVIDERS)).to_string()),
        tags: tags(rng),
        scores: scores(rng),
    }
}

/// A span type sent as `tracelake.span_type`.
fn otlp_named_type(rng: &mut Rng) -> SpanType {
    match rng.index(8) {
        0 => SpanType::Llm,
        1 => SpanType::Tool,
        2 => SpanType::Retriever,
        3 => SpanType::Agent,
        4 => SpanType::Chain,
        5 => SpanType::Eval,
        6 => SpanType::System,
        _ => SpanType::Custom("planner".to_string()),
    }
}

fn otlp_attributes(rng: &mut Rng, seat: &Seat<'_>, kind: usize, operation: Option<&str>) -> Value {
    let mut chaos = Map::new();
    chaos.insert("seq".to_string(), json!(seat.span_no));
    chaos.insert("note".to_string(), json!(rng.pick(WORDS)));
    if rng.chance(40) {
        chaos.insert("ratio".to_string(), json!(rng.range(0, 400) as f64 / 100.0));
    }
    if rng.chance(40) {
        chaos.insert("cached".to_string(), json!(rng.chance(50)));
    }
    if rng.chance(30) {
        chaos.insert("list".to_string(), json!([rng.pick(TAGS), rng.pick(TAGS)]));
    }

    let mut otel = Map::new();
    otel.insert("span_kind".to_string(), json!(OTLP_KIND_NAMES[kind]));
    if rng.chance(60) {
        otel.insert(
            "scope".to_string(),
            json!({"name": "chaos-harness", "version": "1.0"}),
        );
    }

    let mut attributes = Map::new();
    attributes.insert("chaos".to_string(), Value::Object(chaos));
    if let Some(operation) = operation {
        attributes.insert(
            "gen_ai".to_string(),
            json!({"operation": {"name": operation}}),
        );
    }
    attributes.insert(
        "resource".to_string(),
        json!({
            "service": {"name": "chaos-agent"},
            "tracelake": {
                "tenant": seat.namespace.tenant_id,
                "namespace": seat.namespace.namespace,
            },
        }),
    );
    attributes.insert("otel".to_string(), Value::Object(otel));
    Value::Object(attributes)
}

/// A message payload the mapping can return: text that is not JSON, or a
/// JSON array of messages (sent as the JSON text of the array).
fn otlp_payload(rng: &mut Rng) -> Option<Value> {
    match rng.weighted(&[30, 30, 35, 5]) {
        0 => None,
        1 => Some(json!(sentence(rng))),
        2 => Some(json!([
            {"role": "user", "parts": [{"type": "text", "content": sentence(rng)}]}
        ])),
        _ => Some(json!(large_text(rng))),
    }
}

/// A new version of a stored span: the same ids and start time, so it
/// replaces the stored copy under the same storage key, with another name,
/// output, cost, status, error message and model, and a revision number in
/// its attributes. Search and aggregation group by status and model, so a
/// server that shows or counts an old version is caught by them too.
pub fn revised(rng: &mut Rng, span: &Span, family: Family, revision: u32) -> Span {
    let mut next = span.clone();
    next.name = format!("{} r{revision}", rng.pick(NAMES));
    next.cost_usd = Some(cost(rng));
    // The status and the model come from a stream of their own, seeded by
    // the span's ids and the revision. They were added to revisions later,
    // and this way every seed kept the steps, kills and delays it had.
    let ids = hash_text(&span.trace_id) ^ hash_text(&span.span_id).rotate_left(32);
    let mut own = Rng::derive(ids, REVISION_STREAM, u64::from(revision));
    next.status = match (family, own.index(3)) {
        (_, 0) => SpanStatus::Ok,
        // The OTLP mapping knows no timeout.
        (Family::Json, 1) => SpanStatus::Timeout,
        _ => SpanStatus::Error,
    };
    next.error = (next.status == SpanStatus::Error).then(|| (*own.pick(ERRORS)).to_string());
    next.model = own.chance(70).then(|| (*own.pick(MODELS)).to_string());
    match family {
        Family::Json => {
            next.output = Some(json!({"text": sentence(rng), "revision": revision}));
            let mut attributes = match next.attributes {
                Value::Object(map) => map,
                _ => Map::new(),
            };
            attributes.insert("revision".to_string(), json!(revision));
            next.attributes = Value::Object(attributes);
        }
        Family::Otlp => {
            next.output = Some(json!(sentence(rng)));
            if let Some(chaos) = next
                .attributes
                .get_mut("chaos")
                .and_then(Value::as_object_mut)
            {
                chaos.insert("revision".to_string(), json!(revision));
            }
        }
    }
    next
}

#[cfg(test)]
mod tests {
    use super::*;

    fn namespace() -> Namespace {
        Namespace {
            tenant_id: "chaos".to_string(),
            namespace: "alpha".to_string(),
        }
    }

    fn seat<'a>(namespace: &'a Namespace, trace_id: &'a str, span_no: u32) -> Seat<'a> {
        Seat {
            namespace,
            trace_id,
            trace_no: 3,
            span_no,
            start_ns: BASE_TIME_NS + 3 * TRACE_SLOT_NS + 17,
        }
    }

    #[test]
    fn ids_are_hex_of_the_length_otlp_requires() {
        let trace = trace_id(0, 0, 1);
        assert_eq!(trace.len(), 32);
        assert!(trace.bytes().any(|byte| byte != b'0'), "never all zero");
        assert_eq!(span_id(3, 7), "0000000300000007");
    }

    #[test]
    fn the_base_time_is_the_first_of_january_2026() {
        assert_eq!(time(BASE_TIME_NS).to_rfc3339(), "2026-01-01T00:00:00+00:00");
    }

    #[test]
    fn spans_survive_the_json_round_trip_unchanged() {
        let namespace = namespace();
        let trace = trace_id(9, 0, 3);
        let mut rng = Rng::new(5);
        for span_no in 1..200 {
            for span in [
                json_span(&mut rng, &seat(&namespace, &trace, span_no)),
                otlp_span(&mut rng, &seat(&namespace, &trace, span_no)),
            ] {
                let text = serde_json::to_string(&span).expect("span serializes");
                let back: Span = serde_json::from_str(&text).expect("span parses");
                assert_eq!(back, span);
            }
        }
    }

    #[test]
    fn a_revision_keeps_the_storage_key_and_changes_the_grouped_fields() {
        let namespace = namespace();
        let trace = trace_id(9, 0, 3);
        let mut rng = Rng::new(6);
        for (family, span) in [
            (
                Family::Json,
                json_span(&mut rng, &seat(&namespace, &trace, 2)),
            ),
            (
                Family::Otlp,
                otlp_span(&mut rng, &seat(&namespace, &trace, 2)),
            ),
        ] {
            let next = revised(&mut rng, &span, family, 1);
            assert_ne!(next, span);
            assert_eq!(next.span_id, span.span_id);
            assert_eq!(next.start_time, span.start_time);
            // Over a few revisions the status and the model take other
            // values, and an error message goes with the status error only.
            let revisions: Vec<Span> = (1..40)
                .map(|revision| revised(&mut rng, &span, family, revision))
                .collect();
            assert!(revisions.iter().any(|next| next.status != span.status));
            assert!(revisions.iter().any(|next| next.model != span.model));
            assert!(
                revisions
                    .iter()
                    .all(|next| next.error.is_some() == (next.status == SpanStatus::Error))
            );
            let timeouts = revisions
                .iter()
                .filter(|next| next.status == SpanStatus::Timeout)
                .count();
            assert_eq!(timeouts > 0, family == Family::Json);
        }
    }

    #[test]
    fn the_first_span_of_a_trace_is_a_root() {
        let namespace = namespace();
        let trace = trace_id(9, 0, 3);
        let mut rng = Rng::new(7);
        assert!(
            json_span(&mut rng, &seat(&namespace, &trace, 1))
                .parent_span_id
                .is_none()
        );
        let child = otlp_span(&mut rng, &seat(&namespace, &trace, 4));
        assert!(child.parent_span_id.is_some());
    }
}

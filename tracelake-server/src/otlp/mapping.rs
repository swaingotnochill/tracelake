//! Mapping of one OTLP span to a TraceLake span. See `docs/otlp.md`.

use chrono::{DateTime, SecondsFormat, Utc};
use opentelemetry_proto::tonic::common::v1::{InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link, SpanKind};
use opentelemetry_proto::tonic::trace::v1::status::StatusCode;
use serde_json::{Map, Value, json};
use std::fmt::Write;
use tracelake_core::{EvalScore, Span, SpanStatus, SpanType, TokenUsage, encode_span_storage_key};

use super::attributes::{Cut, MAX_VALUE_DEPTH, Truncated, capped_pairs, json_depth, nest};

/// Length of an OTLP trace id.
const TRACE_ID_BYTES: usize = 16;
/// Length of an OTLP span id.
const SPAN_ID_BYTES: usize = 8;

/// First key segments a span attribute may not nest under, because
/// `attributes.resource` and `attributes.otel` are filled by the mapping.
const RESERVED_ROOTS: &[&str] = &["resource", "otel"];

/// Prefix of the score attributes: `tracelake.score.<name>`.
const SCORE_PREFIX: &str = "tracelake.score.";

/// Name of the span event that records an exception.
const EXCEPTION_EVENT: &str = "exception";

/// Where the spans of one `ResourceSpans` are stored, and its attributes.
pub struct ResourceContext {
    pub tenant_id: String,
    pub namespace: String,
    /// The resource attributes, nested, for `attributes.resource`.
    attributes: Map<String, Value>,
    /// Resource attribute values that were cut to 1 MiB.
    truncated: Vec<Truncated>,
}

impl ResourceContext {
    /// Converts the resource attributes once for all the resource's spans.
    pub fn new(tenant_id: String, namespace: String, attributes: &[KeyValue]) -> Self {
        let mut truncated = Vec::new();
        let pairs = capped_pairs(attributes, "resource.", &mut truncated);
        Self {
            tenant_id,
            namespace,
            attributes: nest(pairs, &[]),
            truncated,
        }
    }
}

/// A span that was not stored, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    /// Hex of the trace id bytes as received, whatever their length.
    pub trace_id: String,
    /// Hex of the span id bytes as received.
    pub span_id: String,
    pub reason: String,
}

impl Rejection {
    /// A rejection of `span` for `reason`.
    pub fn of(span: &OtlpSpan, reason: impl Into<String>) -> Self {
        Self {
            trace_id: hex(&span.trace_id),
            span_id: hex(&span.span_id),
            reason: reason.into(),
        }
    }
}

/// Maps one OTLP span, or says why it cannot be stored.
pub fn map_span(
    resource: &ResourceContext,
    scope: Option<&InstrumentationScope>,
    span: &OtlpSpan,
) -> Result<Span, Rejection> {
    map_valid_span(resource, scope, span).map_err(|reason| Rejection::of(span, reason))
}

fn map_valid_span(
    resource: &ResourceContext,
    scope: Option<&InstrumentationScope>,
    span: &OtlpSpan,
) -> Result<Span, String> {
    let trace_id = required_id(&span.trace_id, TRACE_ID_BYTES, "trace_id")?;
    let span_id = required_id(&span.span_id, SPAN_ID_BYTES, "span_id")?;
    let parent_span_id = parent_id(&span.parent_span_id)?;
    let (start_time, end_time) = span_times(span.start_time_unix_nano, span.end_time_unix_nano)?;

    let mut truncated = resource.truncated.clone();
    let mut attributes = Attributes(capped_pairs(&span.attributes, "", &mut truncated));
    let failed = span
        .status
        .as_ref()
        .is_some_and(|status| status.code == StatusCode::Error as i32);

    let mut mapped = Span {
        tenant_id: resource.tenant_id.clone(),
        namespace: resource.namespace.clone(),
        trace_id,
        span_id,
        parent_span_id,
        span_type: span_type(&mut attributes, span.kind),
        name: span.name.clone(),
        start_time,
        end_time: Some(end_time),
        status: if failed {
            SpanStatus::Error
        } else {
            SpanStatus::Ok
        },
        error: if failed { error_message(span) } else { None },
        model: attributes.take_if("gen_ai.request.model", string_value),
        provider: provider(&mut attributes),
        tokens: tokens(&mut attributes),
        input: attributes.take_if("gen_ai.input.messages", message_value),
        output: attributes.take_if("gen_ai.output.messages", message_value),
        cost_usd: attributes.take_if("tracelake.cost_usd", number_value),
        scores: scores(&mut attributes),
        tags: attributes
            .take_if("tracelake.tags", tags_value)
            .unwrap_or_default(),
        attributes: Value::Null,
    };
    mapped.attributes = span_attributes(attributes, resource, scope, span, truncated);
    encode_span_storage_key(&mapped).map_err(|error| error.to_string())?;
    Ok(mapped)
}

/// Lower-case hex of id bytes.
pub fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        // Writing to a String cannot fail.
        let _ = write!(text, "{byte:02x}");
    }
    text
}

fn required_id(bytes: &[u8], length: usize, field: &str) -> Result<String, String> {
    if bytes.len() != length {
        return Err(format!(
            "{field} must be {length} bytes, got {}",
            bytes.len()
        ));
    }
    if bytes.iter().all(|byte| *byte == 0) {
        return Err(format!("{field} is all zero"));
    }
    Ok(hex(bytes))
}

/// An empty or all-zero parent span id means the span is a root.
fn parent_id(bytes: &[u8]) -> Result<Option<String>, String> {
    if bytes.iter().all(|byte| *byte == 0) {
        return Ok(None);
    }
    if bytes.len() != SPAN_ID_BYTES {
        return Err(format!(
            "parent_span_id must be {SPAN_ID_BYTES} bytes, got {}",
            bytes.len()
        ));
    }
    Ok(Some(hex(bytes)))
}

/// A time from unix nanoseconds; TraceLake stores times up to 2262-04-11,
/// the last nanosecond an i64 holds.
fn nanos_time(nanos: u64) -> Option<DateTime<Utc>> {
    i64::try_from(nanos)
        .ok()
        .map(DateTime::from_timestamp_nanos)
}

fn span_times(start: u64, end: u64) -> Result<(DateTime<Utc>, DateTime<Utc>), String> {
    if start == 0 {
        return Err("start time is 0".to_string());
    }
    if end == 0 {
        return Err("end time is 0".to_string());
    }
    if end < start {
        return Err("end time is before start time".to_string());
    }
    match (nanos_time(start), nanos_time(end)) {
        (Some(start), Some(end)) => Ok((start, end)),
        _ => Err("time is after 2262-04-11, beyond what TraceLake stores".to_string()),
    }
}

/// The span attributes not yet consumed by a field, in arrival order.
struct Attributes(Vec<(String, Value)>);

impl Attributes {
    /// Removes the last attribute named `key` and returns what `read` makes
    /// of it; leaves it in place when `read` cannot use it.
    fn take_if<T>(&mut self, key: &str, read: impl Fn(&Value) -> Option<T>) -> Option<T> {
        let index = self.0.iter().rposition(|(name, _)| name == key)?;
        let value = read(&self.0[index].1)?;
        self.0.remove(index);
        Some(value)
    }

    fn get(&self, key: &str) -> Option<&Value> {
        self.0
            .iter()
            .rev()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value)
    }
}

fn string_value(value: &Value) -> Option<String> {
    value.as_str().map(str::to_string)
}

/// A finite number, or a string holding one.
fn number_value(value: &Value) -> Option<f64> {
    let number = match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.trim().parse().ok(),
        _ => None,
    }?;
    number.is_finite().then_some(number)
}

fn count_value(value: &Value) -> Option<u32> {
    value.as_u64().and_then(|count| u32::try_from(count).ok())
}

/// A message attribute: a string holding a JSON array or object no deeper
/// than [`MAX_VALUE_DEPTH`] is parsed, any other string is kept as text, and
/// other values are kept as they are.
fn message_value(value: &Value) -> Option<Value> {
    let parsed = match value {
        Value::String(text) => match serde_json::from_str::<Value>(text) {
            Ok(json @ (Value::Array(_) | Value::Object(_)))
                if json_depth(&json) <= MAX_VALUE_DEPTH =>
            {
                json
            }
            _ => value.clone(),
        },
        other => other.clone(),
    };
    Some(parsed)
}

/// Tags from an array of strings or a comma-separated string.
fn tags_value(value: &Value) -> Option<Vec<String>> {
    match value {
        Value::String(text) => Some(
            text.split(',')
                .map(str::trim)
                .filter(|tag| !tag.is_empty())
                .map(str::to_string)
                .collect(),
        ),
        Value::Array(items) => items.iter().map(string_value).collect(),
        _ => None,
    }
}

/// `gen_ai.operation.name`, then `tracelake.span_type`, then the span kind.
/// The operation name stays in the attributes: the type keeps less of it.
fn span_type(attributes: &mut Attributes, kind: i32) -> SpanType {
    let from_operation = attributes
        .get("gen_ai.operation.name")
        .and_then(Value::as_str)
        .and_then(operation_span_type);
    from_operation
        .or_else(|| {
            attributes.take_if("tracelake.span_type", |value| {
                value.as_str().and_then(parse_span_type)
            })
        })
        .unwrap_or_else(|| kind_span_type(kind))
}

fn operation_span_type(operation: &str) -> Option<SpanType> {
    match operation {
        "chat" | "text_completion" => Some(SpanType::Llm),
        "execute_tool" => Some(SpanType::Tool),
        "embeddings" => Some(SpanType::Retriever),
        "invoke_agent" => Some(SpanType::Agent),
        _ => None,
    }
}

/// A TraceLake span type name: `llm` ... `system`, or `custom:<name>`.
fn parse_span_type(name: &str) -> Option<SpanType> {
    match name {
        "llm" => Some(SpanType::Llm),
        "tool" => Some(SpanType::Tool),
        "retriever" => Some(SpanType::Retriever),
        "agent" => Some(SpanType::Agent),
        "chain" => Some(SpanType::Chain),
        "eval" => Some(SpanType::Eval),
        "system" => Some(SpanType::System),
        other => other
            .strip_prefix("custom:")
            .filter(|custom| !custom.is_empty())
            .map(|custom| SpanType::Custom(custom.to_string())),
    }
}

fn kind_span_type(kind: i32) -> SpanType {
    match SpanKind::try_from(kind) {
        Ok(SpanKind::Server | SpanKind::Client | SpanKind::Producer | SpanKind::Consumer) => {
            SpanType::System
        }
        _ => SpanType::Chain,
    }
}

fn kind_name(kind: i32) -> &'static str {
    match SpanKind::try_from(kind) {
        Ok(SpanKind::Internal) => "internal",
        Ok(SpanKind::Server) => "server",
        Ok(SpanKind::Client) => "client",
        Ok(SpanKind::Producer) => "producer",
        Ok(SpanKind::Consumer) => "consumer",
        _ => "unspecified",
    }
}

/// `gen_ai.provider.name`, or the older `gen_ai.system`.
fn provider(attributes: &mut Attributes) -> Option<String> {
    attributes
        .take_if("gen_ai.provider.name", string_value)
        .or_else(|| attributes.take_if("gen_ai.system", string_value))
}

/// Token counts. A missing count is 0; a present one must be an integer from
/// 0 to `u32::MAX`, and so must the total, which TraceLake stores as a
/// `u32` too. Otherwise there are no tokens and both counts stay in the
/// attributes.
fn tokens(attributes: &mut Attributes) -> Option<TokenUsage> {
    const INPUT: &str = "gen_ai.usage.input_tokens";
    const OUTPUT: &str = "gen_ai.usage.output_tokens";
    let prompt = attributes.get(INPUT).map(count_value);
    let completion = attributes.get(OUTPUT).map(count_value);
    if prompt.is_none() && completion.is_none() {
        return None;
    }
    let prompt = prompt.unwrap_or(Some(0))?;
    let completion = completion.unwrap_or(Some(0))?;
    let total = prompt.checked_add(completion)?;
    attributes.take_if(INPUT, count_value);
    attributes.take_if(OUTPUT, count_value);
    Some(TokenUsage {
        prompt,
        completion,
        total,
    })
}

/// Every numeric `tracelake.score.<name>` attribute, in arrival order.
fn scores(attributes: &mut Attributes) -> Vec<EvalScore> {
    let mut scores = Vec::new();
    attributes.0.retain(|(key, value)| {
        let name = key
            .strip_prefix(SCORE_PREFIX)
            .filter(|name| !name.is_empty());
        match (name, number_value(value)) {
            (Some(name), Some(value)) => {
                scores.push(EvalScore {
                    name: name.to_string(),
                    value,
                });
                false
            }
            _ => true,
        }
    });
    scores
}

/// The status message, or else the last exception event's type and message.
fn error_message(span: &OtlpSpan) -> Option<String> {
    if let Some(status) = &span.status
        && !status.message.is_empty()
    {
        return Some(status.message.clone());
    }
    let event = span
        .events
        .iter()
        .rev()
        .find(|event| event.name == EXCEPTION_EVENT)?;
    let kind = event_string(event, "exception.type");
    let message = event_string(event, "exception.message");
    match (kind, message) {
        (Some(kind), Some(message)) => Some(format!("{kind}: {message}")),
        (kind, message) => kind.or(message),
    }
}

fn event_string(event: &Event, key: &str) -> Option<String> {
    event
        .attributes
        .iter()
        .rev()
        .find(|pair| pair.key == key)
        .and_then(|pair| pair.value.as_ref())
        .and_then(|value| match &value.value {
            Some(any_value::Value::StringValue(text)) if !text.is_empty() => Some(text.clone()),
            _ => None,
        })
}

/// The stored attributes: the unconsumed span attributes nested, the
/// resource under `resource`, and everything else OTLP sent under `otel`.
fn span_attributes(
    attributes: Attributes,
    resource: &ResourceContext,
    scope: Option<&InstrumentationScope>,
    span: &OtlpSpan,
    mut truncated: Vec<Truncated>,
) -> Value {
    let mut root = nest(attributes.0, RESERVED_ROOTS);
    if !resource.attributes.is_empty() {
        root.insert(
            "resource".to_string(),
            Value::Object(resource.attributes.clone()),
        );
    }
    let mut otel = otel_object(scope, span, &mut truncated);
    let (mut cut, mut flattened) = (Vec::new(), Vec::new());
    for change in &truncated {
        match change.cut {
            Cut::Size(bytes) => cut.push(json!({"key": change.key, "original_bytes": bytes})),
            Cut::Depth(depth) => flattened.push(json!({"key": change.key, "depth": depth})),
        }
    }
    for (key, list) in [("truncated", cut), ("flattened", flattened)] {
        if !list.is_empty() {
            otel.insert(key.to_string(), Value::Array(list));
        }
    }
    root.insert("otel".to_string(), Value::Object(otel));
    Value::Object(root)
}

fn otel_object(
    scope: Option<&InstrumentationScope>,
    span: &OtlpSpan,
    truncated: &mut Vec<Truncated>,
) -> Map<String, Value> {
    let mut otel = Map::new();
    otel.insert("span_kind".to_string(), json!(kind_name(span.kind)));
    if let Some(scope) = scope.and_then(|scope| scope_json(scope, truncated)) {
        otel.insert("scope".to_string(), scope);
    }
    if !span.trace_state.is_empty() {
        otel.insert("trace_state".to_string(), json!(span.trace_state));
    }
    if !span.events.is_empty() {
        let events = span
            .events
            .iter()
            .enumerate()
            .map(|(index, event)| event_json(index, event, truncated))
            .collect();
        otel.insert("events".to_string(), Value::Array(events));
    }
    if !span.links.is_empty() {
        let links = span
            .links
            .iter()
            .enumerate()
            .map(|(index, link)| link_json(index, link, truncated))
            .collect();
        otel.insert("links".to_string(), Value::Array(links));
    }
    for (key, count) in [
        ("dropped_attributes_count", span.dropped_attributes_count),
        ("dropped_events_count", span.dropped_events_count),
        ("dropped_links_count", span.dropped_links_count),
    ] {
        if count > 0 {
            otel.insert(key.to_string(), json!(count));
        }
    }
    otel
}

/// Adds nested attributes under `attributes` unless there are none.
fn insert_attributes(
    object: &mut Map<String, Value>,
    attributes: &[KeyValue],
    key_prefix: &str,
    truncated: &mut Vec<Truncated>,
) {
    if !attributes.is_empty() {
        let pairs = capped_pairs(attributes, key_prefix, truncated);
        object.insert("attributes".to_string(), Value::Object(nest(pairs, &[])));
    }
}

fn scope_json(scope: &InstrumentationScope, truncated: &mut Vec<Truncated>) -> Option<Value> {
    let mut object = Map::new();
    for (key, text) in [("name", &scope.name), ("version", &scope.version)] {
        if !text.is_empty() {
            object.insert(key.to_string(), json!(text));
        }
    }
    insert_attributes(&mut object, &scope.attributes, "scope.", truncated);
    (!object.is_empty()).then_some(Value::Object(object))
}

fn event_json(index: usize, event: &Event, truncated: &mut Vec<Truncated>) -> Value {
    let mut object = Map::new();
    object.insert("name".to_string(), json!(event.name));
    if let Some(time) = nanos_time(event.time_unix_nano).filter(|_| event.time_unix_nano > 0) {
        object.insert(
            "time".to_string(),
            json!(time.to_rfc3339_opts(SecondsFormat::AutoSi, true)),
        );
    }
    let prefix = format!("events[{index}].");
    insert_attributes(&mut object, &event.attributes, &prefix, truncated);
    if event.dropped_attributes_count > 0 {
        object.insert(
            "dropped_attributes_count".to_string(),
            json!(event.dropped_attributes_count),
        );
    }
    Value::Object(object)
}

fn link_json(index: usize, link: &Link, truncated: &mut Vec<Truncated>) -> Value {
    let mut object = Map::new();
    object.insert("trace_id".to_string(), json!(hex(&link.trace_id)));
    object.insert("span_id".to_string(), json!(hex(&link.span_id)));
    if !link.trace_state.is_empty() {
        object.insert("trace_state".to_string(), json!(link.trace_state));
    }
    let prefix = format!("links[{index}].");
    insert_attributes(&mut object, &link.attributes, &prefix, truncated);
    if link.dropped_attributes_count > 0 {
        object.insert(
            "dropped_attributes_count".to_string(),
            json!(link.dropped_attributes_count),
        );
    }
    Value::Object(object)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::otlp::attributes::MAX_ATTRIBUTE_BYTES as MAX_BYTES;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, ArrayValue};
    use opentelemetry_proto::tonic::trace::v1::Status;

    const TRACE: [u8; 16] = [0xab; 16];
    const SPAN: [u8; 8] = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08];
    const PARENT: [u8; 8] = [0xcd; 8];
    /// 2026-11-25T12:00:00Z in unix nanoseconds.
    const START: u64 = 1_795_608_000_000_000_000;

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

    fn otlp_span(attributes: Vec<KeyValue>) -> OtlpSpan {
        OtlpSpan {
            trace_id: TRACE.to_vec(),
            span_id: SPAN.to_vec(),
            parent_span_id: PARENT.to_vec(),
            name: "call".to_string(),
            kind: SpanKind::Internal as i32,
            start_time_unix_nano: START,
            end_time_unix_nano: START + 1_500_000_123,
            attributes,
            ..OtlpSpan::default()
        }
    }

    fn resource() -> ResourceContext {
        ResourceContext::new(
            "acme".to_string(),
            "support-bot".to_string(),
            &[
                kv("service.name", text("support-bot")),
                kv("deployment.environment", text("prod")),
            ],
        )
    }

    fn map(span: &OtlpSpan) -> Span {
        map_span(&resource(), None, span).expect("span maps")
    }

    fn reason(span: &OtlpSpan) -> String {
        map_span(&resource(), None, span)
            .expect_err("span is rejected")
            .reason
    }

    #[test]
    fn ids_times_and_placement_map() {
        let span = map(&otlp_span(vec![]));

        assert_eq!(span.tenant_id, "acme");
        assert_eq!(span.namespace, "support-bot");
        assert_eq!(span.trace_id, "ab".repeat(16));
        assert_eq!(span.span_id, "0102030405060708");
        assert_eq!(span.parent_span_id, Some("cd".repeat(8)));
        assert_eq!(span.name, "call");
        assert_eq!(span.start_time.timestamp_nanos_opt(), Some(START as i64));
        assert_eq!(
            span.end_time.and_then(|time| time.timestamp_nanos_opt()),
            Some((START + 1_500_000_123) as i64),
            "nanoseconds are kept"
        );
    }

    #[test]
    fn an_empty_or_zero_parent_is_a_root() {
        let mut otlp = otlp_span(vec![]);
        otlp.parent_span_id = Vec::new();
        assert_eq!(map(&otlp).parent_span_id, None);
        otlp.parent_span_id = vec![0; 8];
        assert_eq!(map(&otlp).parent_span_id, None);
    }

    #[test]
    fn invalid_ids_and_times_are_rejected_with_a_reason() {
        type Change = fn(&mut OtlpSpan);
        let rejected_for = |change: Change| {
            let mut otlp = otlp_span(vec![]);
            change(&mut otlp);
            reason(&otlp)
        };
        let cases: [(Change, &str); 9] = [
            (
                |span| span.trace_id = vec![1; 8],
                "trace_id must be 16 bytes, got 8",
            ),
            (|span| span.trace_id = vec![0; 16], "trace_id is all zero"),
            (
                |span| span.span_id = Vec::new(),
                "span_id must be 8 bytes, got 0",
            ),
            (|span| span.span_id = vec![0; 8], "span_id is all zero"),
            (
                |span| span.parent_span_id = vec![1; 4],
                "parent_span_id must be 8 bytes, got 4",
            ),
            (|span| span.start_time_unix_nano = 0, "start time is 0"),
            (|span| span.end_time_unix_nano = 0, "end time is 0"),
            (
                |span| span.end_time_unix_nano = START - 1,
                "end time is before start time",
            ),
            (
                |span| span.end_time_unix_nano = u64::MAX,
                "time is after 2262-04-11, beyond what TraceLake stores",
            ),
        ];
        for (change, expected) in cases {
            assert_eq!(rejected_for(change), expected);
        }
    }

    #[test]
    fn a_rejection_names_the_ids_as_received() {
        let mut otlp = otlp_span(vec![]);
        otlp.trace_id = vec![0xff, 0x01];
        let rejection = map_span(&resource(), None, &otlp).expect_err("rejected");
        assert_eq!(rejection.trace_id, "ff01");
        assert_eq!(rejection.span_id, "0102030405060708");
    }

    #[test]
    fn a_tenant_that_cannot_be_a_key_is_rejected() {
        let context = ResourceContext::new("a/b".to_string(), "ns".to_string(), &[]);
        let rejection = map_span(&context, None, &otlp_span(vec![])).expect_err("rejected");
        assert_eq!(rejection.reason, "tenant_id cannot contain '/'");
    }

    fn with_status(code: StatusCode, message: &str, events: Vec<Event>) -> OtlpSpan {
        OtlpSpan {
            status: Some(Status {
                code: code as i32,
                message: message.to_string(),
            }),
            events,
            ..otlp_span(vec![])
        }
    }

    fn exception(kind: Option<&str>, message: Option<&str>) -> Event {
        let mut attributes = Vec::new();
        if let Some(kind) = kind {
            attributes.push(kv("exception.type", text(kind)));
        }
        if let Some(message) = message {
            attributes.push(kv("exception.message", text(message)));
        }
        Event {
            time_unix_nano: START + 1,
            name: EXCEPTION_EVENT.to_string(),
            attributes,
            dropped_attributes_count: 0,
        }
    }

    #[test]
    fn status_error_maps_to_error_with_the_status_message() {
        let span = map(&with_status(
            StatusCode::Error,
            "rate limited",
            vec![exception(Some("E"), Some("m"))],
        ));
        assert_eq!(span.status, SpanStatus::Error);
        assert_eq!(span.error.as_deref(), Some("rate limited"));
    }

    #[test]
    fn without_a_status_message_the_last_exception_event_gives_the_error() {
        let events = vec![
            exception(Some("First"), Some("old")),
            exception(Some("TimeoutError"), Some("tool took 30 s")),
        ];
        let span = map(&with_status(StatusCode::Error, "", events));
        assert_eq!(span.error.as_deref(), Some("TimeoutError: tool took 30 s"));

        let only_type = map(&with_status(
            StatusCode::Error,
            "",
            vec![exception(Some("E"), None)],
        ));
        assert_eq!(only_type.error.as_deref(), Some("E"));
        let only_message = map(&with_status(
            StatusCode::Error,
            "",
            vec![exception(None, Some("m"))],
        ));
        assert_eq!(only_message.error.as_deref(), Some("m"));
        let neither = map(&with_status(StatusCode::Error, "", vec![]));
        assert_eq!(neither.error, None);
    }

    #[test]
    fn ok_and_unset_statuses_map_to_ok_without_an_error() {
        for code in [StatusCode::Ok, StatusCode::Unset] {
            let span = map(&with_status(
                code,
                "",
                vec![exception(Some("E"), Some("m"))],
            ));
            assert_eq!(span.status, SpanStatus::Ok);
            assert_eq!(span.error, None);
        }
    }

    #[test]
    fn the_operation_name_decides_the_span_type_and_stays_an_attribute() {
        for (operation, expected) in [
            ("chat", SpanType::Llm),
            ("text_completion", SpanType::Llm),
            ("execute_tool", SpanType::Tool),
            ("embeddings", SpanType::Retriever),
            ("invoke_agent", SpanType::Agent),
        ] {
            let span = map(&otlp_span(vec![
                kv("gen_ai.operation.name", text(operation)),
                kv("tracelake.span_type", text("eval")),
            ]));
            assert_eq!(span.span_type, expected, "{operation}");
            assert_eq!(
                span.attributes["gen_ai"]["operation"]["name"],
                json!(operation)
            );
            assert_eq!(
                span.attributes["tracelake"]["span_type"],
                json!("eval"),
                "unused"
            );
        }
    }

    #[test]
    fn tracelake_span_type_comes_next_and_an_invalid_one_falls_through() {
        let span = map(&otlp_span(vec![
            kv("gen_ai.operation.name", text("create_agent")),
            kv("tracelake.span_type", text("custom:planner")),
        ]));
        assert_eq!(span.span_type, SpanType::Custom("planner".to_string()));
        assert!(span.attributes.get("tracelake").is_none(), "consumed");

        let eval = map(&otlp_span(vec![kv("tracelake.span_type", text("eval"))]));
        assert_eq!(eval.span_type, SpanType::Eval);

        let invalid = map(&otlp_span(vec![kv("tracelake.span_type", text("custom:"))]));
        assert_eq!(invalid.span_type, SpanType::Chain, "from the kind");
        assert_eq!(
            invalid.attributes["tracelake"]["span_type"],
            json!("custom:")
        );
    }

    #[test]
    fn the_span_kind_decides_last() {
        for (kind, expected, name) in [
            (SpanKind::Server, SpanType::System, "server"),
            (SpanKind::Client, SpanType::System, "client"),
            (SpanKind::Producer, SpanType::System, "producer"),
            (SpanKind::Consumer, SpanType::System, "consumer"),
            (SpanKind::Internal, SpanType::Chain, "internal"),
            (SpanKind::Unspecified, SpanType::Chain, "unspecified"),
        ] {
            let span = map(&OtlpSpan {
                kind: kind as i32,
                ..otlp_span(vec![])
            });
            assert_eq!(span.span_type, expected, "{name}");
            assert_eq!(span.attributes["otel"]["span_kind"], json!(name));
        }
    }

    #[test]
    fn gen_ai_attributes_fill_model_provider_tokens_input_and_output() {
        let span = map(&otlp_span(vec![
            kv("gen_ai.request.model", text("gpt-4o")),
            kv("gen_ai.provider.name", text("openai")),
            kv("gen_ai.system", text("legacy")),
            kv("gen_ai.usage.input_tokens", int(120)),
            kv("gen_ai.usage.output_tokens", int(30)),
            kv(
                "gen_ai.input.messages",
                text(r#"[{"role":"user","parts":[{"type":"text","content":"hi"}]}]"#),
            ),
            kv("gen_ai.output.messages", text("plain answer")),
            kv("gen_ai.response.id", text("resp-1")),
        ]));
        assert_eq!(span.model.as_deref(), Some("gpt-4o"));
        assert_eq!(span.provider.as_deref(), Some("openai"));
        assert_eq!(
            span.tokens,
            Some(TokenUsage {
                prompt: 120,
                completion: 30,
                total: 150
            })
        );
        assert_eq!(
            span.input,
            Some(json!([{"role": "user", "parts": [{"type": "text", "content": "hi"}]}]))
        );
        assert_eq!(span.output, Some(json!("plain answer")));
        assert_eq!(
            span.attributes["gen_ai"],
            json!({"system": "legacy", "response": {"id": "resp-1"}}),
            "only unconsumed keys remain"
        );
    }

    #[test]
    fn gen_ai_system_is_the_provider_fallback_and_one_token_count_is_enough() {
        let span = map(&otlp_span(vec![
            kv("gen_ai.system", text("anthropic")),
            kv("gen_ai.usage.output_tokens", int(7)),
        ]));
        assert_eq!(span.provider.as_deref(), Some("anthropic"));
        assert_eq!(
            span.tokens,
            Some(TokenUsage {
                prompt: 0,
                completion: 7,
                total: 7
            })
        );
        assert!(span.attributes.get("gen_ai").is_none());
    }

    #[test]
    fn an_unusable_token_count_leaves_tokens_empty_and_both_counts_in_attributes() {
        for (input, output) in [
            (int(-1), int(5)),
            (text("many"), int(5)),
            (int(i64::from(u32::MAX) + 1), int(5)),
            (int(i64::from(u32::MAX)), int(1)),
        ] {
            let span = map(&otlp_span(vec![
                kv("gen_ai.usage.input_tokens", input.clone()),
                kv("gen_ai.usage.output_tokens", output),
            ]));
            assert_eq!(span.tokens, None, "{input:?}");
            let usage = &span.attributes["gen_ai"]["usage"];
            assert!(usage.get("input_tokens").is_some() && usage.get("output_tokens").is_some());
        }
        let largest = map(&otlp_span(vec![
            kv("gen_ai.usage.input_tokens", int(i64::from(u32::MAX) - 1)),
            kv("gen_ai.usage.output_tokens", int(1)),
        ]));
        assert_eq!(largest.tokens.map(|tokens| tokens.total), Some(u32::MAX));
    }

    #[test]
    fn a_json_string_that_is_not_an_array_or_object_stays_text() {
        let span = map(&otlp_span(vec![
            kv("gen_ai.input.messages", text("42")),
            kv("gen_ai.output.messages", text("[unclosed")),
        ]));
        assert_eq!(span.input, Some(json!("42")));
        assert_eq!(span.output, Some(json!("[unclosed")));
    }

    #[test]
    fn cost_scores_and_tags_map() {
        let span = map(&otlp_span(vec![
            kv("tracelake.cost_usd", double(0.0042)),
            kv("tracelake.score.helpfulness", double(0.9)),
            kv("tracelake.score.passed", int(1)),
            kv("tracelake.score.note", text("n/a")),
            kv(
                "tracelake.tags",
                AnyValue {
                    value: Some(any_value::Value::ArrayValue(ArrayValue {
                        values: vec![text("prod"), text("retry")],
                    })),
                },
            ),
        ]));
        assert_eq!(span.cost_usd, Some(0.0042));
        assert_eq!(
            span.scores,
            vec![
                EvalScore {
                    name: "helpfulness".to_string(),
                    value: 0.9
                },
                EvalScore {
                    name: "passed".to_string(),
                    value: 1.0
                },
            ]
        );
        assert_eq!(span.tags, vec!["prod", "retry"]);
        assert_eq!(
            span.attributes["tracelake"],
            json!({"score": {"note": "n/a"}}),
            "a score that is not a number stays"
        );
    }

    #[test]
    fn cost_may_be_a_numeric_string_and_tags_a_comma_separated_string() {
        let span = map(&otlp_span(vec![
            kv("tracelake.cost_usd", text(" 0.25 ")),
            kv("tracelake.tags", text("a, b,,c ")),
        ]));
        assert_eq!(span.cost_usd, Some(0.25));
        assert_eq!(span.tags, vec!["a", "b", "c"]);

        let bad = map(&otlp_span(vec![kv("tracelake.cost_usd", text("cheap"))]));
        assert_eq!(bad.cost_usd, None);
        assert_eq!(bad.attributes["tracelake"]["cost_usd"], json!("cheap"));
    }

    #[test]
    fn everything_else_goes_to_attributes_resource_and_otel() {
        let scope = InstrumentationScope {
            name: "agent-sdk".to_string(),
            version: "1.2.0".to_string(),
            attributes: Vec::new(),
            dropped_attributes_count: 0,
        };
        let otlp = OtlpSpan {
            trace_state: "vendor=1".to_string(),
            events: vec![Event {
                time_unix_nano: START + 5,
                name: "retry".to_string(),
                attributes: vec![kv("retry.attempt", int(2))],
                dropped_attributes_count: 1,
            }],
            links: vec![Link {
                trace_id: vec![0x11; 16],
                span_id: vec![0x22; 8],
                trace_state: String::new(),
                attributes: vec![kv("link.kind", text("follows"))],
                dropped_attributes_count: 0,
                flags: 0,
            }],
            dropped_attributes_count: 3,
            dropped_links_count: 1,
            ..otlp_span(vec![
                kv("http.status_code", int(200)),
                kv("otel.note", text("x")),
            ])
        };
        let span = map_span(&resource(), Some(&scope), &otlp).expect("maps");
        assert_eq!(
            span.attributes,
            json!({
                "http": {"status_code": 200},
                "otel.note": "x",
                "resource": {
                    "service": {"name": "support-bot"},
                    "deployment": {"environment": "prod"}
                },
                "otel": {
                    "span_kind": "internal",
                    "scope": {"name": "agent-sdk", "version": "1.2.0"},
                    "trace_state": "vendor=1",
                    "events": [{
                        "name": "retry",
                        "time": "2026-11-25T12:00:00.000000005Z",
                        "attributes": {"retry": {"attempt": 2}},
                        "dropped_attributes_count": 1
                    }],
                    "links": [{
                        "trace_id": "11".repeat(16),
                        "span_id": "22".repeat(8),
                        "attributes": {"link": {"kind": "follows"}}
                    }],
                    "dropped_attributes_count": 3,
                    "dropped_links_count": 1
                }
            })
        );
    }

    #[test]
    fn values_over_one_mebibyte_are_cut_and_listed() {
        let big = "x".repeat(MAX_BYTES + 10);
        let context = ResourceContext::new(
            "acme".to_string(),
            "ns".to_string(),
            &[kv("host.blob", text(&big))],
        );
        let otlp = OtlpSpan {
            events: vec![Event {
                time_unix_nano: START,
                name: EXCEPTION_EVENT.to_string(),
                attributes: vec![kv("exception.stacktrace", text(&big))],
                dropped_attributes_count: 0,
            }],
            ..otlp_span(vec![kv("gen_ai.input.messages", text(&big))])
        };
        let span = map_span(&context, None, &otlp).expect("maps");

        assert_eq!(
            span.input.as_ref().and_then(Value::as_str).map(str::len),
            Some(MAX_BYTES)
        );
        assert_eq!(
            span.attributes["otel"]["truncated"],
            json!([
                {"key": "resource.host.blob", "original_bytes": MAX_BYTES + 10},
                {"key": "gen_ai.input.messages", "original_bytes": MAX_BYTES + 10},
                {"key": "events[0].exception.stacktrace", "original_bytes": MAX_BYTES + 10},
            ])
        );
    }

    #[test]
    fn deep_values_become_text_and_are_listed() {
        let deep = (0..40).fold("[1]".to_string(), |inner, _| format!("[{inner}]"));
        let nested = (0..40).fold(
            AnyValue {
                value: Some(any_value::Value::IntValue(1)),
            },
            |inner, _| AnyValue {
                value: Some(any_value::Value::ArrayValue(ArrayValue {
                    values: vec![inner],
                })),
            },
        );
        let span = map(&otlp_span(vec![
            kv("gen_ai.input.messages", text(&deep)),
            kv("deep", nested),
        ]));
        assert_eq!(
            span.input,
            Some(json!(deep)),
            "too deep to parse: kept as text"
        );
        let stored = span.attributes["deep"].as_str().expect("JSON text");
        assert!(stored.starts_with("[[[["));
        assert_eq!(
            span.attributes["otel"]["flattened"],
            json!([{"key": "deep", "depth": 40}])
        );
    }

    #[test]
    fn a_mapped_span_survives_the_stored_json_unchanged() {
        // Re-export idempotence compares a mapped span with the stored copy,
        // which went through JSON.
        let span = map(&OtlpSpan {
            events: vec![exception(Some("E"), Some("m"))],
            ..otlp_span(vec![
                kv("tracelake.cost_usd", double(0.1 + 0.2)),
                kv("tracelake.score.q", double(1.0 / 3.0)),
                kv("big", int(i64::MAX)),
                kv("nan", double(f64::NAN)),
                kv("gen_ai.input.messages", text(r#"{"a": 1e300, "b": -0.0}"#)),
            ])
        });
        let stored: Span =
            serde_json::from_slice(&serde_json::to_vec(&span).expect("encodes")).expect("decodes");
        assert_eq!(stored, span);
    }
}

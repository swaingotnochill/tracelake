//! OTLP export requests for spans of the OTLP family.
//!
//! The request is derived from the span the server is expected to store
//! (see `crate::spans::otlp_span`): this module is the inverse of the mapping
//! in `docs/otlp.md`, for the subset of spans the harness generates. It does
//! not call the server's mapping code, so a span that comes back different
//! from its expected form is a real disagreement between the two.

use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span as OtlpSpan, Status};
use prost::Message;
use serde_json::{Map, Value, json};
use std::io::Write;
use thiserror::Error;
use tracelake_core::{Span, SpanStatus, SpanType};

use crate::spans::{OTLP_KIND_NAMES, OTLP_OPERATIONS, otlp_kind_type};

/// `STATUS_CODE_ERROR` of OTLP.
const STATUS_CODE_ERROR: i32 = 2;

/// Attribute roots the mapping fills itself; they are not sent as span
/// attributes.
const MAPPED_ROOTS: [&str; 2] = ["resource", "otel"];

/// A span that is outside the subset this module can express as OTLP. It
/// means the harness generated a span it cannot send: a defect of the
/// harness, never of the server.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("span {trace_id}/{span_id} cannot be sent as OTLP: {reason}")]
pub struct ShapeError {
    pub trace_id: String,
    pub span_id: String,
    pub reason: String,
}

/// How an export request is encoded on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Encoding {
    /// `application/x-protobuf`
    Protobuf,
    /// `application/json` (OTLP/JSON)
    Json,
}

impl Encoding {
    /// The Content-Type of a request in this encoding.
    pub fn content_type(self) -> &'static str {
        match self {
            Encoding::Protobuf => "application/x-protobuf",
            Encoding::Json => "application/json",
        }
    }
}

/// Builds the export request whose spans the server must store exactly as
/// `spans`. Spans are grouped by resource and scope in order of first
/// appearance.
pub fn export_request(spans: &[Span]) -> Result<ExportTraceServiceRequest, ShapeError> {
    let mut groups: Vec<(String, ResourceSpans)> = Vec::new();
    for span in spans {
        let shape = Shape::of(span)?;
        let key = format!("{}\u{1f}{}", shape.resource, shape.scope);
        let index = match groups.iter().position(|(existing, _)| *existing == key) {
            Some(index) => index,
            None => {
                groups.push((key, shape.resource_spans()));
                groups.len() - 1
            }
        };
        let otlp = shape.otlp_span()?;
        if let Some(scope_spans) = groups[index].1.scope_spans.first_mut() {
            scope_spans.spans.push(otlp);
        }
    }
    Ok(ExportTraceServiceRequest {
        resource_spans: groups.into_iter().map(|(_, group)| group).collect(),
    })
}

/// The body of an export request in one encoding, gzipped when asked.
pub fn encode(request: &ExportTraceServiceRequest, encoding: Encoding, gzip: bool) -> Vec<u8> {
    let plain = match encoding {
        Encoding::Protobuf => request.encode_to_vec(),
        Encoding::Json => request_json(request).to_string().into_bytes(),
    };
    if !gzip {
        return plain;
    }
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    // Writing to a Vec cannot fail.
    let _ = encoder.write_all(&plain);
    encoder.finish().unwrap_or(plain)
}

/// The number of spans a 200 response reports as rejected (0 when it has no
/// `partial_success`), or why the body is not an export response.
pub fn rejected_spans(encoding: Encoding, body: &[u8]) -> Result<i64, String> {
    match encoding {
        Encoding::Protobuf => ExportTraceServiceResponse::decode(body)
            .map(|response| {
                response
                    .partial_success
                    .map_or(0, |partial| partial.rejected_spans)
            })
            .map_err(|error| format!("not a protobuf export response: {error}")),
        Encoding::Json => {
            let value: Value = serde_json::from_slice(body)
                .map_err(|error| format!("not a JSON export response: {error}"))?;
            match value.pointer("/partialSuccess/rejectedSpans") {
                None => Ok(0),
                Some(Value::String(text)) => text
                    .parse()
                    .map_err(|_| format!("rejectedSpans is not a number: {text}")),
                Some(other) => other
                    .as_i64()
                    .ok_or_else(|| format!("rejectedSpans is not a number: {other}")),
            }
        }
    }
}

/// What the mapping derives from outside the span attributes: the parts of
/// an expected span that decide its resource, scope, and kind.
struct Shape<'a> {
    span: &'a Span,
    attributes: &'a Map<String, Value>,
    /// JSON text of `attributes.resource`, the group key.
    resource: String,
    /// JSON text of `attributes.otel.scope`, or empty.
    scope: String,
    kind: usize,
}

impl<'a> Shape<'a> {
    fn of(span: &'a Span) -> Result<Self, ShapeError> {
        let attributes = span
            .attributes
            .as_object()
            .ok_or_else(|| shape_error(span, "attributes is not an object"))?;
        let otel = attributes
            .get("otel")
            .and_then(Value::as_object)
            .ok_or_else(|| shape_error(span, "attributes.otel is missing"))?;
        let kind_name = otel.get("span_kind").and_then(Value::as_str);
        let kind = OTLP_KIND_NAMES
            .iter()
            .position(|name| Some(*name) == kind_name)
            .ok_or_else(|| shape_error(span, "attributes.otel.span_kind is not a span kind"))?;
        if otel.keys().any(|key| key != "span_kind" && key != "scope") {
            return Err(shape_error(
                span,
                "attributes.otel holds more than kind and scope",
            ));
        }
        let resource = attributes
            .get("resource")
            .filter(|resource| resource.is_object())
            .ok_or_else(|| shape_error(span, "attributes.resource is missing"))?;
        Ok(Self {
            span,
            attributes,
            resource: resource.to_string(),
            scope: otel.get("scope").map(Value::to_string).unwrap_or_default(),
            kind,
        })
    }

    /// An empty `ResourceSpans` with this span's resource and scope.
    fn resource_spans(&self) -> ResourceSpans {
        let resource = self.attributes.get("resource").cloned().unwrap_or_default();
        let scope = self
            .attributes
            .get("otel")
            .and_then(|otel| otel.get("scope"))
            .map(|scope| InstrumentationScope {
                name: text_at(scope, "name"),
                version: text_at(scope, "version"),
                ..InstrumentationScope::default()
            });
        ResourceSpans {
            resource: Some(Resource {
                attributes: flat_attributes(&resource),
                ..Resource::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope,
                ..ScopeSpans::default()
            }],
            ..ResourceSpans::default()
        }
    }

    fn otlp_span(&self) -> Result<OtlpSpan, ShapeError> {
        let span = self.span;
        let end_time = span
            .end_time
            .ok_or_else(|| shape_error(span, "no end time"))?;
        let status = match span.status {
            SpanStatus::Ok if span.error.is_none() => Status::default(),
            SpanStatus::Error => Status {
                code: STATUS_CODE_ERROR,
                message: span.error.clone().unwrap_or_default(),
            },
            _ => return Err(shape_error(span, "status is not ok or error")),
        };
        Ok(OtlpSpan {
            trace_id: hex_bytes(span, &span.trace_id, 16)?,
            span_id: hex_bytes(span, &span.span_id, 8)?,
            parent_span_id: match &span.parent_span_id {
                Some(parent) => hex_bytes(span, parent, 8)?,
                None => Vec::new(),
            },
            name: span.name.clone(),
            kind: self.kind as i32,
            start_time_unix_nano: unix_nanos(span, span.start_time)?,
            end_time_unix_nano: unix_nanos(span, end_time)?,
            attributes: self.span_attributes()?,
            status: Some(status),
            ..OtlpSpan::default()
        })
    }

    /// The span attributes: the plain ones flattened to dotted keys, then
    /// the ones the mapping turns into span fields.
    fn span_attributes(&self) -> Result<Vec<KeyValue>, ShapeError> {
        let plain: Map<String, Value> = self
            .attributes
            .iter()
            .filter(|(key, _)| !MAPPED_ROOTS.contains(&key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let mut pairs = flat_attributes(&Value::Object(plain));
        pairs.extend(self.type_attribute()?);
        pairs.extend(self.field_attributes()?);
        Ok(pairs)
    }

    /// `tracelake.span_type`, when neither `gen_ai.operation.name` nor the
    /// span kind gives the span its type.
    fn type_attribute(&self) -> Result<Option<KeyValue>, ShapeError> {
        let span = self.span;
        let operation = self
            .attributes
            .get("gen_ai")
            .and_then(|gen_ai| gen_ai.pointer("/operation/name"))
            .and_then(Value::as_str);
        match operation {
            Some(operation) => {
                let decided = OTLP_OPERATIONS
                    .iter()
                    .find(|(name, _)| *name == operation)
                    .map(|(_, span_type)| span_type);
                if decided != Some(&span.span_type) {
                    return Err(shape_error(
                        span,
                        "span type disagrees with the operation name",
                    ));
                }
                Ok(None)
            }
            None if span.span_type != otlp_kind_type(self.kind) => Ok(Some(pair(
                "tracelake.span_type",
                string(&type_name(&span.span_type)),
            ))),
            None => Ok(None),
        }
    }

    /// The attributes the mapping turns into the model, provider, token
    /// counts, payloads, cost, scores, and tags.
    fn field_attributes(&self) -> Result<Vec<KeyValue>, ShapeError> {
        let span = self.span;
        let mut pairs = Vec::new();
        if let Some(model) = &span.model {
            pairs.push(pair("gen_ai.request.model", string(model)));
        }
        if let Some(provider) = &span.provider {
            pairs.push(pair("gen_ai.provider.name", string(provider)));
        }
        if let Some(tokens) = &span.tokens {
            if tokens.prompt.checked_add(tokens.completion) != Some(tokens.total) {
                return Err(shape_error(span, "token total is not prompt + completion"));
            }
            let (input, output) = (i64::from(tokens.prompt), i64::from(tokens.completion));
            pairs.push(pair("gen_ai.usage.input_tokens", int(input)));
            pairs.push(pair("gen_ai.usage.output_tokens", int(output)));
        }
        for (key, payload) in [
            ("gen_ai.input.messages", &span.input),
            ("gen_ai.output.messages", &span.output),
        ] {
            if let Some(payload) = payload {
                pairs.push(pair(key, message(span, payload)?));
            }
        }
        if let Some(cost) = span.cost_usd {
            pairs.push(pair("tracelake.cost_usd", double(cost)));
        }
        for score in &span.scores {
            let key = format!("tracelake.score.{}", score.name);
            pairs.push(pair(&key, double(score.value)));
        }
        if !span.tags.is_empty() {
            let tags = span.tags.iter().map(|tag| string(tag)).collect();
            pairs.push(pair("tracelake.tags", array(tags)));
        }
        Ok(pairs)
    }
}

fn shape_error(span: &Span, reason: &str) -> ShapeError {
    ShapeError {
        trace_id: span.trace_id.clone(),
        span_id: span.span_id.clone(),
        reason: reason.to_string(),
    }
}

fn text_at(value: &Value, key: &str) -> String {
    value
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

/// A message payload as the mapping reads it back: text stays text, an array
/// or object travels as its JSON text and is parsed again by the server.
fn message(span: &Span, payload: &Value) -> Result<AnyValue, ShapeError> {
    match payload {
        Value::String(text) => {
            let parses_as_json = matches!(
                serde_json::from_str::<Value>(text),
                Ok(Value::Array(_) | Value::Object(_))
            );
            if parses_as_json {
                return Err(shape_error(
                    span,
                    "a text payload that the mapping would parse",
                ));
            }
            Ok(string(text))
        }
        Value::Array(_) | Value::Object(_) => Ok(string(&payload.to_string())),
        _ => Err(shape_error(span, "a payload that is neither text nor JSON")),
    }
}

/// The type name `tracelake.span_type` takes.
fn type_name(span_type: &SpanType) -> String {
    match span_type {
        SpanType::Llm => "llm".to_string(),
        SpanType::Tool => "tool".to_string(),
        SpanType::Retriever => "retriever".to_string(),
        SpanType::Agent => "agent".to_string(),
        SpanType::Chain => "chain".to_string(),
        SpanType::Eval => "eval".to_string(),
        SpanType::System => "system".to_string(),
        SpanType::Custom(name) => format!("custom:{name}"),
    }
}

fn hex_bytes(span: &Span, text: &str, length: usize) -> Result<Vec<u8>, ShapeError> {
    let digits = text.as_bytes();
    let valid = digits.len() == length * 2
        && digits
            .iter()
            .all(|digit| digit.is_ascii_digit() || (b'a'..=b'f').contains(digit));
    if !valid {
        return Err(shape_error(
            span,
            "an id is not lower-case hex of the OTLP length",
        ));
    }
    let nibble = |digit: u8| {
        if digit.is_ascii_digit() {
            digit - b'0'
        } else {
            digit - b'a' + 10
        }
    };
    Ok(digits
        .chunks(2)
        .map(|pair| nibble(pair[0]) << 4 | nibble(pair[1]))
        .collect())
}

fn unix_nanos(span: &Span, time: chrono::DateTime<chrono::Utc>) -> Result<u64, ShapeError> {
    time.timestamp_nanos_opt()
        .and_then(|nanos| u64::try_from(nanos).ok())
        .filter(|nanos| *nanos > 0)
        .ok_or_else(|| shape_error(span, "a time OTLP cannot carry"))
}

fn pair(key: &str, value: AnyValue) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(value),
        ..KeyValue::default()
    }
}

fn string(text: &str) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::StringValue(text.to_string())),
    }
}

fn int(number: i64) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::IntValue(number)),
    }
}

fn double(number: f64) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::DoubleValue(number)),
    }
}

fn array(values: Vec<AnyValue>) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::ArrayValue(ArrayValue { values })),
    }
}

/// The attributes whose nesting at the dots gives `object`: every leaf
/// becomes one attribute named by its path. The inverse of the mapping's
/// nesting for objects that hold no empty object.
fn flat_attributes(object: &Value) -> Vec<KeyValue> {
    let mut pairs = Vec::new();
    flatten("", object, &mut pairs);
    pairs
}

fn flatten(prefix: &str, value: &Value, pairs: &mut Vec<KeyValue>) {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                flatten(&path, child, pairs);
            }
        }
        leaf => pairs.push(pair(prefix, any_value(leaf))),
    }
}

/// A JSON value as the OTLP value that the mapping turns back into it.
fn any_value(value: &Value) -> AnyValue {
    let value = match value {
        Value::Null => None,
        Value::Bool(flag) => Some(any_value::Value::BoolValue(*flag)),
        Value::String(text) => Some(any_value::Value::StringValue(text.clone())),
        Value::Number(number) => Some(match number.as_i64() {
            Some(integer) => any_value::Value::IntValue(integer),
            None => any_value::Value::DoubleValue(number.as_f64().unwrap_or_default()),
        }),
        Value::Array(items) => Some(any_value::Value::ArrayValue(ArrayValue {
            values: items.iter().map(any_value).collect(),
        })),
        Value::Object(map) => Some(any_value::Value::KvlistValue(KeyValueList {
            values: map
                .iter()
                .map(|(key, child)| pair(key, any_value(child)))
                .collect(),
        })),
    };
    AnyValue { value }
}

/// The OTLP/JSON form of a request: hex ids, 64-bit integers as strings.
fn request_json(request: &ExportTraceServiceRequest) -> Value {
    let resource_spans: Vec<Value> = request
        .resource_spans
        .iter()
        .map(|resource_spans| {
            let attributes = resource_spans
                .resource
                .as_ref()
                .map(|resource| pairs_json(&resource.attributes))
                .unwrap_or_default();
            let scope_spans: Vec<Value> = resource_spans
                .scope_spans
                .iter()
                .map(scope_spans_json)
                .collect();
            json!({"resource": {"attributes": attributes}, "scopeSpans": scope_spans})
        })
        .collect();
    json!({ "resourceSpans": resource_spans })
}

fn scope_spans_json(scope_spans: &ScopeSpans) -> Value {
    let mut object = Map::new();
    if let Some(scope) = &scope_spans.scope {
        object.insert(
            "scope".to_string(),
            json!({"name": scope.name, "version": scope.version}),
        );
    }
    let spans: Vec<Value> = scope_spans.spans.iter().map(span_json).collect();
    object.insert("spans".to_string(), Value::Array(spans));
    Value::Object(object)
}

fn span_json(span: &OtlpSpan) -> Value {
    let mut object = Map::new();
    object.insert("traceId".to_string(), json!(hex(&span.trace_id)));
    object.insert("spanId".to_string(), json!(hex(&span.span_id)));
    if !span.parent_span_id.is_empty() {
        object.insert("parentSpanId".to_string(), json!(hex(&span.parent_span_id)));
    }
    object.insert("name".to_string(), json!(span.name));
    object.insert("kind".to_string(), json!(span.kind));
    object.insert(
        "startTimeUnixNano".to_string(),
        json!(span.start_time_unix_nano.to_string()),
    );
    object.insert(
        "endTimeUnixNano".to_string(),
        json!(span.end_time_unix_nano.to_string()),
    );
    object.insert(
        "attributes".to_string(),
        Value::Array(pairs_json(&span.attributes)),
    );
    if let Some(status) = &span.status {
        object.insert(
            "status".to_string(),
            json!({"code": status.code, "message": status.message}),
        );
    }
    Value::Object(object)
}

fn pairs_json(pairs: &[KeyValue]) -> Vec<Value> {
    pairs
        .iter()
        .map(|pair| {
            let value = pair.value.as_ref().map(any_value_json).unwrap_or(json!({}));
            json!({"key": pair.key, "value": value})
        })
        .collect()
}

fn any_value_json(value: &AnyValue) -> Value {
    match &value.value {
        Some(any_value::Value::StringValue(text)) => json!({ "stringValue": text }),
        Some(any_value::Value::BoolValue(flag)) => json!({ "boolValue": flag }),
        Some(any_value::Value::IntValue(number)) => json!({"intValue": number.to_string()}),
        Some(any_value::Value::DoubleValue(number)) => json!({ "doubleValue": number }),
        Some(any_value::Value::ArrayValue(array)) => {
            let values: Vec<Value> = array.values.iter().map(any_value_json).collect();
            json!({"arrayValue": {"values": values}})
        }
        Some(any_value::Value::KvlistValue(list)) => {
            json!({"kvlistValue": {"values": pairs_json(&list.values)}})
        }
        _ => json!({}),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::Rng;
    use crate::spans::{BASE_TIME_NS, Namespace, Seat, json_span, otlp_span, trace_id};

    fn namespace() -> Namespace {
        Namespace {
            tenant_id: "chaos".to_string(),
            namespace: "alpha".to_string(),
        }
    }

    fn generated(count: u32) -> Vec<Span> {
        let namespace = namespace();
        let trace = trace_id(1, 0, 2);
        let mut rng = Rng::new(11);
        (1..=count)
            .map(|span_no| {
                let seat = Seat {
                    namespace: &namespace,
                    trace_id: &trace,
                    trace_no: 2,
                    span_no,
                    start_ns: BASE_TIME_NS + i64::from(span_no),
                };
                otlp_span(&mut rng, &seat)
            })
            .collect()
    }

    fn attribute<'a>(span: &'a OtlpSpan, key: &str) -> Option<&'a any_value::Value> {
        span.attributes
            .iter()
            .find(|pair| pair.key == key)
            .and_then(|pair| pair.value.as_ref())
            .and_then(|value| value.value.as_ref())
    }

    #[test]
    fn every_generated_otlp_span_can_be_sent() {
        let spans = generated(300);
        let request = export_request(&spans).expect("generated spans are inside the subset");
        let sent: usize = request
            .resource_spans
            .iter()
            .flat_map(|resource| &resource.scope_spans)
            .map(|scope| scope.spans.len())
            .sum();
        assert_eq!(sent, spans.len());
    }

    #[test]
    fn ids_times_and_fields_are_carried_as_the_mapping_reads_them() {
        let mut span = generated(1).remove(0);
        span.parent_span_id = Some("00000002000000aa".to_string());
        span.model = Some("gpt-4o".to_string());
        span.tokens = Some(tracelake_core::TokenUsage {
            prompt: 7,
            completion: 5,
            total: 12,
        });
        span.tags = vec!["prod".to_string(), "vip".to_string()];
        span.input = Some(json!([{"role": "user"}]));
        let request = export_request(std::slice::from_ref(&span)).expect("request");
        let resource = &request.resource_spans[0];
        let sent = &resource.scope_spans[0].spans[0];

        assert_eq!(hex(&sent.trace_id), span.trace_id);
        assert_eq!(hex(&sent.span_id), span.span_id);
        assert_eq!(hex(&sent.parent_span_id), "00000002000000aa");
        assert_eq!(sent.start_time_unix_nano, (BASE_TIME_NS + 1) as u64);
        assert_eq!(
            attribute(sent, "gen_ai.request.model"),
            Some(&any_value::Value::StringValue("gpt-4o".to_string()))
        );
        assert_eq!(
            attribute(sent, "gen_ai.usage.input_tokens"),
            Some(&any_value::Value::IntValue(7))
        );
        assert_eq!(
            attribute(sent, "gen_ai.input.messages"),
            Some(&any_value::Value::StringValue(
                "[{\"role\":\"user\"}]".to_string()
            ))
        );
        assert!(
            attribute(sent, "chaos.seq").is_some(),
            "plain attributes are flattened"
        );
        assert!(attribute(sent, "resource.service.name").is_none());
        let resource_keys: Vec<&str> = resource
            .resource
            .as_ref()
            .expect("resource")
            .attributes
            .iter()
            .map(|pair| pair.key.as_str())
            .collect();
        assert!(resource_keys.contains(&"tracelake.tenant"));
        assert!(resource_keys.contains(&"tracelake.namespace"));
    }

    #[test]
    fn spans_with_different_scopes_go_to_different_groups() {
        let mut spans = generated(2);
        spans[0].attributes["otel"] = json!({"span_kind": "client"});
        spans[1].attributes["otel"] =
            json!({"span_kind": "client", "scope": {"name": "s", "version": "2"}});
        for span in &mut spans {
            span.span_type = SpanType::System;
            if let Some(attributes) = span.attributes.as_object_mut() {
                attributes.remove("gen_ai");
            }
        }
        let request = export_request(&spans).expect("request");
        assert_eq!(request.resource_spans.len(), 2);
        assert!(request.resource_spans[0].scope_spans[0].scope.is_none());
        assert_eq!(
            request.resource_spans[1].scope_spans[0]
                .scope
                .as_ref()
                .map(|scope| scope.name.as_str()),
            Some("s")
        );
    }

    #[test]
    fn a_span_outside_the_subset_is_refused() {
        let namespace = namespace();
        let trace = trace_id(1, 0, 2);
        let seat = Seat {
            namespace: &namespace,
            trace_id: &trace,
            trace_no: 2,
            span_no: 1,
            start_ns: BASE_TIME_NS,
        };
        let mut rng = Rng::new(2);
        let mut json = json_span(&mut rng, &seat);
        json.attributes = Value::Null;
        assert!(export_request(&[json]).is_err());

        let mut timeout = generated(1).remove(0);
        timeout.status = SpanStatus::Timeout;
        assert!(export_request(&[timeout]).is_err());

        let mut parsed_text = generated(1).remove(0);
        parsed_text.output = Some(json!("[1, 2]"));
        assert!(export_request(&[parsed_text]).is_err());
    }

    #[test]
    fn the_json_encoding_writes_hex_ids_and_integers_as_strings() {
        let spans = generated(1);
        let request = export_request(&spans).expect("request");
        let body = encode(&request, Encoding::Json, false);
        let value: Value = serde_json::from_slice(&body).expect("JSON");
        let sent = &value["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(sent["traceId"], json!(spans[0].trace_id));
        assert_eq!(
            sent["startTimeUnixNano"],
            json!((BASE_TIME_NS + 1).to_string())
        );
    }

    #[test]
    fn gzip_bodies_inflate_to_the_plain_body() {
        use std::io::Read;
        let request = export_request(&generated(5)).expect("request");
        let plain = encode(&request, Encoding::Protobuf, false);
        let zipped = encode(&request, Encoding::Protobuf, true);
        let mut inflated = Vec::new();
        flate2::read::GzDecoder::new(&zipped[..])
            .read_to_end(&mut inflated)
            .expect("gzip");
        assert_eq!(inflated, plain);
        assert_eq!(
            ExportTraceServiceRequest::decode(&plain[..]).expect("protobuf"),
            request
        );
    }

    #[test]
    fn rejected_spans_are_read_from_both_encodings() {
        assert_eq!(rejected_spans(Encoding::Json, b"{}"), Ok(0));
        assert_eq!(
            rejected_spans(
                Encoding::Json,
                br#"{"partialSuccess":{"rejectedSpans":"3","errorMessage":"x"}}"#
            ),
            Ok(3)
        );
        assert_eq!(rejected_spans(Encoding::Protobuf, b""), Ok(0));
        let partial = ExportTraceServiceResponse {
            partial_success: Some(
                opentelemetry_proto::tonic::collector::trace::v1::ExportTracePartialSuccess {
                    rejected_spans: 2,
                    error_message: "x".to_string(),
                },
            ),
        };
        assert_eq!(
            rejected_spans(Encoding::Protobuf, &partial.encode_to_vec()),
            Ok(2)
        );
        assert!(rejected_spans(Encoding::Json, b"not json").is_err());
    }
}

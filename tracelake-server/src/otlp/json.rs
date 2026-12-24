//! OTLP/JSON decoding: an `ExportTraceServiceRequest` read as proto3 JSON
//! allows it, with the OTLP exception that trace and span ids are hex.
//!
//! Keys may be lowerCamelCase or the original snake_case; `null` and a
//! missing field both mean the default (an empty list, 0, ""); integers may
//! be numbers or strings; doubles may be numbers or strings, including
//! `"NaN"`, `"Infinity"` and `"-Infinity"`; enums may be integers or their
//! names; bytes are base64. A span whose id is not hex is left out of the
//! request and reported as rejected, like a span with an id of the wrong
//! length; any other value of the wrong type refuses the request.

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link, SpanKind};
use opentelemetry_proto::tonic::trace::v1::status::StatusCode;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status};
use serde_json::{Map, Value};

use super::mapping::Rejection;

type Object = Map<String, Value>;

/// A value that does not fit its field, with the path to it.
type Parsed<T> = Result<T, String>;

/// Most characters of a malformed id quoted in a rejection.
const MAX_QUOTED_ID_CHARS: usize = 64;

/// Most characters of a value echoed in a request-level parse error.
const MAX_ERROR_VALUE_CHARS: usize = 64;

/// A decoded request and the spans left out of it because of their ids.
pub struct JsonRequest {
    pub request: ExportTraceServiceRequest,
    pub rejected: Vec<Rejection>,
}

/// Reads an OTLP/JSON body. The error names the path of the first value
/// that does not fit.
pub fn decode_json(bytes: &[u8]) -> Result<JsonRequest, String> {
    let value: Value =
        serde_json::from_slice(bytes).map_err(|error| format!("not JSON: {error}"))?;
    let root = object_of(&value, "body")?;
    let mut rejected = Vec::new();
    let resource_spans = list(root, "resourceSpans", "resource_spans", "body")?
        .iter()
        .enumerate()
        .map(|(index, value)| {
            resource_spans(value, &format!("resourceSpans[{index}]"), &mut rejected)
        })
        .collect::<Parsed<_>>()?;
    Ok(JsonRequest {
        request: ExportTraceServiceRequest { resource_spans },
        rejected,
    })
}

fn resource_spans(
    value: &Value,
    path: &str,
    rejected: &mut Vec<Rejection>,
) -> Parsed<ResourceSpans> {
    let object = object_of(value, path)?;
    let resource = field_object(object, "resource", "resource", path)?
        .map(|resource| -> Parsed<Resource> {
            let path = format!("{path}.resource");
            Ok(Resource {
                attributes: key_values(resource, "attributes", "attributes", &path)?,
                dropped_attributes_count: integer(
                    resource,
                    "droppedAttributesCount",
                    "dropped_attributes_count",
                    &path,
                )?,
                ..Resource::default()
            })
        })
        .transpose()?;
    let scope_spans = list(object, "scopeSpans", "scope_spans", path)?
        .iter()
        .enumerate()
        .map(|(index, value)| scope_spans(value, &format!("{path}.scopeSpans[{index}]"), rejected))
        .collect::<Parsed<_>>()?;
    Ok(ResourceSpans {
        resource,
        scope_spans,
        schema_url: string(object, "schemaUrl", "schema_url", path)?,
    })
}

fn scope_spans(value: &Value, path: &str, rejected: &mut Vec<Rejection>) -> Parsed<ScopeSpans> {
    let object = object_of(value, path)?;
    let scope = field_object(object, "scope", "scope", path)?
        .map(|scope| -> Parsed<InstrumentationScope> {
            let path = format!("{path}.scope");
            Ok(InstrumentationScope {
                name: string(scope, "name", "name", &path)?,
                version: string(scope, "version", "version", &path)?,
                attributes: key_values(scope, "attributes", "attributes", &path)?,
                dropped_attributes_count: integer(
                    scope,
                    "droppedAttributesCount",
                    "dropped_attributes_count",
                    &path,
                )?,
            })
        })
        .transpose()?;
    let mut spans = Vec::new();
    for (index, value) in list(object, "spans", "spans", path)?.iter().enumerate() {
        match span(value, &format!("{path}.spans[{index}]"))? {
            Ok(span) => spans.push(span),
            Err(rejection) => rejected.push(rejection),
        }
    }
    Ok(ScopeSpans {
        scope,
        spans,
        schema_url: string(object, "schemaUrl", "schema_url", path)?,
    })
}

/// A span, or the rejection of a span whose ids are not hex.
fn span(value: &Value, path: &str) -> Parsed<Result<Span, Rejection>> {
    let object = object_of(value, path)?;
    let ids = span_ids(object).and_then(|ids| Ok((ids, links(object, path)?)));
    let (ids, links) = match ids {
        Ok(ids) => ids,
        Err(IdError::Malformed(reason)) => return Ok(Err(id_rejection(object, reason))),
        Err(IdError::Fatal(error)) => return Err(error),
    };
    Ok(Ok(Span {
        trace_id: ids.trace_id,
        span_id: ids.span_id,
        parent_span_id: ids.parent_span_id,
        trace_state: string(object, "traceState", "trace_state", path)?,
        flags: integer(object, "flags", "flags", path)?,
        name: string(object, "name", "name", path)?,
        kind: enumeration(object, "kind", "kind", path, |name| {
            SpanKind::from_str_name(name).map(|kind| kind as i32)
        })?,
        start_time_unix_nano: integer(object, "startTimeUnixNano", "start_time_unix_nano", path)?,
        end_time_unix_nano: integer(object, "endTimeUnixNano", "end_time_unix_nano", path)?,
        attributes: key_values(object, "attributes", "attributes", path)?,
        dropped_attributes_count: integer(
            object,
            "droppedAttributesCount",
            "dropped_attributes_count",
            path,
        )?,
        events: list(object, "events", "events", path)?
            .iter()
            .enumerate()
            .map(|(index, value)| event(value, &format!("{path}.events[{index}]")))
            .collect::<Parsed<_>>()?,
        dropped_events_count: integer(object, "droppedEventsCount", "dropped_events_count", path)?,
        links,
        dropped_links_count: integer(object, "droppedLinksCount", "dropped_links_count", path)?,
        status: field_object(object, "status", "status", path)?
            .map(|status| status_value(status, &format!("{path}.status")))
            .transpose()?,
    }))
}

/// Why a span's ids could not be read: a malformed id rejects the span,
/// anything else the request.
enum IdError {
    Malformed(String),
    Fatal(String),
}

/// A span's own ids, as bytes.
struct SpanIds {
    trace_id: Vec<u8>,
    span_id: Vec<u8>,
    parent_span_id: Vec<u8>,
}

fn span_ids(object: &Object) -> Result<SpanIds, IdError> {
    Ok(SpanIds {
        trace_id: hex_id(object, "traceId", "trace_id").map_err(IdError::Malformed)?,
        span_id: hex_id(object, "spanId", "span_id").map_err(IdError::Malformed)?,
        parent_span_id: hex_id(object, "parentSpanId", "parent_span_id")
            .map_err(IdError::Malformed)?,
    })
}

fn links(object: &Object, path: &str) -> Result<Vec<Link>, IdError> {
    let values = list(object, "links", "links", path).map_err(IdError::Fatal)?;
    let mut links = Vec::with_capacity(values.len());
    for (index, value) in values.iter().enumerate() {
        let path = format!("{path}.links[{index}]");
        let link = object_of(value, &path).map_err(IdError::Fatal)?;
        let id = |camel: &str, snake: &str| {
            hex_id(link, camel, snake)
                .map_err(|reason| IdError::Malformed(format!("links[{index}].{reason}")))
        };
        let (trace_id, span_id) = (id("traceId", "trace_id")?, id("spanId", "span_id")?);
        links.push(link_value(link, trace_id, span_id, &path).map_err(IdError::Fatal)?);
    }
    Ok(links)
}

fn link_value(link: &Object, trace_id: Vec<u8>, span_id: Vec<u8>, path: &str) -> Parsed<Link> {
    Ok(Link {
        trace_id,
        span_id,
        trace_state: string(link, "traceState", "trace_state", path)?,
        attributes: key_values(link, "attributes", "attributes", path)?,
        dropped_attributes_count: integer(
            link,
            "droppedAttributesCount",
            "dropped_attributes_count",
            path,
        )?,
        flags: integer(link, "flags", "flags", path)?,
    })
}

fn event(value: &Value, path: &str) -> Parsed<Event> {
    let object = object_of(value, path)?;
    Ok(Event {
        time_unix_nano: integer(object, "timeUnixNano", "time_unix_nano", path)?,
        name: string(object, "name", "name", path)?,
        attributes: key_values(object, "attributes", "attributes", path)?,
        dropped_attributes_count: integer(
            object,
            "droppedAttributesCount",
            "dropped_attributes_count",
            path,
        )?,
    })
}

fn status_value(status: &Object, path: &str) -> Parsed<Status> {
    Ok(Status {
        message: string(status, "message", "message", path)?,
        code: enumeration(status, "code", "code", path, |name| {
            StatusCode::from_str_name(name).map(|code| code as i32)
        })?,
    })
}

/// The rejection of a span with a malformed id; ids that are not hex are
/// quoted as sent, cut to [`MAX_QUOTED_ID_CHARS`].
fn id_rejection(object: &Object, reason: String) -> Rejection {
    let quoted = |camel: &str, snake: &str| match field(object, camel, snake) {
        Some(Value::String(text)) => text.chars().take(MAX_QUOTED_ID_CHARS).collect(),
        Some(other) => other
            .to_string()
            .chars()
            .take(MAX_QUOTED_ID_CHARS)
            .collect(),
        None => String::new(),
    };
    Rejection {
        trace_id: quoted("traceId", "trace_id"),
        span_id: quoted("spanId", "span_id"),
        reason,
    }
}

/// A hex id; missing or null is empty.
fn hex_id(object: &Object, camel: &str, snake: &str) -> Result<Vec<u8>, String> {
    let Some(value) = field(object, camel, snake) else {
        return Ok(Vec::new());
    };
    let text = value
        .as_str()
        .ok_or_else(|| format!("{snake} is not a hex string"))?;
    if text.len() % 2 != 0 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(format!("{snake} is not hex"));
    }
    Ok((0..text.len())
        .step_by(2)
        .filter_map(|start| u8::from_str_radix(&text[start..start + 2], 16).ok())
        .collect())
}

fn key_values(object: &Object, camel: &str, snake: &str, path: &str) -> Parsed<Vec<KeyValue>> {
    list(object, camel, snake, path)?
        .iter()
        .enumerate()
        .map(|(index, value)| key_value(value, &format!("{path}.{camel}[{index}]")))
        .collect()
}

fn key_value(value: &Value, path: &str) -> Parsed<KeyValue> {
    let object = object_of(value, path)?;
    Ok(KeyValue {
        key: string(object, "key", "key", path)?,
        value: field_object(object, "value", "value", path)?
            .map(|value| any_value(value, &format!("{path}.value")))
            .transpose()?,
        key_strindex: 0,
    })
}

/// An `AnyValue`: the first of its fields that is set, or empty.
fn any_value(object: &Object, path: &str) -> Parsed<AnyValue> {
    use any_value::Value as V;
    let value = if let Some(text) = field(object, "stringValue", "string_value") {
        Some(V::StringValue(as_string(text, path)?))
    } else if let Some(flag) = field(object, "boolValue", "bool_value") {
        Some(V::BoolValue(flag.as_bool().ok_or_else(|| {
            format!("{path}.boolValue is not a boolean")
        })?))
    } else if let Some(number) = field(object, "intValue", "int_value") {
        Some(V::IntValue(to_integer(
            number,
            &format!("{path}.intValue"),
        )?))
    } else if let Some(number) = field(object, "doubleValue", "double_value") {
        Some(V::DoubleValue(to_double(
            number,
            &format!("{path}.doubleValue"),
        )?))
    } else if let Some(array) = field(object, "arrayValue", "array_value") {
        let array = object_of(array, path)?;
        let values = list(array, "values", "values", path)?
            .iter()
            .enumerate()
            .map(|(index, value)| {
                any_value(
                    object_of(value, path)?,
                    &format!("{path}.arrayValue.values[{index}]"),
                )
            })
            .collect::<Parsed<_>>()?;
        Some(V::ArrayValue(ArrayValue { values }))
    } else if let Some(list_value) = field(object, "kvlistValue", "kvlist_value") {
        let list_value = object_of(list_value, path)?;
        let values = key_values(
            list_value,
            "values",
            "values",
            &format!("{path}.kvlistValue"),
        )?;
        Some(V::KvlistValue(KeyValueList { values }))
    } else if let Some(bytes) = field(object, "bytesValue", "bytes_value") {
        Some(V::BytesValue(to_bytes(
            bytes,
            &format!("{path}.bytesValue"),
        )?))
    } else {
        None
    };
    Ok(AnyValue { value })
}

/// A field by either of its names; `null` counts as missing.
fn field<'a>(object: &'a Object, camel: &str, snake: &str) -> Option<&'a Value> {
    object
        .get(camel)
        .filter(|value| !value.is_null())
        .or_else(|| object.get(snake).filter(|value| !value.is_null()))
}

fn object_of<'a>(value: &'a Value, path: &str) -> Parsed<&'a Object> {
    value
        .as_object()
        .ok_or_else(|| format!("{path} is not an object"))
}

fn field_object<'a>(
    object: &'a Object,
    camel: &str,
    snake: &str,
    path: &str,
) -> Parsed<Option<&'a Object>> {
    field(object, camel, snake)
        .map(|value| object_of(value, &format!("{path}.{camel}")))
        .transpose()
}

/// A repeated field; missing or null is empty.
fn list<'a>(object: &'a Object, camel: &str, snake: &str, path: &str) -> Parsed<&'a [Value]> {
    match field(object, camel, snake) {
        None => Ok(&[]),
        Some(Value::Array(items)) => Ok(items),
        Some(_) => Err(format!("{path}.{camel} is not an array")),
    }
}

fn string(object: &Object, camel: &str, snake: &str, path: &str) -> Parsed<String> {
    field(object, camel, snake).map_or(Ok(String::new()), |value| {
        as_string(value, &format!("{path}.{camel}"))
    })
}

fn as_string(value: &Value, path: &str) -> Parsed<String> {
    value
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| format!("{path} is not a string"))
}

/// An integer field of any width; missing or null is 0.
fn integer<T: TryFrom<i128> + Default>(
    object: &Object,
    camel: &str,
    snake: &str,
    path: &str,
) -> Parsed<T> {
    field(object, camel, snake).map_or(Ok(T::default()), |value| {
        to_integer(value, &format!("{path}.{camel}"))
    })
}

/// A number or a string holding one, with no fraction, in range for `T`.
fn to_integer<T: TryFrom<i128>>(value: &Value, path: &str) -> Parsed<T> {
    let whole = match value {
        Value::Number(number) => number
            .as_u64()
            .map(i128::from)
            .or_else(|| number.as_i64().map(i128::from))
            .or_else(|| number.as_f64().and_then(whole_number)),
        Value::String(text) => text
            .parse::<i128>()
            .ok()
            .or_else(|| text.parse::<f64>().ok().and_then(whole_number)),
        _ => None,
    };
    whole
        .and_then(|whole| T::try_from(whole).ok())
        .ok_or_else(|| {
            format!(
                "{path} is not an integer in range: {}",
                value_preview(value)
            )
        })
}

/// A bounded value for an error message. Strings keep a short, escaped
/// preview; containers are summarized without serializing their contents.
fn value_preview(value: &Value) -> String {
    match value {
        Value::String(text) => string_preview(text),
        Value::Array(items) => format!("<array with {} items>", items.len()),
        Value::Object(fields) => format!("<object with {} fields>", fields.len()),
        Value::Number(number) => string_preview(&number.to_string()),
        Value::Null | Value::Bool(_) => value.to_string(),
    }
}

fn string_preview(text: &str) -> String {
    let mut chars = text.chars();
    let mut preview: String = chars.by_ref().take(MAX_ERROR_VALUE_CHARS).collect();
    if chars.next().is_some() {
        preview.push('…');
    }
    serde_json::to_string(&preview).unwrap_or_else(|_| "\"…\"".to_string())
}

fn whole_number(number: f64) -> Option<i128> {
    (number.is_finite() && number.fract() == 0.0 && number.abs() < 1e38).then_some(number as i128)
}

/// A number, or a string holding one, `"NaN"`, `"Infinity"` or `"-Infinity"`.
fn to_double(value: &Value, path: &str) -> Parsed<f64> {
    let number = match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => match text.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            other => other.parse().ok(),
        },
        _ => None,
    };
    number.ok_or_else(|| format!("{path} is not a number: {}", value_preview(value)))
}

/// An enum as its number or its name; missing or null is 0.
fn enumeration(
    object: &Object,
    camel: &str,
    snake: &str,
    path: &str,
    from_name: impl Fn(&str) -> Option<i32>,
) -> Parsed<i32> {
    match field(object, camel, snake) {
        None => Ok(0),
        Some(Value::String(name)) => {
            from_name(name)
                .or_else(|| name.parse().ok())
                .ok_or_else(|| {
                    format!(
                        "{path}.{camel} is not a known name: {}",
                        string_preview(name)
                    )
                })
        }
        Some(value) => to_integer(value, &format!("{path}.{camel}")),
    }
}

/// Base64, standard or URL-safe, padded or not.
fn to_bytes(value: &Value, path: &str) -> Parsed<Vec<u8>> {
    let text = as_string(value, path)?;
    [STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD]
        .iter()
        .find_map(|engine| engine.decode(&text).ok())
        .ok_or_else(|| format!("{path} is not base64"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn decode(body: Value) -> JsonRequest {
        decode_json(body.to_string().as_bytes()).expect("decodes")
    }

    /// A request with one span built from `span` and attributes `attributes`.
    fn one_span(span: Value) -> Value {
        json!({"resourceSpans": [{"scopeSpans": [{"spans": [span]}]}]})
    }

    fn only_span(request: &JsonRequest) -> &Span {
        &request.request.resource_spans[0].scope_spans[0].spans[0]
    }

    fn attribute_value(value: Value) -> Option<any_value::Value> {
        let request = decode(one_span(
            json!({"attributes": [{"key": "k", "value": value}]}),
        ));
        only_span(&request).attributes[0]
            .value
            .as_ref()
            .and_then(|value| value.value.clone())
    }

    #[test]
    fn empty_arrays_and_kvlists_may_omit_their_values() {
        assert_eq!(
            attribute_value(json!({"arrayValue": {}})),
            Some(any_value::Value::ArrayValue(ArrayValue { values: vec![] }))
        );
        assert_eq!(
            attribute_value(json!({"kvlistValue": {"values": null}})),
            Some(any_value::Value::KvlistValue(KeyValueList {
                values: vec![]
            }))
        );
        assert_eq!(attribute_value(json!({})), None);
    }

    #[test]
    fn doubles_may_be_numbers_or_strings_including_nan_and_infinities() {
        let double = |value: Value| match attribute_value(json!({"doubleValue": value})) {
            Some(any_value::Value::DoubleValue(number)) => number,
            other => panic!("not a double: {other:?}"),
        };
        assert!(double(json!("NaN")).is_nan());
        assert_eq!(double(json!("Infinity")), f64::INFINITY);
        assert_eq!(double(json!("-Infinity")), f64::NEG_INFINITY);
        assert_eq!(double(json!("1.5")), 1.5);
        assert_eq!(double(json!(2)), 2.0);
        assert!(
            decode_json(
                one_span(json!({"attributes": [{"key": "k", "value": {"doubleValue": "x"}}]}))
                    .to_string()
                    .as_bytes()
            )
            .is_err()
        );
    }

    #[test]
    fn integers_may_be_numbers_or_strings_in_every_numeric_field() {
        for quoted in [true, false] {
            let n = |value: u64| {
                if quoted {
                    json!(value.to_string())
                } else {
                    json!(value)
                }
            };
            let request = decode(one_span(json!({
                "traceId": "01".repeat(16), "spanId": "02".repeat(8),
                "flags": n(257), "kind": n(2),
                "startTimeUnixNano": n(1_795_608_000_000_000_001),
                "endTimeUnixNano": n(1_795_608_000_000_000_002),
                "droppedAttributesCount": n(3), "droppedEventsCount": n(4), "droppedLinksCount": n(5),
                "attributes": [{"key": "i", "value": {"intValue": n(9_007_199_254_740_993)}}],
                "events": [{"timeUnixNano": n(7), "droppedAttributesCount": n(8)}],
                "links": [{"traceId": "03".repeat(16), "spanId": "04".repeat(8), "flags": n(1), "droppedAttributesCount": n(6)}],
                "status": {"code": n(2)}
            })));
            let span = only_span(&request);
            assert_eq!((span.flags, span.kind), (257, 2));
            assert_eq!(span.start_time_unix_nano, 1_795_608_000_000_000_001);
            assert_eq!(span.end_time_unix_nano, 1_795_608_000_000_000_002);
            assert_eq!(
                (
                    span.dropped_attributes_count,
                    span.dropped_events_count,
                    span.dropped_links_count
                ),
                (3, 4, 5)
            );
            assert_eq!(
                span.attributes[0]
                    .value
                    .as_ref()
                    .and_then(|v| v.value.clone()),
                Some(any_value::Value::IntValue(9_007_199_254_740_993))
            );
            assert_eq!(
                (
                    span.events[0].time_unix_nano,
                    span.events[0].dropped_attributes_count
                ),
                (7, 8)
            );
            assert_eq!(
                (span.links[0].flags, span.links[0].dropped_attributes_count),
                (1, 6)
            );
            assert_eq!(span.status.as_ref().map(|status| status.code), Some(2));
        }
    }

    #[test]
    fn negative_and_exponent_integers_are_read_and_out_of_range_ones_refused() {
        assert_eq!(
            attribute_value(json!({"intValue": "-5"})),
            Some(any_value::Value::IntValue(-5))
        );
        assert_eq!(
            attribute_value(json!({"intValue": 1e3})),
            Some(any_value::Value::IntValue(1000))
        );
        for bad in [
            json!({"flags": "4294967296"}),
            json!({"startTimeUnixNano": "-1"}),
            json!({"kind": 1.5}),
        ] {
            let error = decode_json(one_span(bad.clone()).to_string().as_bytes())
                .err()
                .expect("refused");
            assert!(
                error.contains("resourceSpans[0].scopeSpans[0].spans[0]."),
                "{error}"
            );
        }
    }

    #[test]
    fn large_json_numbers_have_bounded_previews() {
        let large = "9".repeat(16 * 1024);
        let body = one_span(json!({"attributes": [{
            "key": "k", "value": {"intValue": large}
        }]}));
        let error = decode_json(body.to_string().as_bytes())
            .err()
            .expect("refused");
        assert!(error.len() < 512, "error was {} bytes", error.len());
        assert!(error.contains('…'), "{error}");
        assert!(!error.contains(&large));
    }

    #[test]
    fn malformed_numeric_errors_echo_only_a_bounded_preview() {
        let large = "x".repeat(16 * 1024);
        for field in ["intValue", "doubleValue"] {
            let body = one_span(json!({"attributes": [{
                "key": "k", "value": {field: large.clone()}
            }]}));
            let error = decode_json(body.to_string().as_bytes())
                .err()
                .expect("refused");
            assert!(error.len() < 512, "error was {} bytes", error.len());
            assert!(error.contains('…'), "{error}");
            assert!(!error.contains(&large));
        }
    }

    #[test]
    fn enums_may_be_names() {
        let request = decode(one_span(
            json!({"kind": "SPAN_KIND_SERVER", "status": {"code": "STATUS_CODE_ERROR"}}),
        ));
        let span = only_span(&request);
        assert_eq!(span.kind, SpanKind::Server as i32);
        assert_eq!(
            span.status.as_ref().map(|status| status.code),
            Some(StatusCode::Error as i32)
        );
        assert!(
            decode_json(
                one_span(json!({"kind": "SPAN_KIND_NOPE"}))
                    .to_string()
                    .as_bytes()
            )
            .is_err()
        );
    }

    #[test]
    fn null_means_the_default() {
        let request = decode(json!({"resourceSpans": [{
            "resource": null, "schemaUrl": null,
            "scopeSpans": [{"scope": null, "spans": [{
                "traceId": null, "name": null, "kind": null, "attributes": null, "events": null,
                "links": null, "status": null, "startTimeUnixNano": null
            }]}]
        }]}));
        let span = only_span(&request);
        assert_eq!(*span, Span::default());
        assert!(request.request.resource_spans[0].resource.is_none());
        assert_eq!(
            decode(json!({"resourceSpans": null})).request,
            ExportTraceServiceRequest::default()
        );
    }

    #[test]
    fn snake_case_keys_are_read_too() {
        let request = decode(json!({"resource_spans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"string_value": "bot"}}]},
            "scope_spans": [{"spans": [{
                "trace_id": "01".repeat(16), "span_id": "02".repeat(8), "parent_span_id": "03".repeat(8),
                "start_time_unix_nano": "5", "end_time_unix_nano": "6",
                "attributes": [{"key": "a", "value": {"array_value": {"values": [{"int_value": "1"}]}}}]
            }]}]
        }]}));
        let span = only_span(&request);
        assert_eq!(span.trace_id, vec![1; 16]);
        assert_eq!(span.parent_span_id, vec![3; 8]);
        assert_eq!((span.start_time_unix_nano, span.end_time_unix_nano), (5, 6));
        assert_eq!(span.attributes.len(), 1);
        assert_eq!(
            request.request.resource_spans[0]
                .resource
                .as_ref()
                .map(|r| r.attributes.len()),
            Some(1)
        );
    }

    #[test]
    fn bytes_are_base64_of_any_alphabet() {
        for text in ["+/8=", "+/8", "-_8=", "-_8"] {
            assert_eq!(
                attribute_value(json!({"bytesValue": text})),
                Some(any_value::Value::BytesValue(vec![0xfb, 0xff])),
                "{text}"
            );
        }
    }

    #[test]
    fn a_span_with_an_id_that_is_not_hex_is_rejected_alone() {
        let request = decode(json!({"resourceSpans": [{"scopeSpans": [{"spans": [
            {"traceId": "abc", "spanId": "02".repeat(8)},
            {"traceId": "01".repeat(16), "spanId": "zz".repeat(8)},
            {"traceId": "01".repeat(16), "spanId": "02".repeat(8), "parentSpanId": 7},
            {"traceId": "01".repeat(16), "spanId": "02".repeat(8), "links": [{"traceId": "x"}]},
            {"traceId": "0A".repeat(16), "spanId": "02".repeat(8)}
        ]}]}]}));
        let reasons: Vec<(&str, &str, &str)> = request
            .rejected
            .iter()
            .map(|r| (r.trace_id.as_str(), r.span_id.as_str(), r.reason.as_str()))
            .collect();
        let (trace, span) = ("01".repeat(16), "02".repeat(8));
        assert_eq!(
            reasons,
            vec![
                ("abc", span.as_str(), "trace_id is not hex"),
                (trace.as_str(), "zzzzzzzzzzzzzzzz", "span_id is not hex"),
                (
                    trace.as_str(),
                    span.as_str(),
                    "parent_span_id is not a hex string"
                ),
                (
                    trace.as_str(),
                    span.as_str(),
                    "links[0].trace_id is not hex"
                ),
            ]
        );
        assert_eq!(
            only_span(&request).trace_id,
            vec![0x0a; 16],
            "upper-case hex is read"
        );
    }

    #[test]
    fn a_value_of_the_wrong_type_refuses_the_request_with_its_path() {
        for (body, path) in [
            (json!({"resourceSpans": 7}), "body.resourceSpans"),
            (one_span(json!({"name": 5})), "spans[0].name"),
            (
                one_span(json!({"attributes": [{"key": "k", "value": {"boolValue": "yes"}}]})),
                "boolValue",
            ),
            (json!([]), "body"),
        ] {
            let error = decode_json(body.to_string().as_bytes())
                .err()
                .expect("refused");
            assert!(error.contains(path), "{error} should name {path}");
        }
        assert!(decode_json(b"{").is_err());
    }

    #[test]
    fn python_message_to_dict_output_is_read() {
        // What google.protobuf.json_format.MessageToDict writes, with the ids
        // turned to hex: int64 as strings, an empty list as {}, NaN quoted,
        // fields at their default left out.
        let body = json!({"resourceSpans": [{"resource": {"attributes": [
            {"key": "tracelake.tenant", "value": {"stringValue": "acme"}}]},
            "scopeSpans": [{"spans": [{
                "traceId": "0102030405060708090a0b0c0d0e0f10", "spanId": "0102030405060708",
                "name": "pj", "startTimeUnixNano": "1795608000000000000",
                "endTimeUnixNano": "1795608001000000000",
                "attributes": [
                    {"key": "empty.list", "value": {"arrayValue": {}}},
                    {"key": "nan", "value": {"doubleValue": "NaN"}}]}]}]}]});
        let request = decode(body);
        assert!(request.rejected.is_empty());
        assert_eq!(only_span(&request).attributes.len(), 2);
    }
}

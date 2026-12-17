//! OTLP attribute values as JSON: the value conversion, the nesting of
//! dotted keys into objects, and the 1 MiB cut.

use base64::Engine;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashSet};

/// Largest size kept for one attribute value: 1 MiB. A string is measured in
/// UTF-8 bytes, an array or object by its JSON text.
pub const MAX_ATTRIBUTE_BYTES: usize = 1024 * 1024;

/// Integers beyond ±2^53 lose precision as JSON numbers in most clients, so
/// they are kept as decimal strings.
const MAX_EXACT_JSON_INTEGER: i64 = 1 << 53;

/// Most dot-separated segments a key is nested by; a longer key stays flat.
pub const MAX_KEY_SEGMENTS: usize = 32;

/// Deepest nesting of arrays and objects kept in one value; a deeper value
/// is replaced by its JSON text. With [`MAX_KEY_SEGMENTS`] this keeps every
/// stored span far inside the 128 levels serde_json reads back.
pub const MAX_VALUE_DEPTH: usize = 32;

/// An attribute value that was changed to fit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Truncated {
    /// The attribute's key, prefixed with where it came from (`resource.`,
    /// `events[0].`, `links[0].`, `scope.`) when it is not a span attribute.
    pub key: String,
    pub cut: Cut,
}

/// How a value was changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cut {
    /// Nested deeper than [`MAX_VALUE_DEPTH`], with this depth, and
    /// replaced by its JSON text.
    Depth(usize),
    /// Larger than [`MAX_ATTRIBUTE_BYTES`], with this size, and cut to it.
    Size(usize),
}

/// Converts an OTLP value to JSON: an int64 beyond ±2^53 becomes a decimal
/// string, a NaN or infinite double the string `"NaN"`, `"Infinity"`, or
/// `"-Infinity"` (as in OTLP/JSON), bytes a base64 string, a kvlist an
/// object, an array an array, and an empty value null.
pub fn any_value_to_json(value: &AnyValue) -> Value {
    match &value.value {
        None | Some(any_value::Value::StringValueStrindex(_)) => Value::Null,
        Some(any_value::Value::StringValue(text)) => Value::String(text.clone()),
        Some(any_value::Value::BoolValue(flag)) => Value::Bool(*flag),
        Some(any_value::Value::IntValue(number)) => int_to_json(*number),
        Some(any_value::Value::DoubleValue(number)) => double_to_json(*number),
        Some(any_value::Value::ArrayValue(array)) => {
            Value::Array(array.values.iter().map(any_value_to_json).collect())
        }
        Some(any_value::Value::KvlistValue(list)) => Value::Object(
            list.values
                .iter()
                .map(|pair| (pair.key.clone(), key_value_json(pair)))
                .collect(),
        ),
        Some(any_value::Value::BytesValue(bytes)) => {
            Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
        }
    }
}

fn double_to_json(number: f64) -> Value {
    match serde_json::Number::from_f64(number) {
        Some(number) => Value::Number(number),
        None if number.is_nan() => Value::from("NaN"),
        None if number > 0.0 => Value::from("Infinity"),
        None => Value::from("-Infinity"),
    }
}

fn int_to_json(number: i64) -> Value {
    if (-MAX_EXACT_JSON_INTEGER..=MAX_EXACT_JSON_INTEGER).contains(&number) {
        Value::from(number)
    } else {
        Value::String(number.to_string())
    }
}

fn key_value_json(pair: &KeyValue) -> Value {
    pair.value.as_ref().map_or(Value::Null, any_value_to_json)
}

/// Converts a list of OTLP attributes to (key, JSON) pairs, each value made
/// to fit by [`cap_value`]; every change is added to `truncated` under
/// `key_prefix` + key.
pub fn capped_pairs(
    attributes: &[KeyValue],
    key_prefix: &str,
    truncated: &mut Vec<Truncated>,
) -> Vec<(String, Value)> {
    attributes
        .iter()
        .map(|pair| {
            let (value, cuts) = cap_value(key_value_json(pair));
            truncated.extend(cuts.into_iter().map(|cut| Truncated {
                key: format!("{key_prefix}{}", pair.key),
                cut,
            }));
            (pair.key.clone(), value)
        })
        .collect()
}

/// Makes a value fit: one nested deeper than [`MAX_VALUE_DEPTH`] becomes
/// its JSON text; then one larger than [`MAX_ATTRIBUTE_BYTES`] is cut, a
/// string to its first 1 MiB at a character boundary, an array or object to
/// the first 1 MiB of its JSON text, kept as a string. Returns what it did.
pub fn cap_value(value: Value) -> (Value, Vec<Cut>) {
    let mut cuts = Vec::new();
    let depth = json_depth(&value);
    let value = if depth > MAX_VALUE_DEPTH {
        cuts.push(Cut::Depth(depth));
        Value::String(value.to_string())
    } else {
        value
    };
    let size = match &value {
        Value::String(text) => text.len(),
        Value::Array(_) | Value::Object(_) => json_len(&value),
        _ => return (value, cuts),
    };
    if size <= MAX_ATTRIBUTE_BYTES {
        return (value, cuts);
    }
    let mut text = match value {
        Value::String(text) => text,
        other => other.to_string(),
    };
    text.truncate(text.floor_char_boundary(MAX_ATTRIBUTE_BYTES));
    cuts.push(Cut::Size(size));
    (Value::String(text), cuts)
}

/// Levels of arrays and objects in a value: 0 for a scalar, 1 for a flat
/// array or object.
pub fn json_depth(value: &Value) -> usize {
    match value {
        Value::Array(items) => 1 + items.iter().map(json_depth).max().unwrap_or(0),
        Value::Object(map) => 1 + map.values().map(json_depth).max().unwrap_or(0),
        _ => 0,
    }
}

/// Length of a value's JSON text, counted without building it.
fn json_len(value: &Value) -> usize {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(0);
    // Writing a Value to a writer that never fails cannot fail.
    let _ = serde_json::to_writer(&mut counter, value);
    counter.0
}

/// Nests dotted keys into objects: `gen_ai.response.id` becomes
/// `{"gen_ai": {"response": {"id": ...}}}`. A key never nests below a
/// prefix that is itself a key: with `a.b` and `a.b.c` both present the
/// result is `{"a": {"b": ..., "b.c": ...}}`. A key with an empty segment,
/// a key of more than [`MAX_KEY_SEGMENTS`] segments, and a key whose first
/// segment is in `flat_roots` stay flat at the top.
/// When a key repeats, the last value wins.
pub fn nest(pairs: Vec<(String, Value)>, flat_roots: &[&str]) -> Map<String, Value> {
    let by_key: BTreeMap<String, Value> = pairs.into_iter().collect();
    let keys: HashSet<&str> = by_key.keys().map(String::as_str).collect();
    let paths: Vec<Vec<String>> = by_key
        .keys()
        .map(|key| nested_path(key, &keys, flat_roots))
        .collect();

    let mut root = Map::new();
    for (path, value) in paths.into_iter().zip(by_key.into_values()) {
        insert_at(&mut root, &path, value);
    }
    root
}

/// The object path a key is stored under; its last element is the key within
/// the innermost object and may keep dots.
fn nested_path(key: &str, keys: &HashSet<&str>, flat_roots: &[&str]) -> Vec<String> {
    let segments: Vec<&str> = key.split('.').collect();
    if segments.len() == 1
        || segments.len() > MAX_KEY_SEGMENTS
        || segments.iter().any(|segment| segment.is_empty())
        || flat_roots.contains(&segments[0])
    {
        return vec![key.to_string()];
    }
    // The first proper prefix that is itself a key stops the nesting there.
    let stop = (1..segments.len())
        .find(|&end| keys.contains(segments[..end].join(".").as_str()))
        .unwrap_or(segments.len());
    let mut path: Vec<String> = segments[..stop - 1]
        .iter()
        .map(|segment| (*segment).to_string())
        .collect();
    path.push(segments[stop - 1..].join("."));
    path
}

/// Inserts a value at an object path, creating the objects on the way. No
/// path runs through another key's value (see [`nested_path`]), so every
/// step on the way is an object.
fn insert_at(map: &mut Map<String, Value>, path: &[String], value: Value) {
    match path {
        [] => {}
        [last] => {
            map.insert(last.clone(), value);
        }
        [first, rest @ ..] => {
            let child = map
                .entry(first.clone())
                .or_insert_with(|| Value::Object(Map::new()));
            if let Value::Object(child) = child {
                insert_at(child, rest, value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};
    use serde_json::json;

    fn any(value: any_value::Value) -> AnyValue {
        AnyValue { value: Some(value) }
    }

    fn pairs(items: &[(&str, Value)]) -> Vec<(String, Value)> {
        items
            .iter()
            .map(|(key, value)| ((*key).to_string(), value.clone()))
            .collect()
    }

    #[test]
    fn scalar_values_convert_to_json() {
        use any_value::Value as V;
        assert_eq!(
            any_value_to_json(&any(V::StringValue("a".into()))),
            json!("a")
        );
        assert_eq!(any_value_to_json(&any(V::BoolValue(true))), json!(true));
        assert_eq!(any_value_to_json(&any(V::IntValue(42))), json!(42));
        assert_eq!(any_value_to_json(&any(V::DoubleValue(0.5))), json!(0.5));
        assert_eq!(
            any_value_to_json(&any(V::DoubleValue(f64::NAN))),
            json!("NaN")
        );
        assert_eq!(
            any_value_to_json(&any(V::DoubleValue(f64::INFINITY))),
            json!("Infinity")
        );
        assert_eq!(
            any_value_to_json(&any(V::DoubleValue(f64::NEG_INFINITY))),
            json!("-Infinity")
        );
        assert_eq!(any_value_to_json(&AnyValue { value: None }), Value::Null);
        assert_eq!(
            any_value_to_json(&any(V::BytesValue(vec![1, 2, 3]))),
            json!("AQID")
        );
    }

    #[test]
    fn integers_beyond_two_to_the_53_become_strings() {
        use any_value::Value as V;
        assert_eq!(
            any_value_to_json(&any(V::IntValue(1 << 53))),
            json!(9007199254740992_i64)
        );
        assert_eq!(
            any_value_to_json(&any(V::IntValue((1 << 53) + 1))),
            json!("9007199254740993")
        );
        assert_eq!(
            any_value_to_json(&any(V::IntValue(i64::MIN))),
            json!("-9223372036854775808")
        );
    }

    #[test]
    fn arrays_and_kvlists_convert_recursively() {
        use any_value::Value as V;
        let list = any(V::KvlistValue(KeyValueList {
            values: vec![KeyValue {
                key: "role.name".into(),
                value: Some(any(V::ArrayValue(ArrayValue {
                    values: vec![any(V::IntValue(1)), any(V::StringValue("x".into()))],
                }))),
                key_strindex: 0,
            }],
        }));
        assert_eq!(any_value_to_json(&list), json!({"role.name": [1, "x"]}));
    }

    #[test]
    fn dotted_keys_nest_into_objects() {
        let nested = nest(
            pairs(&[
                ("gen_ai.response.id", json!("r1")),
                ("gen_ai.response.model", json!("m")),
            ]),
            &[],
        );
        assert_eq!(
            Value::Object(nested),
            json!({"gen_ai": {"response": {"id": "r1", "model": "m"}}})
        );
    }

    #[test]
    fn a_key_that_is_also_a_prefix_keeps_the_longer_key_flat() {
        let nested = nest(pairs(&[("a", json!(1)), ("a.b", json!(2))]), &[]);
        assert_eq!(Value::Object(nested), json!({"a": 1, "a.b": 2}));

        let nested = nest(
            pairs(&[
                ("x.a.b.c", json!(3)),
                ("x.a.b", json!(2)),
                ("x.y", json!(1)),
            ]),
            &[],
        );
        assert_eq!(
            Value::Object(nested),
            json!({"x": {"a": {"b": 2, "b.c": 3}, "y": 1}})
        );
    }

    #[test]
    fn empty_segments_and_flat_roots_stay_flat() {
        let nested = nest(
            pairs(&[
                ("a..b", json!(1)),
                (".c", json!(2)),
                ("otel.x", json!(3)),
                ("d.e", json!(4)),
            ]),
            &["otel", "resource"],
        );
        assert_eq!(
            Value::Object(nested),
            json!({"a..b": 1, ".c": 2, "otel.x": 3, "d": {"e": 4}})
        );
    }

    #[test]
    fn the_last_of_repeated_keys_wins() {
        let nested = nest(pairs(&[("k", json!(1)), ("k", json!(2))]), &[]);
        assert_eq!(Value::Object(nested), json!({"k": 2}));
    }

    #[test]
    fn values_up_to_one_mebibyte_are_kept() {
        let text = "a".repeat(MAX_ATTRIBUTE_BYTES);
        assert_eq!(cap_value(json!(text)), (json!(text), vec![]));
        assert_eq!(cap_value(json!(12)), (json!(12), vec![]));
    }

    #[test]
    fn a_long_string_is_cut_at_a_character_boundary() {
        // "é" is two bytes, so 1 MiB falls inside a character at an odd offset.
        let text = format!("a{}", "é".repeat(MAX_ATTRIBUTE_BYTES / 2));
        let (cut, original) = cap_value(json!(text));
        let cut = cut.as_str().expect("still a string").to_string();
        assert_eq!(original, vec![Cut::Size(text.len())]);
        assert_eq!(cut.len(), MAX_ATTRIBUTE_BYTES - 1);
        assert!(text.starts_with(&cut));
    }

    #[test]
    fn a_large_array_becomes_its_json_text_cut_down() {
        let array = json!(vec!["x".repeat(1000); 2000]);
        let text = array.to_string();
        let (cut, original) = cap_value(array);
        assert_eq!(original, vec![Cut::Size(text.len())]);
        assert_eq!(cut, json!(text[..MAX_ATTRIBUTE_BYTES]));
    }

    fn nested_arrays(depth: usize) -> Value {
        (0..depth).fold(json!("leaf"), |inner, _| json!([inner]))
    }

    #[test]
    fn a_value_deeper_than_the_limit_becomes_its_json_text() {
        let deep = nested_arrays(MAX_VALUE_DEPTH);
        assert_eq!(json_depth(&deep), MAX_VALUE_DEPTH);
        assert_eq!(cap_value(deep.clone()), (deep, vec![]));

        let deeper = nested_arrays(MAX_VALUE_DEPTH + 1);
        let text = deeper.to_string();
        assert_eq!(
            cap_value(deeper),
            (json!(text), vec![Cut::Depth(MAX_VALUE_DEPTH + 1)])
        );
    }

    #[test]
    fn a_key_of_more_than_the_most_segments_stays_flat() {
        let longest = vec!["k"; MAX_KEY_SEGMENTS].join(".");
        let longer = vec!["j"; MAX_KEY_SEGMENTS + 1].join(".");
        let nested = Value::Object(nest(
            pairs(&[(&longest, json!(1)), (&longer, json!(2))]),
            &[],
        ));
        assert_eq!(json_depth(&nested), MAX_KEY_SEGMENTS);
        assert_eq!(nested[&longer], json!(2));
    }

    #[test]
    fn capped_pairs_records_each_cut_with_its_prefix() {
        use any_value::Value as V;
        let attributes = vec![
            KeyValue {
                key: "big".into(),
                value: Some(any(V::StringValue("b".repeat(MAX_ATTRIBUTE_BYTES + 5)))),
                key_strindex: 0,
            },
            KeyValue {
                key: "small".into(),
                value: Some(any(V::StringValue("s".into()))),
                key_strindex: 0,
            },
        ];
        let mut truncated = Vec::new();
        let converted = capped_pairs(&attributes, "resource.", &mut truncated);
        assert_eq!(converted[1], ("small".to_string(), json!("s")));
        assert_eq!(
            truncated,
            vec![Truncated {
                key: "resource.big".into(),
                cut: Cut::Size(MAX_ATTRIBUTE_BYTES + 5)
            }]
        );
    }
}

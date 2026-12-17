use proptest::prelude::*;
use proptest::strategy::Strategy;
use serde_json::{Value, json};
use tracelake_core::{
    ExtractLimits, ExtractedPaths, NamespaceSchema, Path, PathSegment, PathType, extract_paths,
    merge_types,
};

fn key() -> impl Strategy<Value = String> {
    prop::collection::vec(
        proptest::sample::select(&['a', 'b', 'c', '0', '1', '_', '-'][..]),
        1..=6,
    )
    .prop_map(|characters| {
        let mut key: String = characters.into_iter().collect();
        if !key
            .chars()
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        {
            key.insert(0, 'a');
        }
        key
    })
}

fn segment() -> impl Strategy<Value = PathSegment> {
    prop_oneof![
        key().prop_map(PathSegment::Key),
        (0usize..8).prop_map(PathSegment::Index),
        Just(PathSegment::Wildcard),
    ]
}

fn path() -> impl Strategy<Value = Path> {
    prop::collection::vec(segment(), 1..=6).prop_map(|mut segments| {
        if !matches!(segments.first(), Some(PathSegment::Key(_))) {
            segments.insert(0, PathSegment::Key("root".to_string()));
        }
        Path::from_segments(segments).expect("generated path is valid")
    })
}

fn path_type() -> impl Strategy<Value = PathType> {
    let leaf = prop_oneof![
        Just(PathType::Bool),
        Just(PathType::I64),
        Just(PathType::F64),
        Just(PathType::Timestamp),
        Just(PathType::String),
        Just(PathType::Json),
    ];

    leaf.prop_recursive(3, 16, 4, |inner| {
        inner
            .prop_map(|item| PathType::Array(Box::new(item)))
            .boxed()
    })
    .boxed()
}

fn json_key() -> impl Strategy<Value = String> {
    proptest::sample::select(&["a", "b", "c", "nested"][..]).prop_map(String::from)
}

fn json_value() -> impl Strategy<Value = Value> {
    let text = prop::collection::vec(
        proptest::sample::select(&['a', 'b', 'c', ' ', '.'][..]),
        0..=8,
    )
    .prop_map(|characters| json!(characters.into_iter().collect::<String>()));

    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        (-1_000i64..1_000).prop_map(|number| json!(number)),
        (0.0f64..1_000.0).prop_map(|number| json!(number)),
        text,
    ];

    leaf.prop_recursive(3, 32, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 1..=3).prop_map(Value::Array),
            prop::collection::vec((json_key(), inner), 1..=3)
                .prop_map(|pairs| { Value::Object(pairs.into_iter().collect()) }),
        ]
        .boxed()
    })
    .boxed()
}

/// A leaf wrapped in a chain of up to 40 arrays and objects, mixed: deeper
/// than any path may be.
fn deep_value() -> impl Strategy<Value = Value> {
    prop::collection::vec(any::<bool>(), 1..=40).prop_map(|wrappers| {
        wrappers.into_iter().fold(json!(1), |inner, as_array| {
            if as_array {
                json!([inner])
            } else {
                json!({ "a": inner })
            }
        })
    })
}

fn extracted_paths() -> impl Strategy<Value = ExtractedPaths> {
    json_value().prop_map(|value| {
        extract_paths("attributes", &value, &ExtractLimits::default())
            .expect("generated root path is valid")
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn every_path_string_round_trips(path in path()) {
        let encoded = path.to_string();
        let decoded = Path::parse(&encoded).expect("canonical path reparses");
        prop_assert_eq!(decoded, path);
    }

    #[test]
    fn type_merging_is_commutative(left in path_type(), right in path_type()) {
        prop_assert_eq!(merge_types(&left, &right), merge_types(&right, &left));
    }

    #[test]
    fn type_merging_is_associative(
        first in path_type(),
        second in path_type(),
        third in path_type(),
    ) {
        let left = merge_types(&merge_types(&first, &second), &third);
        let right = merge_types(&first, &merge_types(&second, &third));
        prop_assert_eq!(left, right);
    }

    #[test]
    fn type_merging_is_idempotent(value in path_type()) {
        prop_assert_eq!(merge_types(&value, &value), value);
    }

    #[test]
    fn extracted_paths_are_canonical_and_prefixed(extracted in extracted_paths()) {
        for path in extracted.paths.keys() {
            prop_assert!(path == "attributes"
                || path.starts_with("attributes.")
                || path.starts_with("attributes["));
            prop_assert!(Path::parse(path).is_ok(), "{path}");
        }
    }

    #[test]
    fn deep_values_truncate_instead_of_failing(value in deep_value()) {
        let extracted = extract_paths("attributes", &value, &ExtractLimits::default());
        prop_assert!(extracted.is_ok(), "{:?}", extracted);
        for path in extracted.unwrap_or_default().paths.keys() {
            prop_assert!(Path::parse(path).is_ok(), "{path}");
        }
    }

    #[test]
    fn extraction_is_deterministic(value in json_value()) {
        let first = extract_paths("attributes", &value, &ExtractLimits::default()).unwrap();
        let second = extract_paths("attributes", &value, &ExtractLimits::default()).unwrap();
        prop_assert_eq!(first, second);
    }

    #[test]
    fn observing_extracted_paths_produces_a_valid_schema(extracted in extracted_paths()) {
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        schema.observe(&extracted).expect("extracted paths are valid");
        prop_assert_eq!(schema.validate_shape(), Ok(()));
    }
}

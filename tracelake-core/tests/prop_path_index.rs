use chrono::{TimeZone, Utc};
use proptest::prelude::*;
use proptest::strategy::Strategy;
use serde_json::{Value, json};
use std::cmp::Ordering;
use tracelake_core::{
    PathColumn, PathComparison, PathEntry, PathIndex, PathScalar, PathType, Span, SpanStatus,
    SpanType,
};

fn json_key() -> impl Strategy<Value = String> {
    proptest::sample::select(&["a", "b", "nested", "score", "user_id"][..]).prop_map(String::from)
}

fn json_value() -> impl Strategy<Value = Value> {
    let text = prop::collection::vec(
        proptest::sample::select(&['a', 'b', 'c', ' ', '.'][..]),
        0..=6,
    )
    .prop_map(|characters| json!(characters.into_iter().collect::<String>()));

    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        (-1_000i64..1_000).prop_map(|number| json!(number)),
        (0.0f64..1_000.0).prop_map(|number| json!(number)),
        text,
    ];

    leaf.prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 1..=3).prop_map(Value::Array),
            prop::collection::vec((json_key(), inner), 1..=3)
                .prop_map(|pairs| Value::Object(pairs.into_iter().collect())),
        ]
        .boxed()
    })
    .boxed()
}

fn span(trace_id: &str, index: usize, attributes: Value) -> Span {
    Span {
        tenant_id: "tenant-1".to_string(),
        namespace: "default".to_string(),
        trace_id: trace_id.to_string(),
        span_id: format!("span-{index}"),
        parent_span_id: None,
        span_type: SpanType::Llm,
        name: format!("step-{index}"),
        start_time: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
            + chrono::Duration::seconds(index as i64),
        end_time: None,
        status: SpanStatus::Ok,
        attributes,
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

fn spans() -> impl Strategy<Value = Vec<Span>> {
    prop::collection::vec(
        (
            proptest::sample::select(&["trace-a", "trace-b"][..]),
            json_value(),
        ),
        0..=12,
    )
    .prop_map(|rows| {
        rows.into_iter()
            .enumerate()
            .map(|(index, (trace_id, attributes))| span(trace_id, index, attributes))
            .collect()
    })
}

fn column_values(column: &PathColumn) -> Vec<PathScalar> {
    match column {
        PathColumn::Presence(_) => Vec::new(),
        PathColumn::Bool(values) => values
            .iter()
            .map(|(_, value)| PathScalar::Bool(*value))
            .collect(),
        PathColumn::I64(values) => values
            .iter()
            .map(|(_, value)| PathScalar::I64(*value))
            .collect(),
        PathColumn::F64(values) => values
            .iter()
            .map(|(_, value)| PathScalar::F64(*value))
            .collect(),
        PathColumn::Timestamp(values) => values
            .iter()
            .map(|(_, value)| PathScalar::Timestamp(*value))
            .collect(),
        PathColumn::String(values) => values
            .iter()
            .map(|(_, value)| PathScalar::String(value.clone()))
            .collect(),
    }
}

fn edge_i64() -> impl Strategy<Value = i64> {
    prop_oneof![
        any::<i64>(),
        proptest::sample::select(vec![
            i64::MIN,
            i64::MAX,
            9_007_199_254_740_991,
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            9_007_199_254_740_994,
            -9_007_199_254_740_993,
            -9_007_199_254_740_994,
        ]),
    ]
}

fn edge_f64() -> impl Strategy<Value = f64> {
    prop_oneof![
        any::<f64>(),
        proptest::sample::select(vec![
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            9_007_199_254_740_991.0,
            9_007_199_254_740_992.0,
            9_007_199_254_740_994.0,
            -9_007_199_254_740_992.0,
            -9_007_199_254_740_994.0,
            i64::MIN as f64,
            i64::MAX as f64,
        ]),
    ]
}

fn check_singleton_index(
    entry: &PathEntry,
    comparison: PathComparison,
    probe: &PathScalar,
) -> Result<(), TestCaseError> {
    let docs = entry
        .matching_docs(comparison, probe)
        .expect("ordered scalar columns answer");
    prop_assert_eq!(entry.stats().may_match(comparison, probe), !docs.is_empty());
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn arbitrary_bytes_never_panic_the_decoder(bytes in prop::collection::vec(any::<u8>(), 0..=2048)) {
        let _ = PathIndex::decode(&bytes);
    }

    #[test]
    fn built_indexes_round_trip_and_keep_their_document_mapping(spans in spans()) {
        let index = PathIndex::from_spans(&spans).expect("index builds");
        let decoded = PathIndex::decode(&index.encode().expect("index encodes"))
            .expect("index decodes");
        prop_assert_eq!(decoded, index);

        let index = PathIndex::from_spans(&spans).expect("index builds");
        for doc in 0..index.doc_count() as u32 {
            prop_assert!(index.trace_for_doc(doc).is_some());
        }
    }

    #[test]
    fn a_pruned_value_has_no_matching_document(spans in spans()) {
        let index = PathIndex::from_spans(&spans).expect("index builds");

        for entry in &index.entries {
            let stats = entry.stats();

            for value in column_values(&entry.column) {
                if !stats.may_match(PathComparison::Eq, &value) {
                    prop_assert!(
                        entry
                            .matching_docs(PathComparison::Eq, &value)
                            .is_none_or(|docs| docs.is_empty()),
                        "path {} pruned a value it holds",
                        entry.path
                    );
                }
            }

            let numeric_probes = [-100, -1, 0, 1, 100];
            if matches!(
                entry.field_type,
                tracelake_core::PathType::I64 | tracelake_core::PathType::F64
            ) {
                for probe in numeric_probes {
                    let value = PathScalar::I64(probe);
                    if !stats.may_match(PathComparison::Eq, &value) {
                        prop_assert!(
                            entry
                                .matching_docs(PathComparison::Eq, &value)
                                .is_none_or(|docs| docs.is_empty()),
                            "path {} pruned numeric probe {}",
                            entry.path,
                            probe
                        );
                    }
                }
            }

            if entry.field_type == tracelake_core::PathType::String {
                for probe in ["", "a", "zzz"] {
                    let value = PathScalar::String(probe.to_string());
                    if !stats.may_match(PathComparison::Eq, &value) {
                        prop_assert!(
                            entry
                                .matching_docs(PathComparison::Eq, &value)
                                .is_none_or(|docs| docs.is_empty()),
                            "path {} pruned string probe {probe}",
                            entry.path
                        );
                    }
                }
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn mixed_integer_float_comparison_and_pruning_stay_exact(
        integer in edge_i64(),
        float in edge_f64(),
        comparison in proptest::sample::select(vec![
            PathComparison::Eq,
            PathComparison::Gt,
            PathComparison::Ge,
            PathComparison::Lt,
            PathComparison::Le,
        ]),
    ) {
        let integer_scalar = PathScalar::I64(integer);
        let float_scalar = PathScalar::F64(float);
        let forward = integer_scalar.compare(&float_scalar);
        prop_assert_eq!(float_scalar.compare(&integer_scalar), forward.map(Ordering::reverse));

        let integer_entry = PathEntry {
            path: "attributes.n".to_string(),
            field_type: PathType::I64,
            column: PathColumn::I64(vec![(0, integer)]),
        };
        check_singleton_index(&integer_entry, comparison, &float_scalar)?;

        let float_entry = PathEntry {
            path: "attributes.n".to_string(),
            field_type: PathType::F64,
            column: PathColumn::F64(vec![(0, float)]),
        };
        check_singleton_index(&float_entry, comparison, &integer_scalar)?;
    }

    #[test]
    fn json_integer_conversion_is_lossless(integer in any::<u64>()) {
        let expected = i64::try_from(integer).ok().map(PathScalar::I64);
        prop_assert_eq!(PathScalar::from_json(&json!(integer)), expected);
    }
}

//! Properties of trace summaries: the codec round-trips, and every derived
//! value equals a direct computation over the spans, for single layers and
//! for merges of several layers.

use chrono::DateTime;
use proptest::prelude::*;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use tracelake_core::trace_summary::{
    FirstError, MAX_PREVIEW_BYTES, Preview, ScoreSummary, SpanPreviews, Status, SummaryTable,
    TracePart, TraceRow, span_type_name,
};
use tracelake_core::{EvalScore, Span, SpanStatus, SpanType, TokenUsage};

const BASE_NS: i64 = 1_780_000_000_000_000_000;
const SPAN_IDS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];
const MODELS: [&str; 3] = ["gpt-4o", "claude", "mini"];
const TAGS: [&str; 3] = ["prod", "beta", "eu"];
const SCORE_NAMES: [&str; 2] = ["quality", "safety"];

fn payload() -> impl Strategy<Value = Option<Value>> {
    prop_oneof![
        Just(None),
        Just(Some(Value::Null)),
        "[a-zé€😀 ]{0,300}".prop_map(|text| Some(json!(text))),
        ("[a-z]{0,40}", 0usize..40).prop_map(|(text, repeat)| Some(json!(text.repeat(repeat)))),
        ("[a-zé ]{0,60}", 0usize..20)
            .prop_map(|(text, repeat)| Some(json!({ "prompt": text.repeat(repeat), "n": repeat }))),
    ]
}

fn span_type() -> impl Strategy<Value = SpanType> {
    prop_oneof![
        Just(SpanType::Llm),
        Just(SpanType::Tool),
        Just(SpanType::Agent),
        "[a-z]{1,4}".prop_map(SpanType::Custom),
    ]
}

fn status() -> impl Strategy<Value = SpanStatus> {
    prop_oneof![
        Just(SpanStatus::Ok),
        Just(SpanStatus::Error),
        Just(SpanStatus::Timeout)
    ]
}

prop_compose! {
    fn span_fields()(
        span_id in 0..SPAN_IDS.len(),
        parent in proptest::option::of(0..SPAN_IDS.len() + 1),
        span_type in span_type(),
        start_ms in 0i64..6,
        duration_ms in proptest::option::of(0i64..6),
        status in status(),
        tokens in proptest::option::of(0u32..1_000),
        cost in proptest::option::of(0.0f64..2.0),
        model in proptest::option::of(0..MODELS.len()),
        tags in proptest::sample::subsequence(TAGS.to_vec(), 0..=2),
        scores in proptest::collection::vec((0..SCORE_NAMES.len(), -1.0f64..1.0), 0..3),
        error in proptest::option::of(prop_oneof![Just(String::new()), "[a-z ]{1,12}"]),
        input in payload(),
        output in payload(),
    ) -> Span {
        Span {
            tenant_id: "t".to_string(),
            namespace: "ns".to_string(),
            trace_id: String::new(),
            span_id: SPAN_IDS[span_id].to_string(),
            parent_span_id: parent.map(|parent| {
                SPAN_IDS.get(parent).map_or("missing".to_string(), |id| id.to_string())
            }),
            span_type,
            name: format!("op-{}", SPAN_IDS[span_id]),
            start_time: DateTime::from_timestamp_nanos(BASE_NS + start_ms * 1_000_000),
            end_time: duration_ms
                .map(|ms| DateTime::from_timestamp_nanos(BASE_NS + (start_ms + ms) * 1_000_000)),
            status,
            attributes: Value::Null,
            input,
            output,
            tokens: tokens.map(|total| TokenUsage { prompt: 0, completion: total, total }),
            cost_usd: cost,
            model: model.map(|index| MODELS[index].to_string()),
            provider: None,
            error,
            tags: tags.into_iter().map(str::to_string).collect(),
            scores: scores
                .into_iter()
                .map(|(name, value)| EvalScore { name: SCORE_NAMES[name].to_string(), value })
                .collect(),
        }
    }
}

/// Spans of 1..4 traces, interleaved, each span tagged with a layer number.
fn layered_spans() -> impl Strategy<Value = Vec<(usize, Span)>> {
    proptest::collection::vec((0usize..3, 0usize..3, span_fields()), 1..24).prop_map(|rows| {
        rows.into_iter()
            .map(|(trace, layer, mut span)| {
                span.trace_id = format!("trace-{trace}");
                (layer, span)
            })
            .collect()
    })
}

fn nanos(time: DateTime<chrono::Utc>) -> i64 {
    time.timestamp_nanos_opt().expect("in range")
}

fn reference_preview(value: Option<&Value>) -> Option<Preview> {
    let text = match value? {
        Value::Null => return None,
        Value::String(text) => text.clone(),
        other => serde_json::to_string(other).expect("json"),
    };
    let mut end = text.len().min(MAX_PREVIEW_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    Some(Preview {
        text: text[..end].to_string(),
        truncated: end < text.len(),
    })
}

fn status_of(status: &SpanStatus) -> Status {
    match status {
        SpanStatus::Ok => Status::Ok,
        SpanStatus::Timeout => Status::Timeout,
        SpanStatus::Error => Status::Error,
    }
}

/// Drops duplicate span_ids (the later one wins) and sorts by (start, id).
fn live(spans: &[&Span]) -> Vec<Span> {
    let mut by_id: HashMap<&str, &Span> = HashMap::new();
    for span in spans {
        by_id.insert(&span.span_id, span);
    }
    let mut live: Vec<Span> = by_id.into_values().cloned().collect();
    live.sort_by(|a, b| (a.start_time, &a.span_id).cmp(&(b.start_time, &b.span_id)));
    live
}

fn reference_root(live: &[Span]) -> &Span {
    let ids: BTreeSet<&str> = live.iter().map(|span| span.span_id.as_str()).collect();
    live.iter()
        .find(|span| span.parent_span_id.is_none())
        .or_else(|| {
            live.iter().find(|span| {
                span.parent_span_id
                    .as_deref()
                    .is_some_and(|parent| !ids.contains(parent))
            })
        })
        .unwrap_or(&live[0])
}

fn distinct(values: impl Iterator<Item = String>) -> Vec<String> {
    values.collect::<BTreeSet<_>>().into_iter().collect()
}

fn reference_scores(live: &[Span]) -> Vec<ScoreSummary> {
    let mut scores: BTreeMap<String, ScoreSummary> = BTreeMap::new();
    for score in live.iter().flat_map(|span| span.scores.iter()) {
        let entry = scores.entry(score.name.clone()).or_insert(ScoreSummary {
            name: score.name.clone(),
            min: score.value,
            max: score.value,
            count: 0,
        });
        entry.min = entry.min.min(score.value);
        entry.max = entry.max.max(score.value);
        entry.count += 1;
    }
    scores.into_values().collect()
}

fn reference_root_row(root: &Span) -> tracelake_core::trace_summary::RootSpan {
    tracelake_core::trace_summary::RootSpan {
        span_id: root.span_id.clone(),
        name: root.name.clone(),
        span_type: span_type_name(&root.span_type).into_owned(),
        status: status_of(&root.status),
        start_ns: nanos(root.start_time),
        end_ns: root.end_time.map(nanos),
        duration_ns: root
            .end_time
            .map(|end| nanos(end).saturating_sub(nanos(root.start_time))),
        previews: None,
    }
}

/// Everything but the root previews, computed straight from the spans.
fn reference_row(trace_id: &str, spans: &[&Span]) -> TraceRow {
    let live = live(spans);
    let root = reference_root(&live);
    let start = nanos(live[0].start_time);
    let end = live
        .iter()
        .filter_map(|span| span.end_time)
        .max()
        .map(nanos);
    let tokens = live
        .iter()
        .filter_map(|span| span.tokens.as_ref())
        .map(|t| u64::from(t.total));
    let costs: Vec<f64> = live.iter().filter_map(|span| span.cost_usd).collect();
    TraceRow {
        trace_id: trace_id.to_string(),
        root: reference_root_row(root),
        start_ns: start,
        end_ns: end,
        duration_ns: end.map(|end| end.saturating_sub(start)),
        status: live
            .iter()
            .map(|span| status_of(&span.status))
            .max()
            .expect("spans"),
        span_count: live.len() as u32,
        error_count: live
            .iter()
            .filter(|span| span.status == SpanStatus::Error)
            .count() as u32,
        tokens: live
            .iter()
            .any(|span| span.tokens.is_some())
            .then(|| tokens.sum()),
        cost_usd: (!costs.is_empty()).then(|| costs.iter().fold(0.0, |sum, cost| sum + cost)),
        models: distinct(live.iter().filter_map(|span| span.model.clone())),
        tags: distinct(live.iter().flat_map(|span| span.tags.iter().cloned())),
        span_types: distinct(
            live.iter()
                .map(|span| span_type_name(&span.span_type).into_owned()),
        ),
        scores: reference_scores(&live),
        first_error: reference_first_error(&live),
    }
}

fn reference_first_error(live: &[Span]) -> Option<FirstError> {
    live.iter()
        .find(|span| {
            span.status == SpanStatus::Error || span.error.as_deref().is_some_and(|e| !e.is_empty())
        })
        .map(|span| FirstError {
            span_id: span.span_id.clone(),
            name: span.name.clone(),
            message: span.error.clone(),
        })
}

/// Compares a table row with the reference; previews must match whenever
/// present and must be present unless the trace is a cycle.
fn check_row(row: &TraceRow, spans: &[&Span], require_previews: bool) -> Result<(), TestCaseError> {
    let mut expected = reference_row(&row.trace_id, spans);
    let live = live(spans);
    let root = reference_root(&live);
    let cycle = live.iter().all(|span| {
        span.parent_span_id
            .as_deref()
            .is_some_and(|parent| live.iter().any(|other| other.span_id == parent))
    });
    let root_previews = SpanPreviews {
        input: reference_preview(root.input.as_ref()),
        output: reference_preview(root.output.as_ref()),
    };
    match &row.root.previews {
        Some(previews) => prop_assert_eq!(previews, &root_previews),
        None => prop_assert!(!require_previews && cycle, "root previews missing"),
    }
    expected.root.previews = row.root.previews.clone();
    prop_assert_eq!(row, &expected);
    Ok(())
}

fn spans_by_trace<'a>(spans: impl Iterator<Item = &'a Span>) -> BTreeMap<String, Vec<&'a Span>> {
    let mut by_trace: BTreeMap<String, Vec<&Span>> = BTreeMap::new();
    for span in spans {
        by_trace
            .entry(span.trace_id.clone())
            .or_default()
            .push(span);
    }
    by_trace
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn one_layer_matches_the_reference_and_round_trips(rows in layered_spans()) {
        let spans: Vec<Span> = rows.into_iter().map(|(_, span)| span).collect();
        let table = SummaryTable::from_spans(&spans).expect("table builds");
        prop_assert_eq!(table.span_count(), spans.len());
        for (ordinal, span) in spans.iter().enumerate() {
            let trace = table.spans.trace[ordinal] as usize;
            prop_assert_eq!(table.traces.trace_id.get(trace), span.trace_id.as_str());
            prop_assert_eq!(table.spans.span_id.get(ordinal), span.span_id.as_str());
        }
        let by_trace = spans_by_trace(spans.iter());
        prop_assert_eq!(table.trace_count(), by_trace.len());
        for (trace_id, trace_spans) in &by_trace {
            let trace = table.find_trace(trace_id).expect("trace is listed");
            check_row(&table.trace_row(trace), trace_spans, true)?;
        }

        let decoded = SummaryTable::decode(&table.encode().expect("encode")).expect("decode");
        prop_assert_eq!(&decoded, &table);
    }

    #[test]
    fn merged_layers_match_the_reference(rows in layered_spans()) {
        let mut layers: Vec<Vec<Span>> = vec![Vec::new(); 3];
        for (layer, span) in &rows {
            layers[*layer].push(span.clone());
        }
        let tables: Vec<SummaryTable> = layers
            .iter()
            .map(|spans| SummaryTable::from_spans(spans).expect("layer builds"))
            .collect();
        let ordered = layers.iter().flat_map(|spans| spans.iter());
        for (trace_id, trace_spans) in spans_by_trace(ordered) {
            let parts: Vec<TracePart<'_>> = tables
                .iter()
                .filter_map(|table| {
                    table.find_trace(&trace_id).map(|trace| TracePart { table, trace })
                })
                .collect();
            let merged = SummaryTable::merge(&parts).expect("merge");
            prop_assert_eq!(merged.trace_count(), 1);
            check_row(&merged.trace_row(0), &trace_spans, false)?;
            let decoded = SummaryTable::decode(&merged.encode().expect("encode")).expect("decode");
            prop_assert_eq!(&decoded, &merged);
        }
    }

    #[test]
    fn decoding_corrupt_bytes_never_panics(
        rows in layered_spans(),
        position in any::<proptest::sample::Index>(),
        flip in 1u8..=255,
    ) {
        let spans: Vec<Span> = rows.into_iter().map(|(_, span)| span).collect();
        let mut bytes = SummaryTable::from_spans(&spans).expect("table").encode().expect("encode");
        let index = position.index(bytes.len());
        bytes[index] ^= flip;
        prop_assert!(SummaryTable::decode(&bytes).is_err());
        prop_assert!(SummaryTable::decode(&bytes[..index]).is_err());
    }
}

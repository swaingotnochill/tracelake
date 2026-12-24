use super::*;
use crate::span::{EvalScore, Span, SpanStatus, SpanType, TokenUsage};
use chrono::{DateTime, Utc};
use serde_json::json;

const BASE_NS: i64 = 1_780_000_000_000_000_000;

fn at(offset_ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_nanos(BASE_NS + offset_ms * 1_000_000)
}

fn span(trace_id: &str, span_id: &str, parent: Option<&str>, start_ms: i64) -> Span {
    Span {
        tenant_id: "t".to_string(),
        namespace: "ns".to_string(),
        trace_id: trace_id.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: parent.map(str::to_string),
        span_type: SpanType::Llm,
        name: format!("name-{span_id}"),
        start_time: at(start_ms),
        end_time: Some(at(start_ms + 10)),
        status: SpanStatus::Ok,
        attributes: serde_json::Value::Null,
        input: Some(json!(format!("in-{span_id}"))),
        output: Some(json!({ "text": span_id })),
        tokens: None,
        cost_usd: None,
        model: None,
        provider: None,
        error: None,
        tags: Vec::new(),
        scores: Vec::new(),
    }
}

fn one_trace(spans: &[Span]) -> TraceRow {
    let table = SummaryTable::from_spans(spans).expect("table builds");
    assert_eq!(table.trace_count(), 1);
    table.trace_row(0)
}

#[test]
fn root_is_the_earliest_null_parent_with_span_id_ties() {
    let spans = vec![
        span("t1", "b", None, 5),
        span("t1", "a", None, 5),
        span("t1", "c", None, 9),
        span("t1", "x", Some("a"), 0),
    ];
    let row = one_trace(&spans);
    assert_eq!(row.root.span_id, "a");
    assert_eq!(row.start_ns, BASE_NS);
    assert_eq!(
        row.root
            .previews
            .as_ref()
            .and_then(|p| p.input.clone())
            .map(|p| p.text),
        Some("in-a".to_string())
    );
}

#[test]
fn orphan_root_and_cycle_root() {
    let orphan = vec![
        span("t1", "a", Some("c"), 3),
        span("t1", "c", Some("missing"), 4),
    ];
    assert_eq!(one_trace(&orphan).root.span_id, "c");

    let cycle = vec![span("t1", "a", Some("b"), 3), span("t1", "b", Some("a"), 1)];
    let row = one_trace(&cycle);
    assert_eq!(row.root.span_id, "b");
    assert!(row.root.previews.is_some(), "earliest span keeps previews");
}

/// Three spans: tokens and cost on one, a timeout with error text, an error.
fn mixed_spans() -> Vec<Span> {
    let mut a = span("t1", "a", None, 0);
    a.tokens = Some(TokenUsage {
        prompt: 1,
        completion: 2,
        total: 3,
    });
    a.cost_usd = Some(0.5);
    a.model = Some("m2".to_string());
    a.tags = vec!["z".to_string(), "a".to_string()];
    a.scores = vec![EvalScore {
        name: "q".to_string(),
        value: 0.2,
    }];
    let mut b = span("t1", "b", Some("a"), 5);
    b.status = SpanStatus::Timeout;
    b.model = Some("m1".to_string());
    b.end_time = None;
    b.error = Some("soft failure".to_string());
    b.scores = vec![EvalScore {
        name: "q".to_string(),
        value: 0.9,
    }];
    b.span_type = SpanType::Custom("step".to_string());
    let mut c = span("t1", "c", Some("a"), 7);
    c.status = SpanStatus::Error;
    c.end_time = Some(at(100));
    vec![a, b, c]
}

#[test]
fn totals_follow_the_contract() {
    let row = one_trace(&mixed_spans());
    assert_eq!(row.status, Status::Error);
    assert_eq!(row.error_count, 1);
    assert_eq!(row.span_count, 3);
    assert_eq!(row.tokens, Some(3));
    assert_eq!(row.cost_usd, Some(0.5));
    assert_eq!(row.end_ns, Some(BASE_NS + 100_000_000));
    assert_eq!(row.duration_ns, Some(100_000_000));
    assert_eq!(row.models, vec!["m1", "m2"]);
    assert_eq!(row.tags, vec!["a", "z"]);
    assert_eq!(row.span_types, vec!["custom:step", "llm"]);
    assert_eq!(
        row.scores,
        vec![ScoreSummary {
            name: "q".to_string(),
            min: 0.2,
            max: 0.9,
            count: 2
        }]
    );
    let first_error = row.first_error.expect("first error");
    assert_eq!(first_error.span_id, "b");
    assert_eq!(first_error.message.as_deref(), Some("soft failure"));
}

#[test]
fn missing_tokens_and_cost_stay_null() {
    let row = one_trace(&[span("t1", "a", None, 0)]);
    assert_eq!(row.tokens, None);
    assert_eq!(row.cost_usd, None);
    assert_eq!(row.first_error, None);
}

#[test]
fn merge_counts_a_span_once_and_newest_wins() {
    let mut old_b = span("t1", "b", Some("a"), 5);
    old_b.cost_usd = Some(1.0);
    let old = SummaryTable::from_spans(&[span("t1", "a", None, 0), old_b]).expect("old");
    let mut new_b = span("t1", "b", Some("a"), 5);
    new_b.cost_usd = Some(2.0);
    new_b.status = SpanStatus::Error;
    let new = SummaryTable::from_spans(&[new_b, span("t1", "c", Some("b"), 8)]).expect("new");

    let merged = SummaryTable::merge(&[
        TracePart {
            table: &old,
            trace: 0,
        },
        TracePart {
            table: &new,
            trace: 0,
        },
    ])
    .expect("merge");
    let row = merged.trace_row(0);
    assert_eq!(row.span_count, 3);
    assert_eq!(row.cost_usd, Some(2.0));
    assert_eq!(row.status, Status::Error);
    assert_eq!(row.root.span_id, "a");
    assert!(row.root.previews.is_some());
}

#[test]
fn duplicates_inside_one_layer_keep_the_later_row() {
    let mut first = span("t1", "a", None, 0);
    first.cost_usd = Some(1.0);
    let mut second = span("t1", "a", None, 3);
    second.cost_usd = Some(4.0);
    let table = SummaryTable::from_spans(&[first, second]).expect("table");
    assert_eq!(table.span_count(), 2);
    let row = table.trace_row(0);
    assert_eq!(row.span_count, 1);
    assert_eq!(row.cost_usd, Some(4.0));
    assert_eq!(table.trace_spans(0), &[1]);
}

#[test]
fn previews_cut_at_a_char_boundary() {
    let long = "é".repeat(400);
    let preview = make_preview(Some(&json!(long))).expect("preview");
    assert!(preview.truncated);
    assert_eq!(preview.text.len(), 512);
    let odd = format!("a{}", "é".repeat(400));
    let preview = make_preview(Some(&json!(odd))).expect("preview");
    assert_eq!(preview.text.len(), 511);
    assert!(preview.truncated);

    let object = json!({ "k": "v", "n": [1, 2] });
    let preview = make_preview(Some(&object)).expect("preview");
    assert_eq!(preview.text, serde_json::to_string(&object).expect("json"));
    assert!(!preview.truncated);

    let big = json!({ "k": "x".repeat(10_000) });
    let preview = make_preview(Some(&big)).expect("preview");
    let full = serde_json::to_string(&big).expect("json");
    assert_eq!(preview.text, full[..512]);
    assert!(preview.truncated);

    assert_eq!(make_preview(Some(&serde_json::Value::Null)), None);
    assert_eq!(make_preview(None), None);
    let exact = "x".repeat(512);
    assert_eq!(
        make_preview(Some(&json!(exact))),
        Some(Preview {
            text: exact.clone(),
            truncated: false
        })
    );
}

#[test]
fn extreme_timestamp_durations_saturate_instead_of_overflowing() {
    let mut increasing = span("t1", "a", None, 0);
    increasing.start_time = DateTime::from_timestamp_nanos(i64::MIN);
    increasing.end_time = Some(DateTime::from_timestamp_nanos(i64::MAX));
    let table = SummaryTable::from_spans(&[increasing]).expect("extreme timestamps build");
    assert_eq!(table.trace_duration_ns(0), Some(i64::MAX));
    assert_eq!(table.span_duration_ns(0), Some(i64::MAX));
    let row = table.trace_row(0);
    assert_eq!(row.duration_ns, Some(i64::MAX));
    assert_eq!(row.root.duration_ns, Some(i64::MAX));

    let mut decreasing = span("t1", "a", None, 0);
    decreasing.start_time = DateTime::from_timestamp_nanos(i64::MAX);
    decreasing.end_time = Some(DateTime::from_timestamp_nanos(i64::MIN));
    let table = SummaryTable::from_spans(&[decreasing]).expect("extreme timestamps build");
    assert_eq!(table.trace_duration_ns(0), Some(i64::MIN));
    assert_eq!(table.span_duration_ns(0), Some(i64::MIN));
    let row = table.trace_row(0);
    assert_eq!(row.duration_ns, Some(i64::MIN));
    assert_eq!(row.root.duration_ns, Some(i64::MIN));
}

#[test]
fn codec_round_trips_and_rejects_corruption() {
    let spans = vec![
        span("t2", "a", None, 0),
        span("t1", "b", None, 1),
        span("t1", "c", Some("b"), 2),
    ];
    let table = SummaryTable::from_spans(&spans).expect("table");
    let bytes = table.encode().expect("encode");
    let decoded = SummaryTable::decode(&bytes).expect("decode");
    assert_eq!(decoded, table);
    assert_eq!(decoded.find_trace("t1"), Some(1));
    assert_eq!(decoded.find_trace("t2"), Some(0));
    assert_eq!(decoded.find_trace("t3"), None);

    let mut corrupt = bytes.clone();
    let middle = corrupt.len() / 2;
    corrupt[middle] ^= 0xff;
    assert!(SummaryTable::decode(&corrupt).is_err());
    assert!(SummaryTable::decode(&bytes[..10]).is_err());
}

#[test]
fn from_span_rows_matches_from_spans() {
    let spans = vec![span("t1", "a", None, 0), span("t1", "b", Some("a"), 2)];
    let table = SummaryTable::from_spans(&spans).expect("table");
    let rows: Vec<SpanRow> = (0..2).map(|span| table.span_row(span)).collect();
    let row = TraceRow::from_span_rows("t1", &rows)
        .expect("rows")
        .expect("one trace");
    assert_eq!(row, table.trace_row(0));
    assert_eq!(rows[0], SpanRow::from_span(&spans[0], true).expect("row"));
}

/// Re-frames a modified body with a valid header and checksum, so the
/// structural checks (not the CRC) must catch the damage.
fn reframe(bytes: &[u8], edit_body: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let header = 8 + 4 + 1 + 8;
    let raw_len = u64::from_le_bytes(bytes[13..21].try_into().expect("len")) as usize;
    let mut body = zstd::bulk::decompress(&bytes[header..bytes.len() - 4], raw_len).expect("body");
    edit_body(&mut body);
    let mut out = bytes[..13].to_vec();
    out.extend_from_slice(&(body.len() as u64).to_le_bytes());
    out.extend_from_slice(&zstd::bulk::compress(&body, 1).expect("compress"));
    let crc = crate::crc::checksum(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

#[test]
fn reframing_an_unchanged_body_decodes() {
    let spans = vec![span("t1", "a", None, 0), span("t1", "b", Some("a"), 1)];
    let table = SummaryTable::from_spans(&spans).expect("table");
    let bytes = reframe(&table.encode().expect("encode"), |_| {});
    assert_eq!(SummaryTable::decode(&bytes).expect("decode"), table);
}

proptest::proptest! {
    #[test]
    fn damaged_bodies_with_valid_checksums_never_panic(
        position in proptest::prelude::any::<proptest::sample::Index>(),
        flip in 1u8..=255,
        cut in proptest::prelude::any::<proptest::sample::Index>(),
    ) {
        let mut second = span("t2", "b", Some("zz"), 1);
        second.tags = vec!["x".to_string()];
        second.scores = vec![EvalScore { name: "q".to_string(), value: 1.0 }];
        second.error = Some("bad".to_string());
        let table = SummaryTable::from_spans(&[span("t1", "a", None, 0), second]).expect("table");
        let bytes = table.encode().expect("encode");
        let flipped = reframe(&bytes, |body| {
            let index = position.index(body.len());
            body[index] ^= flip;
        });
        let _ = SummaryTable::decode(&flipped);
        let shortened = reframe(&bytes, |body| {
            let keep = cut.index(body.len());
            body.truncate(keep);
        });
        proptest::prop_assert!(SummaryTable::decode(&shortened).is_err());
    }
}

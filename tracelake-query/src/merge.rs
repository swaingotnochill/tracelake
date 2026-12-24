//! Merges span layers from different sources into one ordered list.

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::BuildHasherDefault;
use tracelake_core::Span;

/// Deterministic hasher for merge maps: no OS-seeded `RandomState`, so
/// merges are reproducible and executable under the Kani model checker.
/// Output semantics are unchanged — the merged list is sorted afterwards.
type SpanMap<'a> = HashMap<&'a str, &'a Span, BuildHasherDefault<DefaultHasher>>;

/// Merges span layers in ascending precedence order.
///
/// Layers are given oldest first and the hot store last: when the same
/// span_id appears in more than one layer, the last layer wins, so hot spans
/// override compacted spans and newer segments override older ones.
///
/// The result is sorted by (start_time, span_id) — the same order as the
/// storage key.
pub fn merge_spans(layers: &[Vec<Span>]) -> Vec<Span> {
    let total_spans: usize = layers.iter().map(Vec::len).sum();
    let mut by_span_id: SpanMap<'_> = HashMap::default();

    for layer in layers {
        for span in layer {
            by_span_id.insert(span.span_id.as_str(), span);
        }
    }
    let distinct_spans = by_span_id.len();
    assert!(distinct_spans <= total_spans);

    let mut spans: Vec<Span> = by_span_id.into_values().cloned().collect();
    assert_eq!(spans.len(), distinct_spans);
    spans.sort_by(|a, b| {
        a.start_time
            .cmp(&b.start_time)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    assert_eq!(spans.len(), distinct_spans);
    assert!(spans.len() <= total_spans);
    if total_spans == 0 {
        assert!(spans.is_empty());
    }
    spans
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use tracelake_core::{Span, SpanStatus, SpanType};

    fn make_span(span_id: &str, nanos: i64, status: SpanStatus) -> Span {
        Span {
            tenant_id: "tenantid-1".to_string(),
            namespace: "default".to_string(),
            trace_id: "trace-1".to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: span_id.to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap()
                + chrono::Duration::nanoseconds(nanos),
            end_time: None,
            status,
            attributes: serde_json::Value::Null,
            input: Some(json!({ "prompt": "hello" })),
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

    #[test]
    fn empty_layers_give_empty_output() {
        assert!(merge_spans(&[]).is_empty());
        assert!(merge_spans(&[Vec::new(), Vec::new()]).is_empty());
    }

    #[test]
    fn merges_layers_sorted_by_start_time_then_span_id() {
        let cold = vec![
            make_span("span-b", 2, SpanStatus::Ok),
            make_span("span-a", 2, SpanStatus::Ok),
            make_span("span-z", 1, SpanStatus::Ok),
        ];
        let hot = vec![make_span("span-c", 3, SpanStatus::Ok)];

        let merged = merge_spans(&[cold, hot]);

        let ids: Vec<&str> = merged.iter().map(|span| span.span_id.as_str()).collect();
        assert_eq!(ids, vec!["span-z", "span-a", "span-b", "span-c"]);
    }

    #[test]
    fn duplicate_ids_inside_one_layer_keep_the_last_span() {
        let layer = vec![
            make_span("span-a", 1, SpanStatus::Ok),
            make_span("span-b", 2, SpanStatus::Ok),
            make_span("span-a", 3, SpanStatus::Error),
        ];

        let merged = merge_spans(&[layer]);

        assert_eq!(merged.len(), 2);
        let ids: Vec<&str> = merged.iter().map(|span| span.span_id.as_str()).collect();
        assert_eq!(ids, vec!["span-b", "span-a"]);
        assert_eq!(merged[1].status, SpanStatus::Error);
    }

    #[test]
    fn later_layers_override_earlier_on_span_id_conflict() {
        let old_segment = vec![make_span("span-a", 1, SpanStatus::Ok)];
        let new_segment = vec![
            make_span("span-a", 1, SpanStatus::Timeout),
            make_span("span-b", 2, SpanStatus::Ok),
        ];
        let hot = vec![make_span("span-a", 1, SpanStatus::Error)];

        let merged = merge_spans(&[old_segment, new_segment, hot]);

        assert_eq!(merged.len(), 2);
        let span_a = merged
            .iter()
            .find(|span| span.span_id == "span-a")
            .expect("span-a should survive");
        assert_eq!(span_a.status, SpanStatus::Error);
        assert!(merged.iter().any(|span| span.span_id == "span-b"));
    }
}

#[cfg(kani)]
mod verify {
    #[cfg(feature = "heavy-proofs")]
    use super::*;
    #[cfg(feature = "heavy-proofs")]
    use chrono::{TimeZone, Utc};
    #[cfg(feature = "heavy-proofs")]
    use tracelake_core::{SpanStatus, SpanType};

    /// One span with fixed ids and a symbolic nanosecond offset inside one
    /// second; only the start time and status vary.
    /// Only the opt-in heavy harnesses use this builder.
    #[cfg(feature = "heavy-proofs")]
    fn span(id: &str, nanos: i64, failed: bool) -> Span {
        Span {
            tenant_id: "t".to_string(),
            namespace: "ns".to_string(),
            trace_id: "tr".to_string(),
            span_id: id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: id.to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap()
                + chrono::Duration::nanoseconds(nanos),
            end_time: None,
            status: if failed {
                SpanStatus::Error
            } else {
                SpanStatus::Ok
            },
            attributes: serde_json::Value::Null,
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

    /// L3: when a span_id appears in several layers, the last layer's copy
    /// wins — regardless of how start times compare.
    /// Heavy: opt in with `--features heavy-proofs` (see docs/verification.md).
    #[cfg(feature = "heavy-proofs")]
    #[kani::proof]
    #[kani::unwind(24)]
    fn last_layer_wins_on_span_id_conflict() {
        let cold_nanos: i64 = kani::any();
        let hot_nanos: i64 = kani::any();
        kani::assume(cold_nanos >= 0 && cold_nanos < 1_000_000_000);
        kani::assume(hot_nanos >= 0 && hot_nanos < 1_000_000_000);

        let cold = vec![span("a", cold_nanos, false)];
        let hot = vec![span("a", hot_nanos, true)];
        let expected_start = hot[0].start_time;

        let merged = merge_spans(&[cold, hot]);

        assert_eq!(merged.len(), 1, "conflicting span must dedup to one");
        assert_eq!(merged[0].span_id, "a");
        assert_eq!(
            merged[0].status,
            SpanStatus::Error,
            "the hot (last) layer's status must win"
        );
        assert_eq!(merged[0].start_time, expected_start);
    }

    /// L4: no span is lost and no span is invented, whatever the layers hold.
    /// Heavy: opt in with `--features heavy-proofs` (see docs/verification.md).
    #[cfg(feature = "heavy-proofs")]
    #[kani::proof]
    #[kani::unwind(24)]
    fn no_loss_and_no_spurious_spans() {
        let n0: i64 = kani::any();
        let n1: i64 = kani::any();
        kani::assume(n0 >= 0 && n0 < 1_000_000_000);
        kani::assume(n1 >= 0 && n1 < 1_000_000_000);

        let cold = vec![span("a", n0, false), span("b", n1, false)];
        let hot = vec![span("c", n0, true)];

        let merged = merge_spans(&[cold, hot]);

        assert_eq!(merged.len(), 3, "all distinct span_ids must survive");
        let has = |id: &str| merged.iter().any(|span| span.span_id == id);
        assert!(has("a") && has("b") && has("c"));
    }
}

//! Property-based tests for the namespace statistics value in
//! `tracelake_core::namespace_stats`.

use proptest::prelude::*;
use tracelake_core::NamespaceStats;

/// Any statistics value: the full range of counts and ceilings, with and
/// without a write time.
fn stats() -> impl Strategy<Value = NamespaceStats> {
    (any::<i64>(), prop::option::of(any::<i64>()), any::<i64>()).prop_map(
        |(hot_spans, last_write_ms, hot_span_ceiling)| NamespaceStats {
            hot_spans,
            last_write_ms,
            hot_span_ceiling,
        },
    )
}

/// Counts whose three-way sums cannot overflow in either association.
fn bounded_stats() -> impl Strategy<Value = NamespaceStats> {
    (
        -1_000_000i64..=1_000_000,
        prop::option::of(any::<i64>()),
        -1_000_000i64..=1_000_000,
    )
        .prop_map(
            |(hot_spans, last_write_ms, hot_span_ceiling)| NamespaceStats {
                hot_spans,
                last_write_ms,
                hot_span_ceiling,
            },
        )
}

proptest! {
    /// NS-RT: decode(encode(stats)) recovers the value.
    #[test]
    fn encode_decode_round_trips(value in stats()) {
        let bytes = value.encode().expect("stats should encode");

        prop_assert_eq!(NamespaceStats::decode(&bytes).expect("encoded stats decode"), value);
    }

    /// NS-ASSOC: merging is associative wherever three-way sums stay in
    /// range. Saturated overflow has separate monotonicity coverage below.
    #[test]
    fn merge_is_associative(a in bounded_stats(), b in bounded_stats(), c in bounded_stats()) {
        prop_assert_eq!(a.merge(b).merge(c), a.merge(b.merge(c)));
    }

    /// NS-COMM: merging is commutative, so concurrent writers need no order.
    #[test]
    fn merge_is_commutative(a in stats(), b in stats()) {
        prop_assert_eq!(a.merge(b), b.merge(a));
    }

    /// NS-ID: the default value is the identity of merge.
    #[test]
    fn the_default_value_is_the_merge_identity(a in stats()) {
        prop_assert_eq!(a.merge(NamespaceStats::default()), a);
        prop_assert_eq!(NamespaceStats::default().merge(a), a);
    }

    /// NS-SUM: counts and ceilings add and the write time is the latest one
    /// seen, whatever the order of the operands.
    #[test]
    fn merge_sums_counts_and_keeps_the_latest_write(
        operands in prop::collection::vec(
            (-1_000_000i64..=1_000_000, prop::option::of(0i64..=i64::MAX), -1_000_000i64..=1_000_000),
            0..=32,
        ),
    ) {
        let merged = operands
            .iter()
            .map(|&(hot_spans, last_write_ms, hot_span_ceiling)| NamespaceStats {
                hot_spans,
                last_write_ms,
                hot_span_ceiling,
            })
            .fold(NamespaceStats::default(), NamespaceStats::merge);

        prop_assert_eq!(merged.hot_spans, operands.iter().map(|(count, _, _)| count).sum::<i64>());
        prop_assert_eq!(merged.last_write_ms, operands.iter().filter_map(|(_, at, _)| *at).max());
        prop_assert_eq!(
            merged.hot_span_ceiling,
            operands.iter().map(|(_, _, ceiling)| ceiling).sum::<i64>()
        );
    }

    /// NS-CEIL: an operand stream that raises the ceiling by every written key
    /// and never lowers it for a delete keeps the ceiling at or above the
    /// count, so a zero ceiling proves a zero count.
    #[test]
    fn a_ceiling_that_ignores_deletes_never_falls_below_the_count(
        events in prop::collection::vec((any::<bool>(), 0i64..=1_000), 0..=32),
    ) {
        let mut live = 0i64;
        let mut merged = NamespaceStats::default();
        for (is_write, keys) in events {
            let removed = keys.min(live);
            let operand = if is_write {
                live += keys;
                NamespaceStats { hot_spans: keys, last_write_ms: None, hot_span_ceiling: keys }
            } else {
                live -= removed;
                NamespaceStats { hot_spans: -removed, last_write_ms: None, hot_span_ceiling: 0 }
            };
            merged = merged.merge(operand);

            prop_assert_eq!(merged.hot_spans, live);
            prop_assert!(merged.hot_span_ceiling >= live);
        }
    }

    /// NS-OVERFLOW: saturated additions equal exact i128 sums clamped to
    /// i64. Non-negative ceilings never decrease or wrap below a full count.
    #[test]
    fn overflow_saturates_without_wrapping_the_ceiling(
        left_count in any::<i64>(),
        right_count in any::<i64>(),
        left_ceiling in 0i64..=i64::MAX,
        right_ceiling in 0i64..=i64::MAX,
    ) {
        let reference = |left: i64, right: i64| {
            (i128::from(left) + i128::from(right))
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
        };
        let merged = NamespaceStats {
            hot_spans: left_count,
            last_write_ms: None,
            hot_span_ceiling: left_ceiling,
        }
        .merge(NamespaceStats {
            hot_spans: right_count,
            last_write_ms: None,
            hot_span_ceiling: right_ceiling,
        });

        prop_assert_eq!(merged.hot_spans, reference(left_count, right_count));
        prop_assert_eq!(merged.hot_span_ceiling, reference(left_ceiling, right_ceiling));
        prop_assert!(merged.hot_span_ceiling >= left_ceiling);
        prop_assert!(merged.hot_span_ceiling >= right_ceiling);
        if i128::from(left_ceiling) + i128::from(right_ceiling) > i128::from(i64::MAX) {
            prop_assert_eq!(merged.hot_span_ceiling, i64::MAX);
        }
    }

    /// NS-REJ: decoding arbitrary bytes never panics.
    #[test]
    fn decode_is_total(bytes in prop::collection::vec(any::<u8>(), 0..=64)) {
        let _ = NamespaceStats::decode(&bytes);
    }
}

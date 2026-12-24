//! Per-namespace write statistics kept in the hot store next to the keys they
//! describe.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Errors returned when a stored namespace statistics value cannot be read or
/// written.
#[derive(Debug, Error)]
pub enum NamespaceStatsError {
    #[error("namespace statistics value is not valid: {0}")]
    Invalid(#[from] serde_json::Error),
}

/// Write statistics of one (tenant, namespace).
///
/// A stored value is the merge of every operand written for the namespace, so
/// one operand is a change: signed numbers of hot span keys and, when the
/// write should count as one, the server clock at that moment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceStats {
    /// Span keys the namespace holds in the hot store. Signed because it is a
    /// sum of increments and decrements.
    #[serde(default)]
    pub hot_spans: i64,
    /// Server clock at the last write the namespace accepted, in milliseconds
    /// since the Unix epoch. `None` until a write is recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_write_ms: Option<i64>,
    /// Upper bound on the span keys the namespace holds in the hot store.
    /// Writes raise it by the keys they write, deletes never lower it, and a
    /// recount sets it to the exact count. Addition saturates instead of
    /// wrapping, so overflow cannot make a populated namespace look empty.
    /// It is therefore never below the true count, and zero means the hot
    /// store holds no span of the namespace.
    #[serde(default)]
    pub hot_span_ceiling: i64,
}

impl NamespaceStats {
    /// Combines two statistics: saturated span counts and ceilings add and the
    /// later write time wins. The operation is associative for merges whose
    /// sums stay in range, commutative, and the default value is its identity.
    /// Saturated overflow intentionally loses exact regrouping information.
    pub fn merge(self, other: Self) -> Self {
        Self {
            hot_spans: self.hot_spans.saturating_add(other.hot_spans),
            last_write_ms: self.last_write_ms.max(other.last_write_ms),
            hot_span_ceiling: self.hot_span_ceiling.saturating_add(other.hot_span_ceiling),
        }
    }

    /// Serializes the statistics as the JSON value stored in the hot store.
    pub fn encode(&self) -> Result<Vec<u8>, NamespaceStatsError> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Reads statistics back from a stored value.
    pub fn decode(bytes: &[u8]) -> Result<Self, NamespaceStatsError> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[cfg(kani)]
mod verify {
    use super::*;

    fn any_stats() -> NamespaceStats {
        NamespaceStats {
            hot_spans: kani::any(),
            last_write_ms: kani::any(),
            hot_span_ceiling: kani::any(),
        }
    }

    /// Proves merge is associative when every operand is small enough that
    /// either grouping's sums are exact. Saturated overflow is covered
    /// separately by unit and property tests.
    #[kani::proof]
    fn merge_is_associative() {
        let a = any_stats();
        let b = any_stats();
        let c = any_stats();
        for stats in [a, b, c] {
            kani::assume((-1_000_000..=1_000_000).contains(&stats.hot_spans));
            kani::assume((-1_000_000..=1_000_000).contains(&stats.hot_span_ceiling));
        }

        assert_eq!(a.merge(b).merge(c), a.merge(b.merge(c)));
    }

    /// Proves merge is commutative for every count and write time.
    #[kani::proof]
    fn merge_is_commutative() {
        let a = any_stats();
        let b = any_stats();

        assert_eq!(a.merge(b), b.merge(a));
    }

    /// Proves the default value is the identity of merge.
    #[kani::proof]
    fn the_default_value_is_the_merge_identity() {
        let a = any_stats();

        assert_eq!(a.merge(NamespaceStats::default()), a);
        assert_eq!(NamespaceStats::default().merge(a), a);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merging_adds_counts_and_keeps_the_later_write() {
        let earlier = NamespaceStats {
            hot_spans: 3,
            last_write_ms: Some(1_000),
            hot_span_ceiling: 3,
        };
        let compaction = NamespaceStats {
            hot_spans: -2,
            last_write_ms: None,
            hot_span_ceiling: 0,
        };

        let merged = earlier.merge(compaction);

        assert_eq!(merged.hot_spans, 1);
        assert_eq!(merged.last_write_ms, Some(1_000));
        assert_eq!(merged.hot_span_ceiling, 3);
        assert_eq!(
            merged
                .merge(NamespaceStats {
                    hot_spans: 0,
                    last_write_ms: Some(900),
                    hot_span_ceiling: 0,
                })
                .last_write_ms,
            Some(1_000)
        );
    }

    #[test]
    fn overflow_saturates_counts_and_keeps_the_ceiling_conservative() {
        let merged = NamespaceStats {
            hot_spans: i64::MAX,
            last_write_ms: Some(1),
            hot_span_ceiling: i64::MAX,
        }
        .merge(NamespaceStats {
            hot_spans: 1,
            last_write_ms: Some(2),
            hot_span_ceiling: 1,
        });
        assert_eq!(merged.hot_spans, i64::MAX);
        assert_eq!(merged.hot_span_ceiling, i64::MAX);
        assert_eq!(merged.last_write_ms, Some(2));

        let negative = NamespaceStats {
            hot_spans: i64::MIN,
            last_write_ms: None,
            hot_span_ceiling: i64::MIN,
        }
        .merge(NamespaceStats {
            hot_spans: -1,
            last_write_ms: None,
            hot_span_ceiling: -1,
        });
        assert_eq!(negative.hot_spans, i64::MIN);
        assert_eq!(negative.hot_span_ceiling, i64::MIN);
    }

    #[test]
    fn a_value_round_trips_and_omits_an_unknown_write_time() {
        let unknown = NamespaceStats {
            hot_spans: 7,
            last_write_ms: None,
            hot_span_ceiling: 9,
        };
        let bytes = unknown.encode().expect("stats should encode");

        assert_eq!(bytes, br#"{"hot_spans":7,"hot_span_ceiling":9}"#);
        assert_eq!(
            NamespaceStats::decode(&bytes).expect("stats should decode"),
            unknown
        );
    }

    #[test]
    fn a_malformed_value_is_refused() {
        assert!(NamespaceStats::decode(b"not json").is_err());
        assert!(NamespaceStats::decode(br#"{"hot_spans":"many"}"#).is_err());
    }
}

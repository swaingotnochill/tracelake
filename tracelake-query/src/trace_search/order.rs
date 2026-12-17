//! The total order search results are listed in, and the keyset position a
//! cursor names in it.
//!
//! Results are ordered by one value in the requested direction. A trace
//! without the value (no end time, no cost, no tokens, no score) comes after
//! every trace that has one, in both directions. Ties, and traces without a
//! value, are ordered by trace id ascending. Two traces never compare equal,
//! so every trace has exactly one position and a cursor can resume after it.

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

use super::request::SortOrder;

/// One trace's value for the requested sort. All values of one search have
/// the same variant: times, durations, and token counts are integers, costs
/// and scores are floats.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum SortValue {
    /// An integer value: nanoseconds or a token count.
    Int(i64),
    /// A floating-point value: a cost or a score.
    Float(f64),
}

impl SortValue {
    /// Compares two values of a search. Floats use their total order, so the
    /// result is consistent even for values no filter would produce.
    pub fn compare(&self, other: &Self) -> Ordering {
        match (self, other) {
            (SortValue::Int(left), SortValue::Int(right)) => left.cmp(right),
            (SortValue::Float(left), SortValue::Float(right)) => left.total_cmp(right),
            (SortValue::Int(_), SortValue::Float(_)) => Ordering::Less,
            (SortValue::Float(_), SortValue::Int(_)) => Ordering::Greater,
        }
    }
}

/// A trace's place in the result order: its sort value and its id.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SortKey {
    /// The sort value; `None` sorts last.
    pub value: Option<SortValue>,
    /// The tie breaker.
    pub trace_id: String,
}

/// Compares two positions in the result order for one sort direction.
pub fn compare_keys(
    order: SortOrder,
    (left_value, left_id): (Option<&SortValue>, &str),
    (right_value, right_id): (Option<&SortValue>, &str),
) -> Ordering {
    let by_value = match (left_value, right_value) {
        (Some(left), Some(right)) => match order {
            SortOrder::Asc => left.compare(right),
            SortOrder::Desc => right.compare(left),
        },
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    };
    by_value.then_with(|| left_id.cmp(right_id))
}

impl SortKey {
    /// Compares this position with another under `order`.
    pub fn compare(&self, other: &SortKey, order: SortOrder) -> Ordering {
        compare_keys(
            order,
            (self.value.as_ref(), &self.trace_id),
            (other.value.as_ref(), &other.trace_id),
        )
    }
}

/// Keeps the `limit` first entries strictly after `after` (all entries when
/// it is `None`), in order, and says how many entries follow `after` in
/// all. Runs in linear time plus the sort of the page.
pub fn page_after<T>(
    mut entries: Vec<T>,
    key: impl Fn(&T) -> (Option<&SortValue>, &str),
    order: SortOrder,
    after: Option<&SortKey>,
    limit: usize,
) -> (Vec<T>, usize) {
    if let Some(after) = after {
        entries.retain(|entry| {
            compare_keys(order, key(entry), (after.value.as_ref(), &after.trace_id))
                == Ordering::Greater
        });
    }
    let remaining = entries.len();
    let compare = |left: &T, right: &T| compare_keys(order, key(left), key(right));
    if entries.len() > limit && limit > 0 {
        entries.select_nth_unstable_by(limit - 1, compare);
        entries.truncate(limit);
    }
    entries.sort_unstable_by(compare);
    entries.truncate(limit);
    (entries, remaining)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(value: Option<i64>, id: &str) -> SortKey {
        SortKey {
            value: value.map(SortValue::Int),
            trace_id: id.to_string(),
        }
    }

    #[test]
    fn values_order_by_direction_with_missing_values_last() {
        let keys = [
            key(Some(3), "c"),
            key(None, "a"),
            key(Some(1), "b"),
            key(Some(3), "a"),
        ];
        let mut asc = keys.to_vec();
        asc.sort_by(|a, b| a.compare(b, SortOrder::Asc));
        let ids: Vec<_> = asc.iter().map(|k| (k.value, k.trace_id.as_str())).collect();
        assert_eq!(
            ids,
            vec![
                (Some(SortValue::Int(1)), "b"),
                (Some(SortValue::Int(3)), "a"),
                (Some(SortValue::Int(3)), "c"),
                (None, "a")
            ]
        );
        let mut desc = keys.to_vec();
        desc.sort_by(|a, b| a.compare(b, SortOrder::Desc));
        let ids: Vec<_> = desc.iter().map(|k| k.trace_id.as_str()).collect();
        assert_eq!(ids, vec!["a", "c", "b", "a"]);
        assert_eq!(desc[3].value, None);
    }

    #[test]
    fn float_values_compare_by_total_order() {
        let low = SortValue::Float(0.25);
        let high = SortValue::Float(1.5);
        assert_eq!(low.compare(&high), Ordering::Less);
        assert_eq!(high.compare(&high), Ordering::Equal);
    }

    #[test]
    fn pages_walk_every_entry_exactly_once() {
        let keys: Vec<SortKey> = (0..57)
            .map(|n| key((n % 5 != 0).then_some(n % 7), &format!("t{n:03}")))
            .collect();
        for order in [SortOrder::Asc, SortOrder::Desc] {
            let mut all = keys.clone();
            all.sort_by(|a, b| a.compare(b, order));
            let mut walked = Vec::new();
            let mut after: Option<SortKey> = None;
            loop {
                let (page, _) = page_after(
                    keys.clone(),
                    |k| (k.value.as_ref(), k.trace_id.as_str()),
                    order,
                    after.as_ref(),
                    10,
                );
                if page.is_empty() {
                    break;
                }
                after = page.last().cloned();
                walked.extend(page);
            }
            assert_eq!(walked, all);
        }
    }

    #[test]
    fn a_page_without_a_cursor_starts_at_the_first_entry() {
        let keys = vec![key(Some(2), "x"), key(Some(9), "y"), key(None, "z")];
        let (page, remaining) = page_after(
            keys,
            |k| (k.value.as_ref(), k.trace_id.as_str()),
            SortOrder::Desc,
            None,
            2,
        );
        assert_eq!(remaining, 3);
        let ids: Vec<_> = page.iter().map(|k| k.trace_id.as_str()).collect();
        assert_eq!(ids, vec!["y", "x"]);
    }
}

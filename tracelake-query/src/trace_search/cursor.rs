//! Opaque keyset cursors.
//!
//! A cursor names the last trace of a page by its sort value and trace id,
//! and carries a fingerprint of the filters and sort it was made for. It is
//! plain data: the same page over the same data always yields the same
//! cursor, and a cursor can be resumed on any server process. A cursor from
//! a different search, or one that does not decode, is a client error.

use serde::{Deserialize, Serialize};

use super::order::{SortKey, SortValue};
use super::request::{SearchFilters, SortSpec};
use crate::trace_fetch::QueryError;

/// Cursor format version.
const CURSOR_VERSION: u32 = 1;

/// FNV-1a 64-bit offset basis.
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// FNV-1a 64-bit prime.
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Longest cursor text accepted; a real cursor is a few hundred characters.
const MAX_CURSOR_CHARS: usize = 8 * 1024;

/// The decoded content of a cursor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct CursorBody {
    /// Format version.
    v: u32,
    /// Fingerprint of the filters and sort, hex.
    f: String,
    /// Sort value of the last trace: `i:<int>`, `f:<f64 bits hex>`, or `n`.
    k: String,
    /// Trace id of the last trace.
    t: String,
}

/// Fingerprint of a search's filters and sort: FNV-1a over their canonical
/// JSON, so it is stable across processes and releases.
pub fn fingerprint(filters: &SearchFilters, sort: &SortSpec) -> Result<u64, QueryError> {
    let bytes = serde_json::to_vec(&(filters, sort))
        .map_err(|error| invalid(format!("search cannot be fingerprinted: {error}")))?;
    Ok(bytes.iter().fold(FNV_OFFSET, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(FNV_PRIME)
    }))
}

/// Encodes the position after `key` for the search with `fingerprint`.
pub fn encode_cursor(fingerprint: u64, key: &SortKey) -> String {
    let body = CursorBody {
        v: CURSOR_VERSION,
        f: format!("{fingerprint:016x}"),
        k: encode_value(key.value.as_ref()),
        t: key.trace_id.clone(),
    };
    // Serializing a struct of strings cannot fail.
    let json = serde_json::to_vec(&body).unwrap_or_default();
    json.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Decodes a cursor made by [`encode_cursor`] for the same search.
pub fn decode_cursor(text: &str, fingerprint: u64) -> Result<SortKey, QueryError> {
    let body = decode_body(text).ok_or_else(|| invalid("cursor is not valid"))?;
    if body.v != CURSOR_VERSION {
        return Err(invalid("cursor is not valid"));
    }
    if body.f != format!("{fingerprint:016x}") {
        return Err(invalid(
            "cursor was made for different filters or sort; start again without a cursor",
        ));
    }
    let value = decode_value(&body.k).ok_or_else(|| invalid("cursor is not valid"))?;
    Ok(SortKey {
        value,
        trace_id: body.t,
    })
}

fn decode_body(text: &str) -> Option<CursorBody> {
    if text.len() > MAX_CURSOR_CHARS || !text.len().is_multiple_of(2) {
        return None;
    }
    let bytes: Option<Vec<u8>> = (0..text.len())
        .step_by(2)
        .map(|at| {
            text.get(at..at + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
        })
        .collect();
    serde_json::from_slice(&bytes?).ok()
}

fn encode_value(value: Option<&SortValue>) -> String {
    match value {
        None => "n".to_string(),
        Some(SortValue::Int(value)) => format!("i:{value}"),
        Some(SortValue::Float(value)) => format!("f:{:016x}", value.to_bits()),
    }
}

fn decode_value(text: &str) -> Option<Option<SortValue>> {
    if text == "n" {
        return Some(None);
    }
    if let Some(int) = text.strip_prefix("i:") {
        return int.parse().ok().map(|value| Some(SortValue::Int(value)));
    }
    let bits = u64::from_str_radix(text.strip_prefix("f:")?, 16).ok()?;
    Some(Some(SortValue::Float(f64::from_bits(bits))))
}

fn invalid(reason: impl Into<String>) -> QueryError {
    QueryError::InvalidQuery {
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace_search::request::SortBy;

    fn key(value: Option<SortValue>) -> SortKey {
        SortKey {
            value,
            trace_id: "trace-\u{e9}\"x".to_string(),
        }
    }

    #[test]
    fn cursors_round_trip_every_value_kind() {
        for value in [
            None,
            Some(SortValue::Int(-5)),
            Some(SortValue::Int(i64::MAX)),
            Some(SortValue::Float(0.1 + 0.2)),
        ] {
            let text = encode_cursor(42, &key(value));
            assert_eq!(
                decode_cursor(&text, 42).expect("cursor decodes"),
                key(value)
            );
            assert_eq!(
                text,
                encode_cursor(42, &key(value)),
                "cursors are deterministic"
            );
        }
    }

    #[test]
    fn a_cursor_for_another_search_is_refused() {
        let text = encode_cursor(1, &key(None));
        let error = decode_cursor(&text, 2).expect_err("fingerprint differs");
        assert!(error.to_string().contains("different filters or sort"));
    }

    #[test]
    fn garbage_cursors_are_refused() {
        for text in ["", "zz", "abc", "7b7d", &"00".repeat(MAX_CURSOR_CHARS)] {
            assert!(
                decode_cursor(text, 0).is_err(),
                "{text:?} should be refused"
            );
        }
    }

    #[test]
    fn the_fingerprint_follows_filters_and_sort() {
        let filters = SearchFilters::default();
        let sort = SortSpec::default();
        let base = fingerprint(&filters, &sort).expect("fingerprint");
        assert_eq!(base, fingerprint(&filters, &sort).expect("fingerprint"));
        let by_cost = SortSpec {
            by: SortBy::Cost,
            ..SortSpec::default()
        };
        assert_ne!(base, fingerprint(&filters, &by_cost).expect("fingerprint"));
        let with_model = SearchFilters {
            models: vec!["m".to_string()],
            ..SearchFilters::default()
        };
        assert_ne!(base, fingerprint(&with_model, &sort).expect("fingerprint"));
    }
}

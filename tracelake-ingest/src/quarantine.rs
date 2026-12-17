//! Where a writer puts hot-store entries it cannot read.
//!
//! The start-up load of a writer reads every span and trace tombstone. An
//! entry it cannot read (a damaged value, a value under the wrong key, a key
//! that is no span or tombstone key) must not stop the server, and must not
//! be destroyed either. The load moves it, key and value, under the
//! quarantine root, where no scan of spans, records, tombstones or
//! statistics reaches it, and where [`crate::TraceLakeDb::quarantined`]
//! lists it.
//!
//! A quarantine key is `v1/q/{moved_at_ms}/{original key}`: the root, the
//! time of the load that moved the entry as 20 zero-padded digits of
//! milliseconds since the UNIX epoch, a slash, and the original key byte for
//! byte. The time keeps the keys of two loads apart, so an entry that turns
//! up under a key quarantined before does not replace the earlier bytes.

/// First path segment of every quarantine key. It shares no prefix with the
/// span, record, tombstone or statistics roots of `tracelake-core`.
pub(crate) const QUARANTINE_ROOT: &[u8] = b"v1/q/";

/// Digits of the time in a quarantine key.
const TIME_WIDTH: usize = 20;

/// One entry the start-up load of a writer moved out of the way because it
/// could not read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantinedEntry {
    /// The key the entry was stored under.
    pub key: Vec<u8>,
    /// The bytes that were stored under it, unchanged.
    pub value: Vec<u8>,
    /// Server clock when the entry was moved, in milliseconds since the
    /// UNIX epoch.
    pub moved_at_ms: i64,
}

/// The quarantine key of an entry moved at `moved_at_ms`.
pub(crate) fn quarantine_key(moved_at_ms: i64, key: &[u8]) -> Vec<u8> {
    let time = format!("{:0width$}/", moved_at_ms.max(0), width = TIME_WIDTH);
    [QUARANTINE_ROOT, time.as_bytes(), key].concat()
}

/// Reads one stored quarantine entry back. A key under the root that does
/// not have the shape [`quarantine_key`] writes, which this code never
/// stores, is returned whole with a time of zero rather than hidden.
pub(crate) fn quarantined_entry(stored_key: &[u8], value: &[u8]) -> QuarantinedEntry {
    let rest = stored_key
        .strip_prefix(QUARANTINE_ROOT)
        .unwrap_or(stored_key);
    let timed = rest.split_at_checked(TIME_WIDTH).and_then(|(time, key)| {
        let moved_at_ms = std::str::from_utf8(time).ok()?.parse().ok()?;
        Some((moved_at_ms, key.strip_prefix(b"/")?))
    });
    let (moved_at_ms, key) = timed.unwrap_or((0, rest));
    QuarantinedEntry {
        key: key.to_vec(),
        value: value.to_vec(),
        moved_at_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracelake_core::{
        namespace_stats_marker_key, namespace_stats_prefix, record_root_prefix, span_root_prefix,
        tombstone_root_prefix,
    };

    #[test]
    fn the_quarantine_root_is_outside_every_other_key_space() {
        let stats = namespace_stats_prefix(None).unwrap();
        let others: [&[u8]; 5] = [
            span_root_prefix(),
            record_root_prefix(),
            tombstone_root_prefix(),
            &stats,
            namespace_stats_marker_key(),
        ];
        for other in others {
            assert!(!other.starts_with(QUARANTINE_ROOT), "{other:?}");
            assert!(!QUARANTINE_ROOT.starts_with(other), "{other:?}");
        }
    }

    #[test]
    fn a_quarantine_key_gives_back_the_original_key_and_time() {
        let originals: [&[u8]; 4] = [
            b"v1/t/acme/ns/prod/tr/t1/sp/00000000000000000001/s1",
            b"v1/d/t/acme/ns/prod/tr/a/b",
            b"v1/t/\xff\x00/odd",
            b"",
        ];
        for original in originals {
            let stored = quarantine_key(1_764_000_000_123, original);
            assert!(stored.starts_with(QUARANTINE_ROOT));
            let entry = quarantined_entry(&stored, b"bytes");
            assert_eq!(entry.key, original);
            assert_eq!(entry.value, b"bytes");
            assert_eq!(entry.moved_at_ms, 1_764_000_000_123);
        }
    }

    #[test]
    fn entries_of_two_loads_have_different_keys() {
        let key = b"v1/t/acme/ns/prod/tr/t1/sp/00000000000000000001/s1";
        assert_ne!(quarantine_key(1, key), quarantine_key(2, key));
    }

    #[test]
    fn a_key_of_another_shape_under_the_root_is_returned_whole() {
        let entry = quarantined_entry(b"v1/q/short", b"x");
        assert_eq!(entry.key, b"short");
        assert_eq!(entry.moved_at_ms, 0);
    }
}

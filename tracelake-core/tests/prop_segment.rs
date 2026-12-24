//! Property-based tests for the segment manifest in
//! `tracelake_core::segment`.

use chrono::{DateTime, Utc};
use proptest::prelude::*;
use tracelake_core::{
    FieldRange, FieldType, RecordStats, SegmentEntry, SegmentFile, SegmentFileKind,
    SegmentManifest, SegmentStats, Tombstone, segment_id,
};

/// Fixed epoch (mid-2026); deltas stay inside RFC3339-safe nanosecond range.
const BASE_NANOS: i64 = 1_780_000_000_000_000_000;

/// Small fixed alphabet for strings (ids, paths).
const STRING_ALPHABET: &[char] = &['a', 'b', 'c', '0', '1', '-'];

/// Bounded arbitrary string: 1..=12 chars.
fn small_string() -> impl Strategy<Value = String> {
    prop::collection::vec(proptest::sample::select(STRING_ALPHABET), 1..=12)
        .prop_map(|chars| chars.into_iter().collect())
}

/// Timestamps within a ±13-day window around the base epoch.
fn datetime() -> impl Strategy<Value = DateTime<Utc>> {
    any::<i64>().prop_map(|delta| DateTime::from_timestamp_nanos(BASE_NANOS + (delta % (1 << 40))))
}

/// Finite f64 that round-trips through JSON (no NaN/inf, bounded precision).
fn rational() -> impl Strategy<Value = f64> {
    (
        any::<i16>(),
        proptest::sample::select([8u32, 16, 64, 256].as_slice()),
    )
        .prop_map(|(num, den)| num as f64 / den as f64)
}

fn stats() -> impl Strategy<Value = SegmentStats> {
    (
        0u64..=100_000,
        0u64..=100_000,
        proptest::option::of(datetime()),
        proptest::option::of(datetime()),
        proptest::option::of(datetime()),
        proptest::option::of(datetime()),
        proptest::option::of(0u64..=10_000),
        proptest::option::of(0u64..=10_000),
        proptest::option::of(rational()),
        proptest::option::of(rational()),
        proptest::option::of(rational()),
        proptest::option::of(rational()),
    )
        .prop_map(
            |(
                trace_count,
                span_count,
                start_time_min,
                start_time_max,
                end_time_min,
                end_time_max,
                latency_ms_min,
                latency_ms_max,
                cost_usd_min,
                cost_usd_max,
                score_min,
                score_max,
            )| {
                SegmentStats {
                    trace_count,
                    span_count,
                    start_time_min,
                    start_time_max,
                    end_time_min,
                    end_time_max,
                    latency_ms_min,
                    latency_ms_max,
                    cost_usd_min,
                    cost_usd_max,
                    score_min,
                    score_max,
                    paths: Default::default(),
                    paths_indexed: false,
                    paths_truncated: false,
                    text_paths: None,
                    ..SegmentStats::default()
                }
            },
        )
}

fn file() -> impl Strategy<Value = SegmentFile> {
    (
        proptest::sample::select(
            [
                SegmentFileKind::TracePack,
                SegmentFileKind::Bloom,
                SegmentFileKind::Stats,
            ]
            .as_slice(),
        ),
        small_string(),
        0u64..=4096,
        any::<u32>(),
    )
        .prop_map(|(kind, path, size_bytes, crc32)| SegmentFile {
            kind,
            path,
            size_bytes,
            crc32,
        })
}

/// Segment ids: either properly formatted (`segment_id(n)`) or junk that can
/// never parse as a numeric suffix.
fn entry_id() -> impl Strategy<Value = String> {
    prop_oneof![
        (0u32..=1_000).prop_map(segment_id),
        prop::collection::vec(proptest::sample::select(['x', 'y', 'z'].as_slice()), 1..=6)
            .prop_map(|chars| chars.into_iter().collect()),
    ]
}

fn field_type() -> impl Strategy<Value = FieldType> {
    prop_oneof![
        Just(FieldType::String),
        Just(FieldType::I64),
        Just(FieldType::F64),
        Just(FieldType::Bool),
        Just(FieldType::Json),
        Just(FieldType::Timestamp),
    ]
}

fn field_range() -> impl Strategy<Value = FieldRange> {
    (
        field_type(),
        prop::option::of(any::<i64>()),
        prop::option::of(0.0f64..1_000.0),
        prop::option::of(small_string()),
        prop::option::of(prop::collection::vec(small_string(), 0..=4)),
    )
        .prop_map(
            |(field_type, i64_min, f64_max, string_min, distinct)| FieldRange {
                i64_min,
                f64_max,
                string_min,
                distinct,
                ..FieldRange::new(field_type)
            },
        )
}

fn record_stats() -> impl Strategy<Value = RecordStats> {
    (
        any::<u32>(),
        0u64..=100_000,
        prop::collection::vec((small_string(), field_range()), 0..=3),
    )
        .prop_map(|(schema_version, record_count, fields)| RecordStats {
            schema_version,
            record_count,
            fields: fields.into_iter().collect(),
        })
}

fn entry() -> impl Strategy<Value = SegmentEntry> {
    (
        entry_id(),
        0u64..=1_000,
        0u64..=100_000,
        prop::collection::vec(file(), 0..=3),
        stats(),
        prop::option::of(record_stats()),
    )
        .prop_map(
            |(segment_id, trace_count, span_count, files, stats, record_stats)| SegmentEntry {
                segment_id,
                trace_count,
                span_count,
                tier: Default::default(),
                files,
                stats,
                record_stats,
            },
        )
}

fn tombstone() -> impl Strategy<Value = Tombstone> {
    (small_string(), any::<i64>()).prop_map(|(id, deleted_at_ns)| Tombstone { id, deleted_at_ns })
}

fn manifest() -> impl Strategy<Value = SegmentManifest> {
    (
        1u32..=3,
        small_string(),
        small_string(),
        prop::option::of(small_string()),
        prop::option::of(small_string()),
        prop::collection::vec(small_string(), 0..=2),
        prop::collection::vec(tombstone(), 0..=3),
        0u32..=20,
        prop::collection::vec(entry(), 0..=4),
    )
        .prop_map(
            |(
                version,
                tenant_id,
                namespace,
                table,
                watermark,
                hot_deletes_pending,
                deleted,
                highest_segment_number,
                segments,
            )| {
                SegmentManifest {
                    version,
                    tenant_id,
                    namespace,
                    table,
                    generation: 0,
                    owner: String::new(),
                    watermark,
                    hot_deletes_pending,
                    deleted,
                    highest_segment_number,
                    segments,
                }
            },
        )
}

proptest! {
    /// M-RT: manifests round-trip through JSON with exact equality, None
    /// stats fields omitted and defaulted back.
    #[test]
    fn manifests_round_trip_through_json_with_equality(m in manifest()) {
        let encoded = serde_json::to_string(&m).expect("manifests serialize");
        let decoded: SegmentManifest =
            serde_json::from_str(&encoded).expect("manifest JSON parses back");
        prop_assert_eq!(decoded, m);
    }

    /// M-NEXT: next_segment_number is the highest numeric suffix plus one,
    /// and 1 for an empty manifest; junk ids never affect it.
    #[test]
    fn next_segment_number_is_max_suffix_plus_one(
        numbers in prop::collection::vec(0u32..=15, 0..=6),
        junk in prop::collection::vec(entry_id(), 0..=3),
    ) {
        let mut distinct: Vec<u32> = numbers;
        distinct.sort_unstable();
        distinct.dedup();

        let expected = distinct.last().map_or(1, |max| max + 1);

        let mut m = SegmentManifest::new("tenant-1", "default");
        prop_assert_eq!(m.next_segment_number(), Ok(1), "empty manifest starts at 1");

        for number in &distinct {
            m.segments.push(SegmentEntry {
                segment_id: segment_id(*number),
                trace_count: 1,
                span_count: 1,
                tier: Default::default(),
                files: Vec::new(),
                stats: SegmentStats::default(),
                record_stats: None,
            });
        }
        prop_assert_eq!(m.next_segment_number(), Ok(expected));

        // Junk ids (unparseable suffixes) leave the numbering unchanged.
        let junk_ids: Vec<String> = junk
            .into_iter()
            .filter(|id| !id.contains('-'))
            .collect();
        for id in &junk_ids {
            m.segments.push(SegmentEntry {
                segment_id: id.clone(),
                trace_count: 1,
                span_count: 1,
                tier: Default::default(),
                files: Vec::new(),
                stats: SegmentStats::default(),
                record_stats: None,
            });
        }
        prop_assert_eq!(m.next_segment_number(), Ok(expected));
    }

    /// M-ONCE: a segment number is given out once. Each step is one
    /// published generation: it drops some of the segments the last one
    /// named (a rewrite after deletes can drop the newest, or all), adds
    /// segments numbered by next_segment_number, and records its numbers as
    /// a publish does. No number is ever given to two segments, and the
    /// next number is above every number named so far.
    #[test]
    fn a_segment_number_is_given_out_once(
        steps in prop::collection::vec(
            (prop::collection::vec(any::<prop::sample::Index>(), 0..=4), 0usize..=3),
            1..=12,
        ),
    ) {
        let mut m = SegmentManifest::new("tenant-1", "default");
        let mut given = std::collections::BTreeSet::new();

        for (dropped, added) in steps {
            for index in dropped {
                if !m.segments.is_empty() {
                    m.segments.remove(index.index(m.segments.len()));
                }
            }
            for _ in 0..added {
                let number = m
                    .next_segment_number()
                    .expect("bounded generated segment numbers advance");
                prop_assert!(given.insert(number), "number {} was given out twice", number);
                m.segments.push(SegmentEntry {
                    segment_id: segment_id(number),
                    trace_count: 1,
                    span_count: 1,
                    tier: Default::default(),
                    files: Vec::new(),
                    stats: SegmentStats::default(),
                    record_stats: None,
                });
            }
            m.record_segment_numbers();

            let highest = given.last().copied().unwrap_or(0);
            prop_assert_eq!(m.highest_segment_number, highest);
            prop_assert_eq!(m.next_segment_number(), Ok(highest + 1));
        }
    }
}

/// M-ID: segment_id formatting holds for every number in the six-digit
/// domain, exhaustively.
#[test]
fn segment_id_formats_every_number_up_to_six_digits() {
    for number in 0..=999_999u32 {
        assert_eq!(
            segment_id(number),
            format!("segment-{number:06}"),
            "formatting broke at {number}"
        );
    }
}

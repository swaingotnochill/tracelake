use crate::path_index::{PathComparison, PathScalar, PathStats};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Different schemas must not share packs, so the manifest records the table it
/// belongs to; trace manifests leave it unset.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SegmentManifest {
    /// Manifest format version.
    pub version: u32,
    pub tenant_id: String,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// Fencing generation. Every successful publish increments it.
    #[serde(default)]
    pub generation: u64,
    /// Identity of the compactor that produced this generation.
    #[serde(default)]
    pub owner: String,
    /// Last storage key compacted for this namespace or table. A later
    /// compaction only reads keys above it, so records are not copied twice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watermark: Option<String>,
    /// Deleted trace or record ids. A tombstone kept here masks copies that
    /// still live in older segments.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted: Vec<Tombstone>,
    /// Every published segment, oldest first.
    pub segments: Vec<SegmentEntry>,
}

/// Storage tier for one segment. Hot and warm packs may be cached on local
/// disk; cold packs are read from object storage only.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SegmentTier {
    #[default]
    Hot,
    Warm,
    Cold,
}

impl SegmentTier {
    /// Whether a reader may keep a local copy of this segment's packs.
    pub fn is_cached(self) -> bool {
        !matches!(self, SegmentTier::Cold)
    }
}

/// One compacted segment: one trace pack plus its sidecar files.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SegmentEntry {
    /// Segment id, e.g. `segment-000001`; also the file name stem.
    pub segment_id: String,
    pub trace_count: u64,
    pub span_count: u64,
    /// Storage tier. Older manifests default to `hot`.
    #[serde(default)]
    pub tier: SegmentTier,
    /// Files belonging to this segment, with sizes and checksums.
    pub files: Vec<SegmentFile>,
    /// Embedded stats so the planner can prune without extra reads.
    pub stats: SegmentStats,
    /// Set for record segments, absent for trace segments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_stats: Option<RecordStats>,
}

/// One file inside a segment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SegmentFile {
    pub kind: SegmentFileKind,
    /// Full object path from the store root.
    pub path: String,
    pub size_bytes: u64,
    pub crc32: u32,
}

/// Kinds of files a segment may contain. Parquet columns and the text index
/// join in Steps 7 and 8.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SegmentFileKind {
    TracePack,
    RecordPack,
    Bloom,
    Stats,
    Text,
    Columns,
    Paths,
    PathDirectory,
}

impl SegmentFileKind {
    /// File name extension for this kind.
    pub fn extension(self) -> &'static str {
        match self {
            SegmentFileKind::TracePack => "tracepack",
            SegmentFileKind::RecordPack => "recordpack",
            SegmentFileKind::Bloom => "bloom",
            SegmentFileKind::Stats => "stats",
            SegmentFileKind::Text => "text",
            SegmentFileKind::Columns => "columns",
            SegmentFileKind::Paths => "paths",
            SegmentFileKind::PathDirectory => "pathdir",
        }
    }
}

/// Min/max ranges over a segment's spans, used to skip whole segments when a
/// query's filters cannot overlap.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SegmentStats {
    pub trace_count: u64,
    pub span_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time_min: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time_max: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_time_min: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_time_max: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_ms_min: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_ms_max: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd_min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd_max: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score_min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score_max: Option<f64>,
    /// Bounds for custom paths, keyed by canonical path.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub paths: BTreeMap<String, PathStats>,
    /// Whether this segment carries a complete path index. Older segments and
    /// record segments have none, so a missing path cannot prune them.
    #[serde(default, skip_serializing_if = "is_false")]
    pub paths_indexed: bool,
    /// Whether the path-count budget stopped indexing this segment.
    #[serde(default, skip_serializing_if = "is_false")]
    pub paths_truncated: bool,
    /// Declared attribute paths stored in the text index. `None` means every
    /// attribute was indexed; `Some(paths)` means only those paths were.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_paths: Option<Vec<String>>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl SegmentStats {
    /// Whether a segment can contain a document matching one path predicate.
    ///
    /// A segment without a complete path index never prunes. A path absent from
    /// a complete index cannot match. A path present in a truncated index still
    /// uses its own bounds.
    pub fn path_may_match(
        &self,
        path: &str,
        comparison: PathComparison,
        value: &PathScalar,
    ) -> bool {
        if let Some(stats) = self.paths.get(path) {
            return stats.may_match(comparison, value);
        }
        !self.paths_indexed || self.paths_truncated
    }

    /// Whether a segment can contain the path at all.
    pub fn path_may_exist(&self, path: &str) -> bool {
        if let Some(stats) = self.paths.get(path) {
            return stats.present > 0;
        }
        !self.paths_indexed || self.paths_truncated
    }
}

/// Per-field bounds over one record segment, plus the schema shape the segment
/// was written under. The query planner skips a segment when a filter cannot
/// overlap these bounds, so it never reads the pack.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RecordStats {
    /// Registry version the segment was written under.
    #[serde(default)]
    pub schema_version: u32,
    pub record_count: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, FieldRange>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldRange {
    /// Type the bounds were computed from. Bounds never prune across a type.
    pub field_type: crate::schema::FieldType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub i64_min: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub i64_max: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub f64_min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub f64_max: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub string_min: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub string_max: Option<String>,
    /// All distinct values, recorded only while the count stays under
    /// [`MAX_TRACKED_DISTINCT_VALUES`]. Enables exact equality pruning on the
    /// low-cardinality fields queries filter on (task, model, status).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distinct: Option<Vec<String>>,
}

impl FieldRange {
    pub fn new(field_type: crate::schema::FieldType) -> Self {
        Self {
            field_type,
            i64_min: None,
            i64_max: None,
            f64_min: None,
            f64_max: None,
            string_min: None,
            string_max: None,
            distinct: None,
        }
    }
}

/// Distinct-value lists beyond this size cost more to store than the pack read
/// they would save.
pub const MAX_TRACKED_DISTINCT_VALUES: usize = 64;

/// One deleted trace or record. Later timestamps win during a merge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tombstone {
    pub id: String,
    pub deleted_at_ns: i64,
}

impl SegmentManifest {
    /// Adds or refreshes tombstones. Ids already present keep the newer
    /// timestamp.
    pub fn apply_tombstones(&mut self, tombstones: &[Tombstone]) {
        for tombstone in tombstones {
            match self
                .deleted
                .iter_mut()
                .find(|existing| existing.id == tombstone.id)
            {
                Some(existing) => {
                    existing.deleted_at_ns = existing.deleted_at_ns.max(tombstone.deleted_at_ns);
                }
                None => self.deleted.push(tombstone.clone()),
            }
        }
    }

    /// Creates an empty manifest for one (tenant, namespace).
    pub fn new(tenant_id: impl Into<String>, namespace: impl Into<String>) -> Self {
        Self {
            version: 1,
            tenant_id: tenant_id.into(),
            namespace: namespace.into(),
            table: None,
            generation: 0,
            owner: String::new(),
            watermark: None,
            deleted: Vec::new(),
            segments: Vec::new(),
        }
    }

    pub fn new_table(
        tenant_id: impl Into<String>,
        namespace: impl Into<String>,
        table: impl Into<String>,
    ) -> Self {
        Self {
            table: Some(table.into()),
            ..Self::new(tenant_id, namespace)
        }
    }

    /// Next free segment number: the highest existing suffix plus one.
    pub fn next_segment_number(&self) -> u32 {
        self.segments
            .iter()
            .filter_map(|entry| entry.segment_id.rsplit('-').next())
            .filter_map(|suffix| suffix.parse::<u32>().ok())
            .max()
            .unwrap_or(0)
            + 1
    }
}

/// Formats a segment number as its id, e.g. `1` -> `segment-000001`.
pub fn segment_id(number: u32) -> String {
    format!("segment-{number:06}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::path_index::{PathComparison, PathScalar, PathStats};
    use crate::path_schema::PathType;
    use chrono::Utc;

    fn example_entry(segment_id: &str) -> SegmentEntry {
        SegmentEntry {
            segment_id: segment_id.to_string(),
            trace_count: 2,
            span_count: 20,
            tier: Default::default(),
            files: vec![SegmentFile {
                kind: SegmentFileKind::TracePack,
                path: format!("base/tenant/default/{segment_id}.tracepack"),
                size_bytes: 1024,
                crc32: 0xdead_beef,
            }],
            stats: SegmentStats {
                trace_count: 2,
                span_count: 20,
                start_time_min: Some(
                    DateTime::parse_from_rfc3339("2026-06-16T10:00:00Z")
                        .unwrap()
                        .with_timezone(&Utc),
                ),
                start_time_max: Some(
                    DateTime::parse_from_rfc3339("2026-06-16T11:00:00Z")
                        .unwrap()
                        .with_timezone(&Utc),
                ),
                end_time_min: None,
                end_time_max: None,
                latency_ms_min: Some(10),
                latency_ms_max: Some(5_000),
                cost_usd_min: Some(0.001),
                cost_usd_max: Some(0.5),
                score_min: None,
                score_max: None,
                paths: BTreeMap::new(),
                paths_indexed: false,
                paths_truncated: false,
                text_paths: None,
            },
            record_stats: None,
        }
    }

    #[test]
    fn manifest_round_trips_through_json() {
        let mut manifest = SegmentManifest::new("tenant-1", "default");
        manifest.segments.push(example_entry("segment-000001"));
        manifest.segments.push(example_entry("segment-000002"));

        let encoded = serde_json::to_string(&manifest).expect("manifest should encode");
        let decoded: SegmentManifest =
            serde_json::from_str(&encoded).expect("manifest should decode");

        assert_eq!(decoded, manifest);
        assert_eq!(decoded.table, None);
    }

    #[test]
    fn table_manifest_round_trips_with_record_stats() {
        let mut entry = example_entry("segment-000001");
        entry.record_stats = Some(RecordStats {
            schema_version: 3,
            record_count: 2,
            fields: BTreeMap::from([(
                "score".to_string(),
                FieldRange {
                    field_type: crate::schema::FieldType::F64,
                    f64_min: Some(0.25),
                    f64_max: Some(0.75),
                    distinct: Some(vec!["gsm8k".to_string()]),
                    ..FieldRange::new(crate::schema::FieldType::F64)
                },
            )]),
        });

        let mut manifest = SegmentManifest::new_table("tenant-1", "default", "eval_samples");
        manifest.segments.push(entry);

        let encoded = serde_json::to_string(&manifest).expect("manifest should encode");
        let decoded: SegmentManifest =
            serde_json::from_str(&encoded).expect("manifest should decode");

        assert_eq!(decoded, manifest);
        assert_eq!(decoded.table.as_deref(), Some("eval_samples"));
    }

    #[test]
    fn empty_record_stats_fields_are_omitted() {
        let stats = RecordStats {
            record_count: 1,
            ..RecordStats::default()
        };

        let value = serde_json::to_value(stats).expect("stats should encode");
        assert!(value.get("fields").is_none());
        assert!(value.get("schema_version").is_some());
    }

    #[test]
    fn path_stats_prune_only_when_the_index_is_complete() {
        let mut stats = SegmentStats {
            span_count: 10,
            paths_indexed: true,
            ..SegmentStats::default()
        };
        stats.paths.insert(
            "attributes.score".to_string(),
            PathStats {
                field_type: PathType::I64,
                present: 10,
                min: Some(PathScalar::I64(1)),
                max: Some(PathScalar::I64(5)),
            },
        );

        assert!(stats.path_may_match("attributes.score", PathComparison::Eq, &PathScalar::I64(3)));
        assert!(!stats.path_may_match("attributes.score", PathComparison::Eq, &PathScalar::I64(9)));
        assert!(!stats.path_may_match(
            "attributes.absent",
            PathComparison::Eq,
            &PathScalar::I64(3)
        ));

        stats.paths_indexed = false;
        assert!(stats.path_may_match("attributes.absent", PathComparison::Eq, &PathScalar::I64(3)));

        stats.paths_indexed = true;
        stats.paths_truncated = true;
        assert!(stats.path_may_match("attributes.absent", PathComparison::Eq, &PathScalar::I64(3)));
        assert!(!stats.path_may_match("attributes.score", PathComparison::Eq, &PathScalar::I64(9)));
    }

    #[test]
    fn empty_stats_fields_are_omitted_and_default_back() {
        let stats = SegmentStats {
            trace_count: 1,
            span_count: 1,
            start_time_min: None,
            start_time_max: None,
            end_time_min: None,
            end_time_max: None,
            latency_ms_min: None,
            latency_ms_max: None,
            cost_usd_min: None,
            cost_usd_max: None,
            score_min: None,
            score_max: None,
            paths: BTreeMap::new(),
            paths_indexed: false,
            paths_truncated: false,
            text_paths: None,
        };

        let value = serde_json::to_value(&stats).expect("stats should encode");
        assert!(value.get("latency_ms_min").is_none());

        let decoded: SegmentStats = serde_json::from_value(value).expect("stats should decode");
        assert_eq!(decoded, stats);
    }

    #[test]
    fn next_segment_number_follows_the_highest_suffix() {
        let mut manifest = SegmentManifest::new("tenant-1", "default");
        assert_eq!(manifest.next_segment_number(), 1);

        manifest.segments.push(example_entry("segment-000007"));
        manifest.segments.push(example_entry("segment-000002"));

        assert_eq!(manifest.next_segment_number(), 8);
        assert_eq!(segment_id(manifest.next_segment_number()), "segment-000008");
    }
}

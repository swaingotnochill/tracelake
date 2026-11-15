use crate::bloom_writer::build_segment_bloom;
use crate::manifest_writer::{publish_manifest, read_manifest};
use crate::stats_writer::build_segment_stats;
use slatedb::object_store::{ObjectStore, path::Path};
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use thiserror::Error;
use tracelake_core::{
    BloomFilter, SegmentEntry, SegmentFile, SegmentFileKind, SegmentManifest, SegmentTier, Span,
    Tombstone, TombstoneKey, Trace, decode_tombstone_key, decode_trace_pack,
    encode_span_storage_key, encode_trace_pack,
};
use tracelake_ingest::TraceLakeDb;

/// Errors returned by the compaction pipeline.
#[derive(Debug, Error)]
pub enum CompactError {
    #[error("identifier is not path safe: {0}")]
    Key(#[from] tracelake_core::KeyError),

    #[error("hot store scan failed: {0}")]
    Scan(#[from] tracelake_ingest::IngestError),

    #[error("trace pack encode failed: {0}")]
    Pack(#[from] tracelake_core::TracePackError),

    #[error("record pack failed: {0}")]
    RecordPack(#[from] tracelake_core::RecordPackError),

    #[error("record does not match its schema: {0}")]
    Record(#[from] tracelake_core::RecordError),

    #[error("schema shape is invalid: {0}")]
    Schema(#[from] tracelake_core::SchemaError),

    #[error("schema cannot evolve: {0}")]
    Evolution(#[from] tracelake_core::EvolutionError),

    #[error("path schema is invalid: {0}")]
    PathSchema(#[from] tracelake_core::PathSchemaError),

    #[error("path index failed: {0}")]
    PathIndex(#[from] tracelake_core::PathIndexError),

    #[error("manifest generation conflict: expected {expected}, found {actual}")]
    ManifestConflict { expected: u64, actual: u64 },

    #[error("hot store is read-only in this process")]
    ReadOnly,

    #[error("text index failed: {0}")]
    Text(#[from] crate::text_indexer::TextIndexError),

    #[error("column file failed: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),

    #[error("bloom filter failed: {0}")]
    Bloom(#[from] tracelake_core::BloomError),

    #[error("parquet failed: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    #[error("table '{table}' has no registered schema")]
    SchemaNotFound { table: String },

    #[error("segment {segment_id} lists no record pack")]
    MissingRecordPack { segment_id: String },

    #[error("serialization failed: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("object store io failed: {0}")]
    ObjectStore(#[from] slatedb::object_store::Error),
}

/// All traces for one (tenant, namespace) pair; each group becomes one trace
/// pack.
#[derive(Debug, Clone)]
pub struct TraceGroup {
    pub tenant_id: String,
    pub namespace: String,
    pub traces: Vec<Trace>,
}

/// Splits a group at trace boundaries so one segment does not grow without a
/// bound. A trace larger than `max_spans` stays intact.
fn split_group<'a>(group: &'a TraceGroup, max_spans: usize) -> Vec<Cow<'a, TraceGroup>> {
    if max_spans == usize::MAX {
        return vec![Cow::Borrowed(group)];
    }

    let mut chunks = Vec::new();
    let mut current = TraceGroup {
        tenant_id: group.tenant_id.clone(),
        namespace: group.namespace.clone(),
        traces: Vec::new(),
    };
    let mut spans = 0;

    for trace in &group.traces {
        let trace_spans = trace.spans.len();
        if spans > 0 && spans + trace_spans > max_spans {
            chunks.push(Cow::Owned(current));
            current = TraceGroup {
                tenant_id: group.tenant_id.clone(),
                namespace: group.namespace.clone(),
                traces: Vec::new(),
            };
            spans = 0;
        }
        current.traces.push(trace.clone());
        spans += trace_spans;
    }

    if !current.traces.is_empty() {
        chunks.push(Cow::Owned(current));
    }
    chunks
}

/// The storage key of the last span in a chunk, used as the next watermark.
fn chunk_watermark(group: &TraceGroup) -> Option<String> {
    let span = group.traces.last()?.spans.last()?;
    let key = encode_span_storage_key(span).ok()?;
    Some(String::from_utf8_lossy(&key).into_owned())
}

/// Groups spans, already in storage key order, into one [`TraceGroup`] per
/// (tenant, namespace) run and one [`Trace`] per trace_id run inside it.
///
/// The grouping walks the input once and relies on the key order: every
/// change of tenant, namespace, or trace_id starts a new group or trace.
pub fn group_spans(spans: Vec<Span>) -> Vec<TraceGroup> {
    let mut groups: Vec<TraceGroup> = Vec::new();

    for span in spans {
        let same_group = groups
            .last()
            .is_some_and(|g| g.tenant_id == span.tenant_id && g.namespace == span.namespace);

        if !same_group {
            groups.push(TraceGroup {
                tenant_id: span.tenant_id.clone(),
                namespace: span.namespace.clone(),
                traces: Vec::new(),
            });
        }

        if let Some(group) = groups.last_mut() {
            let same_trace = group
                .traces
                .last()
                .is_some_and(|t| t.trace_id == span.trace_id);

            if !same_trace {
                group.traces.push(Trace {
                    tenant_id: span.tenant_id.clone(),
                    namespace: span.namespace.clone(),
                    trace_id: span.trace_id.clone(),
                    spans: Vec::new(),
                });
            }

            if let Some(trace) = group.traces.last_mut() {
                trace.spans.push(span);
            }
        }
    }

    groups
}

/// Hot trace tombstones grouped by (tenant, namespace), with storage keys.
type NamespaceTombstones = HashMap<(String, String), Vec<(Vec<u8>, Tombstone)>>;

fn tombstone_values(tombstones: &[(Vec<u8>, Tombstone)]) -> Vec<Tombstone> {
    tombstones
        .iter()
        .map(|(_, tombstone)| tombstone.clone())
        .collect()
}

fn tombstone_keys(tombstones: &[(Vec<u8>, Tombstone)]) -> Vec<Vec<u8>> {
    tombstones.iter().map(|(key, _)| key.clone()).collect()
}

fn deleted_ids(tombstones: &NamespaceTombstones) -> HashMap<(String, String), HashSet<String>> {
    tombstones
        .iter()
        .map(|(namespace, values)| {
            (
                namespace.clone(),
                values
                    .iter()
                    .map(|(_, tombstone)| tombstone.id.clone())
                    .collect(),
            )
        })
        .collect()
}

/// Compacts the hot store into segments on an object store.
///
/// Each compaction writes one segment per (tenant, namespace): a trace pack,
/// a bloom filter, and stats, then publishes the manifest with a single PUT.
/// Step 4 assumes one compactor per namespace; concurrent compactors would
/// need manifest coordination.
pub struct Compactor {
    store: Arc<dyn ObjectStore>,
    base_path: String,
    owner: String,
    max_spans_per_segment: usize,
    max_segments_per_pass: usize,
    tier: SegmentTier,
}

impl Compactor {
    /// Creates a compactor writing under one base path, e.g.
    /// `tracelake/segments`.
    pub fn new(store: Arc<dyn ObjectStore>, base_path: impl Into<String>) -> Self {
        Self {
            store,
            base_path: base_path.into(),
            owner: crate::owner_token(),
            max_spans_per_segment: usize::MAX,
            max_segments_per_pass: usize::MAX,
            tier: SegmentTier::Hot,
        }
    }

    /// Sets the storage tier recorded on segments this compactor publishes.
    pub fn with_tier(mut self, tier: SegmentTier) -> Self {
        self.tier = tier;
        self
    }

    /// Bounds one segment by span count, splitting at trace boundaries. A
    /// single trace larger than the bound stays in one segment.
    pub fn with_max_spans_per_segment(mut self, max_spans: usize) -> Self {
        self.max_spans_per_segment = if max_spans == 0 {
            usize::MAX
        } else {
            max_spans
        };
        self
    }

    /// Bounds one compaction pass by published segments. Remaining traces stay
    /// hot for the next pass.
    pub fn with_max_segments_per_pass(mut self, max_segments: usize) -> Self {
        self.max_segments_per_pass = if max_segments == 0 {
            usize::MAX
        } else {
            max_segments
        };
        self
    }

    /// Compacts every span written since the last compaction, applies
    /// tombstones, and returns the segments written, one per namespace.
    pub async fn compact(&self, db: &TraceLakeDb) -> Result<Vec<SegmentEntry>, CompactError> {
        let tombstones = self.collect_tombstones(db).await?;
        let deleted = deleted_ids(&tombstones);
        let (groups, _) = self.collect_pending(db, &deleted).await?;

        let mut written = Vec::new();
        let mut handled: HashSet<(String, String)> = HashSet::new();

        'groups: for group in &groups {
            let namespace = (group.tenant_id.clone(), group.namespace.clone());
            let namespace_tombstones = tombstones
                .get(&namespace)
                .map(Vec::as_slice)
                .unwrap_or_default();

            for chunk in split_group(group, self.max_spans_per_segment) {
                let watermark = chunk_watermark(&chunk);
                written.push(
                    self.compact_group(
                        db,
                        chunk.as_ref(),
                        watermark.as_deref(),
                        namespace_tombstones,
                    )
                    .await?,
                );
                handled.insert(namespace.clone());
                if written.len() >= self.max_segments_per_pass {
                    break 'groups;
                }
            }
        }

        for (namespace, namespace_tombstones) in &tombstones {
            if handled.contains(namespace) {
                continue;
            }
            self.persist_tombstones(db, namespace, namespace_tombstones)
                .await?;
        }

        Ok(written)
    }

    /// Hot trace tombstones grouped by namespace, with their storage keys.
    async fn collect_tombstones(
        &self,
        db: &TraceLakeDb,
    ) -> Result<NamespaceTombstones, CompactError> {
        let mut tombstones: NamespaceTombstones = HashMap::new();

        for (key, tombstone) in db.scan_all_tombstones().await? {
            if let TombstoneKey::Trace {
                tenant_id,
                namespace,
                ..
            } = decode_tombstone_key(&key)?
            {
                tombstones
                    .entry((tenant_id, namespace))
                    .or_default()
                    .push((key, tombstone));
            }
        }

        Ok(tombstones)
    }

    /// Reads spans above each namespace's watermark and below no tombstone, and
    /// groups the survivors. The last key kept per namespace becomes the next
    /// watermark.
    async fn collect_pending(
        &self,
        db: &TraceLakeDb,
        deleted: &HashMap<(String, String), HashSet<String>>,
    ) -> Result<(Vec<TraceGroup>, HashMap<(String, String), String>), CompactError> {
        let mut known: HashMap<(String, String), Option<String>> = HashMap::new();
        let mut last: HashMap<(String, String), String> = HashMap::new();
        let mut kept = Vec::new();

        for (key, span) in db.scan_all_spans_with_keys().await? {
            let namespace = (span.tenant_id.clone(), span.namespace.clone());

            if deleted
                .get(&namespace)
                .is_some_and(|ids| ids.contains(&span.trace_id))
            {
                continue;
            }

            if !known.contains_key(&namespace) {
                let manifest = read_manifest(
                    &self.store,
                    &self.base_path,
                    &span.tenant_id,
                    &span.namespace,
                )
                .await?;
                known.insert(
                    namespace.clone(),
                    manifest.and_then(|manifest| manifest.watermark),
                );
            }

            if let Some(watermark) = known.get(&namespace).and_then(Option::as_deref)
                && key.as_str() <= watermark
            {
                continue;
            }

            last.insert(namespace, key);
            kept.push(span);
        }

        Ok((group_spans(kept), last))
    }

    /// Persists tombstones for a namespace with no new spans, then removes the
    /// hot tombstone keys.
    async fn persist_tombstones(
        &self,
        db: &TraceLakeDb,
        namespace: &(String, String),
        tombstones: &[(Vec<u8>, Tombstone)],
    ) -> Result<(), CompactError> {
        let (tenant_id, namespace_name) = namespace;
        let mut manifest = read_manifest(&self.store, &self.base_path, tenant_id, namespace_name)
            .await?
            .unwrap_or_else(|| SegmentManifest::new(tenant_id, namespace_name));

        manifest.apply_tombstones(&tombstone_values(tombstones));
        manifest.owner = self.owner.clone();
        publish_manifest(&self.store, &self.base_path, &manifest).await?;

        db.delete_keys(&tombstone_keys(tombstones)).await?;
        self.rewrite_segments(db, tenant_id, namespace_name).await?;
        Ok(())
    }

    async fn compact_group(
        &self,
        db: &TraceLakeDb,
        group: &TraceGroup,
        watermark: Option<&str>,
        tombstones: &[(Vec<u8>, Tombstone)],
    ) -> Result<SegmentEntry, CompactError> {
        let mut manifest = read_manifest(
            &self.store,
            &self.base_path,
            &group.tenant_id,
            &group.namespace,
        )
        .await?
        .unwrap_or_else(|| SegmentManifest::new(&group.tenant_id, &group.namespace));

        let segment_id = tracelake_core::segment_id(manifest.next_segment_number());
        let entry = self.write_segment_files(group, &segment_id).await?;

        manifest.segments.push(entry.clone());
        manifest.watermark = watermark.map(str::to_string);
        manifest.apply_tombstones(&tombstone_values(tombstones));
        manifest.owner = self.owner.clone();
        publish_manifest(&self.store, &self.base_path, &manifest).await?;

        let keys = group
            .traces
            .iter()
            .flat_map(|trace| trace.spans.iter())
            .map(encode_span_storage_key)
            .collect::<Result<Vec<_>, _>>()?;
        db.delete_keys(&keys).await?;
        db.delete_keys(&tombstone_keys(tombstones)).await?;

        self.rewrite_segments(db, &group.tenant_id, &group.namespace)
            .await?;

        Ok(entry)
    }

    /// Writes every file of one segment and returns its manifest entry.
    async fn write_segment_files(
        &self,
        group: &TraceGroup,
        segment_id: &str,
    ) -> Result<SegmentEntry, CompactError> {
        let pack_file = self
            .put_file(
                group,
                segment_id,
                SegmentFileKind::TracePack,
                encode_trace_pack(&group.traces)?,
            )
            .await?;

        let bloom_file = self
            .put_file(
                group,
                segment_id,
                SegmentFileKind::Bloom,
                build_segment_bloom(group),
            )
            .await?;

        let spans: Vec<Span> = group
            .traces
            .iter()
            .flat_map(|trace| trace.spans.iter().cloned())
            .collect();
        let path_index = tracelake_core::PathIndex::from_spans(&spans)?;
        let schema = crate::read_path_schema(
            &self.store,
            &self.base_path,
            &group.tenant_id,
            &group.namespace,
            "spans",
        )
        .await?;
        let materialized: BTreeSet<String> = schema
            .as_ref()
            .map(|schema| {
                schema
                    .paths
                    .values()
                    .filter(|path| {
                        path.materialize
                            && path.path.starts_with("attributes.")
                            && !path.path.contains("[]")
                            && path.field_type.is_ordered()
                    })
                    .map(|path| path.path.clone())
                    .collect()
            })
            .unwrap_or_default();
        // A namespace with a schema indexes only the attribute paths declared
        // for full-text search. A namespace without one indexes every
        // attribute, which preserves the pre-declaration behavior.
        let text_paths: Option<BTreeSet<String>> = schema.as_ref().map(|schema| {
            schema
                .paths
                .values()
                .filter(|path| path.full_text_search && path.path.starts_with("attributes."))
                .map(|path| path.path.clone())
                .collect()
        });
        let text_file = self
            .put_file(
                group,
                segment_id,
                SegmentFileKind::Text,
                crate::text_indexer::build_text_index_with_paths(
                    &group.traces,
                    text_paths.as_ref(),
                )?,
            )
            .await?;
        let columns_file = self
            .put_file(
                group,
                segment_id,
                SegmentFileKind::Columns,
                crate::column_writer::encode_parquet(
                    &crate::column_writer::build_span_batch_with_paths(
                        &spans,
                        &path_index,
                        &materialized,
                    )?,
                )?,
            )
            .await?;

        let (paths_bytes, path_directory) = path_index.encode_with_directory()?;
        let paths_file = self
            .put_file(group, segment_id, SegmentFileKind::Paths, paths_bytes)
            .await?;
        let path_directory_file = self
            .put_file(
                group,
                segment_id,
                SegmentFileKind::PathDirectory,
                path_directory.encode()?,
            )
            .await?;

        let mut stats = build_segment_stats(group);
        stats.paths = path_index.stats();
        stats.paths_indexed = true;
        stats.paths_truncated = path_index.truncated;
        stats.text_paths = text_paths.map(|paths| paths.into_iter().collect());
        let stats_file = self
            .put_file(
                group,
                segment_id,
                SegmentFileKind::Stats,
                serde_json::to_vec(&stats)?,
            )
            .await?;

        Ok(SegmentEntry {
            segment_id: segment_id.to_string(),
            trace_count: stats.trace_count,
            span_count: stats.span_count,
            tier: self.tier,
            files: vec![
                pack_file,
                bloom_file,
                stats_file,
                text_file,
                columns_file,
                paths_file,
                path_directory_file,
            ],
            stats,
            record_stats: None,
        })
    }

    /// Rewrites segments that still hold tombstoned traces, then deletes the
    /// old files. A segment that becomes empty is removed from the manifest.
    async fn rewrite_segments(
        &self,
        db: &TraceLakeDb,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<(), CompactError> {
        let Some(mut manifest) =
            read_manifest(&self.store, &self.base_path, tenant_id, namespace).await?
        else {
            return Ok(());
        };
        if manifest.deleted.is_empty() {
            return Ok(());
        }

        let deleted: HashSet<String> = manifest
            .deleted
            .iter()
            .map(|tombstone| tombstone.id.clone())
            .collect();
        let mut next_segment = manifest.next_segment_number();
        let mut segments = Vec::with_capacity(manifest.segments.len());
        let mut removed_files = Vec::new();
        let mut changed = false;

        for entry in &manifest.segments {
            if !self.segment_may_hold(entry, &deleted).await? {
                segments.push(entry.clone());
                continue;
            }

            let traces = self.read_pack_traces(entry, tenant_id, namespace).await?;
            let kept: Vec<Trace> = traces
                .into_iter()
                .filter(|trace| !deleted.contains(&trace.trace_id))
                .collect();

            if kept.is_empty() {
                removed_files.extend(entry.files.iter().map(|file| file.path.clone()));
                changed = true;
                continue;
            }

            let segment_id = tracelake_core::segment_id(next_segment);
            next_segment += 1;
            let group = TraceGroup {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                traces: kept,
            };
            let replacement = self.write_segment_files(&group, &segment_id).await?;
            removed_files.extend(entry.files.iter().map(|file| file.path.clone()));
            segments.push(replacement);
            changed = true;
        }

        // A tombstone is needed only while a hot copy can still reappear in a
        // read. Rewritten and retained segments can no longer hold the id:
        // a segment whose bloom named it was rewritten, and a bloom negative
        // means it cannot contain the id. Keep tombstones that still mask a
        // hot copy; drop the rest.
        let hot_traces: HashSet<String> = db
            .get_namespace_spans(tenant_id, namespace)
            .await?
            .into_iter()
            .map(|span| span.trace_id)
            .collect();
        let before = manifest.deleted.len();
        manifest
            .deleted
            .retain(|tombstone| hot_traces.contains(&tombstone.id));
        if manifest.deleted.len() != before {
            changed = true;
        }

        if !changed {
            return Ok(());
        }

        manifest.segments = segments;
        manifest.owner = self.owner.clone();
        publish_manifest(&self.store, &self.base_path, &manifest).await?;
        self.delete_files(&removed_files).await?;

        Ok(())
    }

    /// Whether a segment's bloom filter names any tombstoned trace. A segment
    /// without a bloom file is always rewritten.
    async fn segment_may_hold(
        &self,
        entry: &SegmentEntry,
        deleted: &HashSet<String>,
    ) -> Result<bool, CompactError> {
        let Some(bloom_file) = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Bloom)
        else {
            return Ok(true);
        };

        let bytes = self
            .store
            .get(&Path::from(bloom_file.path.as_str()))
            .await?
            .bytes()
            .await?;
        let bloom = BloomFilter::decode(&bytes)?;

        Ok(deleted
            .iter()
            .any(|trace_id| bloom.contains(trace_id.as_bytes())))
    }

    async fn read_pack_traces(
        &self,
        entry: &SegmentEntry,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<Vec<Trace>, CompactError> {
        let pack_file = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .ok_or_else(|| CompactError::MissingRecordPack {
                segment_id: entry.segment_id.clone(),
            })?;
        let bytes = self
            .store
            .get(&Path::from(pack_file.path.as_str()))
            .await?
            .bytes()
            .await?;
        let pack = decode_trace_pack(&bytes)?;

        pack.trace_ids()?
            .into_iter()
            .map(|trace_id| {
                let spans = pack.read_trace(&trace_id)?.unwrap_or_default();
                Ok(Trace {
                    tenant_id: tenant_id.to_string(),
                    namespace: namespace.to_string(),
                    trace_id,
                    spans,
                })
            })
            .collect()
    }

    async fn delete_files(&self, paths: &[String]) -> Result<(), CompactError> {
        for path in paths {
            match self.store.delete(&Path::from(path.as_str())).await {
                Ok(()) => {}
                Err(slatedb::object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }

        Ok(())
    }

    /// Writes one segment file and returns its manifest record.
    async fn put_file(
        &self,
        group: &TraceGroup,
        segment_id: &str,
        kind: SegmentFileKind,
        bytes: Vec<u8>,
    ) -> Result<SegmentFile, CompactError> {
        let path = format!(
            "{}/{}/{}/{segment_id}.{}",
            self.base_path,
            group.tenant_id,
            group.namespace,
            kind.extension()
        );
        let crc32 = crc32fast::hash(&bytes);
        let size_bytes = bytes.len() as u64;

        self.store
            .put(&Path::from(path.as_str()), bytes.into())
            .await?;

        Ok(SegmentFile {
            kind,
            path,
            size_bytes,
            crc32,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use tracelake_core::{PathComparison, PathIndex, PathScalar, Span, SpanStatus, SpanType};
    use tracelake_ingest::TraceLakeDb;

    fn make_span(
        tenant_id: &str,
        namespace: &str,
        trace_id: &str,
        span_id: &str,
        second: u32,
    ) -> Span {
        Span {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: span_id.to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, second).unwrap(),
            end_time: None,
            status: SpanStatus::Ok,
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

    /// (tenant, namespace, [(trace_id, [span_id])]) per group.
    type GroupsSummary<'a> = Vec<(&'a str, &'a str, Vec<(&'a str, Vec<&'a str>)>)>;

    fn summarize(groups: &[TraceGroup]) -> GroupsSummary<'_> {
        groups
            .iter()
            .map(|g| {
                (
                    g.tenant_id.as_str(),
                    g.namespace.as_str(),
                    g.traces
                        .iter()
                        .map(|t| {
                            (
                                t.trace_id.as_str(),
                                t.spans
                                    .iter()
                                    .map(|s| s.span_id.as_str())
                                    .collect::<Vec<_>>(),
                            )
                        })
                        .collect::<Vec<_>>(),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn collect_traces_groups_by_tenant_namespace_and_trace() {
        let db = TraceLakeDb::open_in_memory("/test-collect-traces")
            .await
            .expect("db should open");

        let trace1_later = make_span("tenant-a", "default", "trace-1", "b", 2);
        let trace1_earlier = make_span("tenant-a", "default", "trace-1", "a", 1);
        let trace2 = make_span("tenant-a", "default", "trace-2", "a", 1);
        let prod = make_span("tenant-a", "prod", "trace-1", "a", 1);
        let other_tenant = make_span("tenant-b", "default", "trace-1", "a", 1);

        db.put_spans(&[
            other_tenant.clone(),
            trace1_later.clone(),
            prod.clone(),
            trace1_earlier.clone(),
            trace2.clone(),
        ])
        .await
        .expect("spans should write");

        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let (groups, _) = Compactor::new(store, BASE_PATH)
            .collect_pending(&db, &HashMap::new())
            .await
            .expect("traces should collect");

        assert_eq!(
            summarize(&groups),
            vec![
                (
                    "tenant-a",
                    "default",
                    vec![("trace-1", vec!["a", "b"]), ("trace-2", vec!["a"]),]
                ),
                ("tenant-a", "prod", vec![("trace-1", vec!["a"])]),
                ("tenant-b", "default", vec![("trace-1", vec!["a"])]),
            ]
        );
    }

    #[tokio::test]
    async fn collect_traces_returns_empty_for_empty_store() {
        let db = TraceLakeDb::open_in_memory("/test-collect-empty")
            .await
            .expect("db should open");

        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let (groups, _) = Compactor::new(store, BASE_PATH)
            .collect_pending(&db, &HashMap::new())
            .await
            .expect("traces should collect");

        assert!(groups.is_empty());
    }

    const BASE_PATH: &str = "tracelake/segments";

    fn scale_span(trace_num: usize, span_num: usize) -> Span {
        Span {
            tenant_id: "tenantid-1".to_string(),
            namespace: "default".to_string(),
            trace_id: format!("trace-{trace_num:03}"),
            span_id: format!("span-{span_num:03}"),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: format!("span-{span_num:03}"),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap()
                + chrono::Duration::nanoseconds((trace_num * 1_000 + span_num) as i64),
            end_time: None,
            status: SpanStatus::Ok,
            attributes: json!({
                "user_id": format!("user-{}", span_num % 10),
                "score": (span_num % 7) as i64,
                "tags": ["e2e", "support"]
            }),
            input: Some(json!({
                "prompt": "The user asks the support agent to explain the refund policy "
                    .repeat(6)
            })),
            output: Some(json!({
                "text": "The agent explains that refunds post within five business days "
                    .repeat(6)
            })),
            tokens: None,
            cost_usd: Some(0.001),
            model: Some("gpt-4o".to_string()),
            provider: None,
            error: None,
            tags: vec!["e2e".to_string()],
            scores: Vec::new(),
        }
    }

    async fn store_get(store: &Arc<dyn ObjectStore>, path: &str) -> Vec<u8> {
        store
            .get(&Path::from(path))
            .await
            .expect("file should exist")
            .bytes()
            .await
            .expect("file should read")
            .to_vec()
    }

    #[tokio::test]
    async fn tombstones_are_collected_after_segments_are_rewritten() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-tombstone-lifecycle")
            .await
            .expect("db should open");

        let spans = vec![
            make_span("tenant-1", "default", "trace-1", "span-a", 1),
            make_span("tenant-1", "default", "trace-1", "span-b", 2),
        ];
        db.put_spans(&spans).await.expect("spans should write");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        compactor.compact(&db).await.expect("first compact");

        db.delete_trace("tenant-1", "default", "trace-1")
            .await
            .expect("delete should succeed");

        compactor.compact(&db).await.expect("second compact");
        let after = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert!(after.deleted.is_empty());
        assert!(after.segments.is_empty());
    }

    #[tokio::test]
    async fn compaction_splits_at_trace_boundaries_and_bounds_one_pass() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-bounded-compaction")
            .await
            .expect("db should open");

        let mut spans = Vec::new();
        for trace in 1..=3 {
            for span in 1..=2 {
                spans.push(make_span(
                    "tenant-1",
                    "default",
                    &format!("trace-{trace}"),
                    &format!("span-{trace}-{span}"),
                    (trace * 10 + span) as u32,
                ));
            }
        }
        db.put_spans(&spans).await.expect("spans should write");

        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH)
            .with_max_spans_per_segment(2)
            .with_max_segments_per_pass(2);

        let first = compactor.compact(&db).await.expect("first pass");
        assert_eq!(first.len(), 2);
        for entry in &first {
            assert_eq!(entry.span_count, 2);
            assert_eq!(entry.trace_count, 1);
        }

        let second = compactor.compact(&db).await.expect("second pass");
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].span_count, 2);

        let third = compactor.compact(&db).await.expect("third pass");
        assert!(third.is_empty());

        let manifest = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .expect("manifest should read")
            .expect("manifest exists");
        assert_eq!(manifest.segments.len(), 3);
        assert_eq!(manifest.generation, 3);
    }

    #[tokio::test]
    async fn ten_k_span_segment_publishes_pack_bloom_stats_and_manifest() {
        const TRACE_COUNT: usize = 100;
        const SPANS_PER_TRACE: usize = 100;
        const SPAN_COUNT: usize = TRACE_COUNT * SPANS_PER_TRACE;

        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-step4-e2e")
            .await
            .expect("db should open");

        let spans: Vec<Span> = (0..TRACE_COUNT)
            .flat_map(|trace_num| {
                (0..SPANS_PER_TRACE).map(move |span_num| scale_span(trace_num, span_num))
            })
            .collect();
        db.put_spans(&spans).await.expect("10k spans should write");

        let compact_started = std::time::Instant::now();
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let entries = compactor
            .compact(&db)
            .await
            .expect("compaction should succeed");
        let compact_elapsed = compact_started.elapsed();

        assert_eq!(entries.len(), 1);
        let entry = &entries[0];
        assert_eq!(entry.segment_id, "segment-000001");
        assert_eq!(entry.trace_count, TRACE_COUNT as u64);
        assert_eq!(entry.span_count, SPAN_COUNT as u64);
        assert_eq!(entry.files.len(), 7);

        let kinds: Vec<_> = entry
            .files
            .iter()
            .map(|file| (file.kind, file.path.as_str()))
            .collect();
        for (kind, path) in &kinds {
            let expected = format!(
                "{BASE_PATH}/tenantid-1/default/segment-000001.{}",
                kind.extension()
            );
            assert_eq!(*path, expected.as_str());
        }

        // Manifest reread from the store matches what compaction published.
        let manifest = read_manifest(&store, BASE_PATH, "tenantid-1", "default")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        assert_eq!(manifest.segments, entries);

        // Bloom: every real trace id is contained, absent ids are almost
        // always rejected (Step 4 verification requirement).
        let bloom_path = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Bloom)
            .expect("bloom file should exist");
        let bloom = tracelake_core::BloomFilter::decode(&store_get(&store, &bloom_path.path).await)
            .expect("bloom should decode");

        for trace_num in 0..TRACE_COUNT {
            let trace_id = format!("trace-{trace_num:03}");
            assert!(bloom.contains(trace_id.as_bytes()), "{trace_id} missing");
        }
        assert!(bloom.contains(b"span-042"));
        assert!(bloom.contains(b"e2e"));

        let false_positives = (0..1_000)
            .filter(|probe| bloom.contains(format!("absent-{probe:04}").as_bytes()))
            .count();
        assert!(
            false_positives <= 50,
            "bloom false positive rate too high: {false_positives}/1000"
        );

        // Stored pack bytes match the manifest's size and checksum.
        let pack_file = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .expect("pack file should exist");
        let stored = store_get(&store, &pack_file.path).await;
        assert_eq!(stored.len() as u64, pack_file.size_bytes);
        assert_eq!(crc32fast::hash(&stored), pack_file.crc32);

        // Stats ranges are exact.
        assert_eq!(entry.stats.span_count, SPAN_COUNT as u64);
        assert_eq!(entry.stats.start_time_min, Some(spans[0].start_time));
        assert_eq!(
            entry.stats.start_time_max,
            Some(spans[SPAN_COUNT - 1].start_time)
        );
        assert_eq!(entry.stats.cost_usd_min, Some(0.001));
        assert_eq!(entry.stats.cost_usd_max, Some(0.001));

        // Path index and manifest bounds: a value outside the segment range is
        // rejected without reading the pack.
        let paths_file = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Paths)
            .expect("paths file should exist");
        let path_index = PathIndex::decode(&store_get(&store, &paths_file.path).await)
            .expect("path index should decode");
        assert_eq!(path_index.doc_count(), SPAN_COUNT);
        assert_eq!(
            path_index
                .entry("attributes.user_id")
                .expect("user_id path should exist")
                .stats()
                .present,
            SPAN_COUNT as u64
        );
        let score_stats = entry
            .stats
            .paths
            .get("attributes.score")
            .expect("score bounds should be in the manifest");
        assert!(score_stats.may_match(PathComparison::Eq, &PathScalar::I64(3)));
        assert!(!score_stats.may_match(PathComparison::Eq, &PathScalar::I64(99)));
        assert!(entry.stats.paths.contains_key("attributes.tags"));

        // Traces read back exactly from the published pack.
        let reader = crate::TracePackWriter::new(Arc::clone(&store));
        let trace_spans = reader
            .read_trace(&pack_file.path, "trace-042")
            .await
            .expect("trace should read")
            .expect("trace should exist");
        let expected: Vec<&Span> = spans
            .iter()
            .filter(|span| span.trace_id == "trace-042")
            .collect();
        assert_eq!(trace_spans.len(), expected.len());
        for (index, span) in trace_spans.iter().enumerate() {
            assert_eq!(span, expected[index]);
        }

        let spans_per_second = SPAN_COUNT as f64 / compact_elapsed.as_secs_f64();
        println!("10K segment check: compact={compact_elapsed:?} ({spans_per_second:.0} spans/s)");
    }

    #[tokio::test]
    async fn a_second_compaction_without_new_spans_writes_nothing() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-watermark")
            .await
            .expect("db should open");
        db.put_spans(&[scale_span(0, 0), scale_span(1, 0)])
            .await
            .expect("spans should write");

        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let first = compactor
            .compact(&db)
            .await
            .expect("compaction should succeed");
        assert_eq!(first.len(), 1);

        let manifest = read_manifest(&store, BASE_PATH, "tenantid-1", "default")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        let watermark = manifest.watermark.expect("watermark is set");
        assert!(watermark.contains("trace-001"));
        assert!(watermark.ends_with("span-000"));

        assert!(
            db.scan_all_spans().await.expect("scan").is_empty(),
            "compacted hot keys are dropped"
        );

        let second = compactor
            .compact(&db)
            .await
            .expect("second compaction should succeed");
        assert!(second.is_empty(), "nothing new to compact");

        let manifest = read_manifest(&store, BASE_PATH, "tenantid-1", "default")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        assert_eq!(manifest.watermark, Some(watermark));
        assert_eq!(manifest.segments.len(), 1);
    }

    #[tokio::test]
    async fn second_compaction_appends_new_segment_to_manifest() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);

        let first_db = TraceLakeDb::open_in_memory("/test-step4-first")
            .await
            .expect("db should open");
        let first_span = scale_span(0, 0);
        first_db
            .put_spans(std::slice::from_ref(&first_span))
            .await
            .expect("span should write");

        let first_entries = compactor
            .compact(&first_db)
            .await
            .expect("first compaction should succeed");
        assert_eq!(first_entries.len(), 1);
        assert_eq!(first_entries[0].segment_id, "segment-000001");

        let second_db = TraceLakeDb::open_in_memory("/test-step4-second")
            .await
            .expect("db should open");
        let mut second_span = scale_span(500, 0);
        second_span.trace_id = "trace-500".to_string();
        second_db
            .put_spans(&[second_span.clone()])
            .await
            .expect("span should write");

        let second_entries = compactor
            .compact(&second_db)
            .await
            .expect("second compaction should succeed");
        assert_eq!(second_entries.len(), 1);
        assert_eq!(second_entries[0].segment_id, "segment-000002");

        let manifest = read_manifest(&store, BASE_PATH, "tenantid-1", "default")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        assert_eq!(manifest.segments.len(), 2);
        assert_eq!(manifest.next_segment_number(), 3);

        // Each pack holds only its own compaction batch.
        let reader = crate::TracePackWriter::new(Arc::clone(&store));
        let first_pack = &manifest.segments[0].files[0];
        let second_pack = &manifest.segments[1].files[0];
        assert_eq!(
            reader
                .read_trace(&first_pack.path, "trace-500")
                .await
                .expect("lookup should succeed"),
            None
        );
        assert_eq!(
            reader
                .read_trace(&second_pack.path, "trace-000")
                .await
                .expect("lookup should succeed"),
            None
        );
    }

    #[tokio::test]
    async fn published_segments_record_their_storage_tier() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-segment-tier")
            .await
            .expect("db should open");
        db.put_spans(&[make_span("tenant-1", "default", "trace-1", "span-a", 1)])
            .await
            .expect("span should write");

        let entries = Compactor::new(Arc::clone(&store), BASE_PATH)
            .with_tier(tracelake_core::SegmentTier::Cold)
            .compact(&db)
            .await
            .expect("compaction should succeed");
        assert_eq!(entries[0].tier, tracelake_core::SegmentTier::Cold);

        let manifest = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        assert_eq!(manifest.segments[0].tier, tracelake_core::SegmentTier::Cold);
    }

    #[tokio::test]
    async fn declared_text_paths_limit_the_segment_text_index() {
        use tracelake_core::{ExtractLimits, NamespaceSchema, extract_paths};

        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-declared-text-paths")
            .await
            .expect("db should open");
        let mut span = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        span.attributes = json!({
            "tool_output": "Tool timeout after 30s",
            "secret": "hidden token",
            "user": { "id": "u1" }
        });
        db.put_spans(&[span.clone()])
            .await
            .expect("span should write");

        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        let extracted =
            extract_paths("attributes", &span.attributes, &ExtractLimits::default()).unwrap();
        schema.observe(&extracted).unwrap();
        schema
            .paths
            .get_mut("attributes.tool_output")
            .expect("declared path")
            .full_text_search = true;
        crate::write_path_schema(&store, BASE_PATH, &schema)
            .await
            .expect("schema should write");

        let entries = Compactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&db)
            .await
            .expect("compaction should succeed");
        let entry = &entries[0];
        assert_eq!(
            entry.stats.text_paths,
            Some(vec!["attributes.tool_output".to_string()])
        );

        let text_file = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Text)
            .expect("text file");
        let bytes = store_get(&store, &text_file.path).await;
        assert_eq!(
            crate::search_path_text_index(&bytes, "attributes.tool_output", "timeout")
                .expect("declared path search"),
            vec!["trace-1".to_string()]
        );
        assert!(
            crate::search_path_text_index(&bytes, "attributes.secret", "hidden")
                .expect("undeclared path search")
                .is_empty()
        );
    }
}

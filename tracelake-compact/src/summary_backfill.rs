//! Summary files for segments written before summaries existed.
//!
//! A search reads a segment's `.summary` file instead of its trace pack.
//! Segments compacted by an older version have none; their summary is built
//! from the pack, in the order compaction wrote the spans (the order of the
//! segment's path index, so span ordinals stay path-index document ids), and
//! written beside the segment once, so that no later start pays for it again.

use slatedb::object_store::{ObjectStore, path::Path};
use std::collections::HashSet;
use std::sync::Arc;
use tracelake_core::trace_summary::SummaryBuilder;
use tracelake_core::{
    PathDirectory, PathIndex, SegmentEntry, SegmentFile, SegmentFileKind, Span, SummaryTable,
    TracePack, decode_trace_pack,
};

use crate::compactor::{CompactError, Compactor};
use crate::manifest_writer::{ManifestHold, publish_held, read_manifest};
use crate::stats_writer::fill_summary_stats;

/// Attempts to record one summary in a manifest that other writers change.
const MANIFEST_ATTEMPTS: usize = 3;

/// A summary table built from a segment's trace pack.
#[derive(Debug)]
pub struct PackSummary {
    /// The table.
    pub table: SummaryTable,
    /// True when span ordinal `i` is document `i` of the segment's path
    /// index (or the segment has no path index), as in a summary written by
    /// compaction. Only such a table may be stored as the segment's summary.
    pub aligned: bool,
}

/// Builds the summary table of a segment from its trace pack, one trace at a
/// time, with spans numbered as compaction numbered them when the segment's
/// path index shows that order.
pub async fn build_summary_from_pack(
    store: &Arc<dyn ObjectStore>,
    entry: &SegmentEntry,
) -> Result<PackSummary, CompactError> {
    let pack_file = segment_file(entry, SegmentFileKind::TracePack).ok_or_else(|| {
        CompactError::MissingSegmentFile {
            segment_id: entry.segment_id.clone(),
            kind: SegmentFileKind::TracePack.extension(),
        }
    })?;
    let bytes = fetch(store, &pack_file.path).await?;
    let pack = decode_trace_pack(&bytes)?;
    let mapping = path_index_mapping(store, entry).await?;
    if let Some((order, doc_trace)) = &mapping
        && let Some(table) = build_in_order(&pack, order, doc_trace)?
    {
        return Ok(PackSummary {
            table,
            aligned: true,
        });
    }
    let mut builder = SummaryBuilder::new();
    for trace_id in pack.trace_ids()? {
        let spans = pack.read_trace(&trace_id)?.unwrap_or_default();
        push_trace(&mut builder, &spans)?;
    }
    Ok(PackSummary {
        table: builder.finish()?,
        aligned: mapping.is_none(),
    })
}

/// Builds the table with traces in path-index order, or `None` when the
/// pack's spans do not line up with the index's documents.
fn build_in_order(
    pack: &TracePack<'_>,
    order: &[String],
    doc_trace: &[u32],
) -> Result<Option<SummaryTable>, CompactError> {
    if order.len() != pack.trace_count() {
        return Ok(None);
    }
    let mut builder = SummaryBuilder::new();
    let mut position = 0;
    for (ordinal, trace_id) in order.iter().enumerate() {
        let Some(spans) = pack.read_trace(trace_id)? else {
            return Ok(None);
        };
        let end = position + spans.len();
        let docs = doc_trace.get(position..end).unwrap_or_default();
        if docs.len() != spans.len() || docs.iter().any(|doc| *doc as usize != ordinal) {
            return Ok(None);
        }
        push_trace(&mut builder, &spans)?;
        position = end;
    }
    if position != doc_trace.len() {
        return Ok(None);
    }
    Ok(Some(builder.finish()?))
}

/// Adds one trace's spans, with previews for the spans a root can be chosen
/// from: spans whose parent is not in the trace, and the earliest span.
fn push_trace(builder: &mut SummaryBuilder, spans: &[Span]) -> Result<(), CompactError> {
    let ids: HashSet<&str> = spans.iter().map(|span| span.span_id.as_str()).collect();
    // For a span_id listed twice the later copy counts, as in compaction.
    let earliest = spans
        .iter()
        .enumerate()
        .rev()
        .min_by(|(_, a), (_, b)| {
            a.start_time
                .cmp(&b.start_time)
                .then_with(|| a.span_id.cmp(&b.span_id))
        })
        .map(|(index, _)| index);
    for (index, span) in spans.iter().enumerate() {
        let candidate = Some(index) == earliest
            || span
                .parent_span_id
                .as_deref()
                .is_none_or(|parent| !ids.contains(parent));
        builder.push_span(span, candidate)?;
    }
    Ok(())
}

/// The segment's trace ids in path-index order (the order compaction wrote
/// the traces) and each document's trace ordinal, or `None` when the
/// segment has no path index.
async fn path_index_mapping(
    store: &Arc<dyn ObjectStore>,
    entry: &SegmentEntry,
) -> Result<Option<(Vec<String>, Vec<u32>)>, CompactError> {
    let (Some(paths), Some(directory)) = (
        segment_file(entry, SegmentFileKind::Paths),
        segment_file(entry, SegmentFileKind::PathDirectory),
    ) else {
        return Ok(None);
    };
    let directory = PathDirectory::decode(&fetch(store, &directory.path).await?)?;
    let location = Path::from(paths.path.as_str());
    let trace_range =
        directory.trace_offset..directory.trace_offset + u64::from(directory.trace_len);
    let doc_range =
        directory.doc_trace_offset..directory.doc_trace_offset + u64::from(directory.doc_count) * 4;
    let trace_bytes = store.get_range(&location, trace_range).await?;
    let doc_bytes = store.get_range(&location, doc_range).await?;
    Ok(Some(PathIndex::decode_mapping(
        &trace_bytes,
        directory.trace_count,
        &doc_bytes,
        directory.doc_count,
    )?))
}

impl Compactor {
    /// Writes a summary file for every trace segment that has none, in every
    /// namespace, and records it (with the statistics it gives) in the
    /// manifest, one segment at a time. Returns the number of segments given
    /// a summary. Run it under the same gate as compaction: it rewrites
    /// manifests.
    pub async fn backfill_summaries(&self) -> Result<usize, CompactError> {
        let mut written = 0;
        for (tenant_id, namespace) in
            crate::list_namespace_dirs(&self.store, &self.base_path, None).await?
        {
            written += self.backfill_namespace(&tenant_id, &namespace).await?;
        }
        Ok(written)
    }

    /// Gives every segment of one namespace without a summary its summary.
    async fn backfill_namespace(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<usize, CompactError> {
        // Looked at without the hold first, so that a namespace with nothing
        // to backfill, which is nearly every one, needs no lock file.
        let needs_any = read_manifest(&self.store, &self.base_path, tenant_id, namespace)
            .await?
            .is_some_and(|manifest| manifest.segments.iter().any(needs_summary));
        if !needs_any {
            return Ok(0);
        }
        // Held from before the first summary file is written: the file is
        // named by no manifest until `record_summary` publishes it, and the
        // orphan cleaner must not meet it in between. The manifest is read
        // again under the hold: the look above may be older than a publish
        // of the compactor that held the namespace before this one.
        let hold = self.hold(tenant_id, namespace).await?;
        let Some(manifest) =
            read_manifest(&self.store, &self.base_path, tenant_id, namespace).await?
        else {
            return Ok(0);
        };
        let mut written = 0;
        for entry in manifest
            .segments
            .iter()
            .filter(|entry| needs_summary(entry))
        {
            let summary = build_summary_from_pack(&self.store, entry).await?;
            if !summary.aligned {
                continue;
            }
            let file = self
                .put_summary(tenant_id, namespace, entry, &summary.table, &hold)
                .await?;
            if self
                .record_summary(
                    tenant_id,
                    namespace,
                    &entry.segment_id,
                    &file,
                    &summary.table,
                    &hold,
                )
                .await?
            {
                written += 1;
            } else {
                // The segment was compacted away meanwhile. The file this
                // step wrote is under a name of its own, which nothing lists.
                self.store
                    .delete(&Path::from(hold.written_path(&file.path)))
                    .await?;
            }
        }
        Ok(written)
    }

    /// Writes a segment's summary file beside its other files, where `hold`
    /// says: on a local filesystem under its staged name, until
    /// `record_summary` publishes it.
    async fn put_summary(
        &self,
        tenant_id: &str,
        namespace: &str,
        entry: &SegmentEntry,
        table: &SummaryTable,
        hold: &ManifestHold,
    ) -> Result<SegmentFile, CompactError> {
        let path = format!(
            "{}/{tenant_id}/{namespace}/{}.{}",
            self.base_path,
            entry.segment_id,
            SegmentFileKind::Summary.extension()
        );
        let written = hold.write_path(&path);
        let path = hold.published_path(&path);
        let bytes = table.encode()?;
        let file = SegmentFile {
            kind: SegmentFileKind::Summary,
            path: path.clone(),
            size_bytes: bytes.len() as u64,
            crc32: crc32fast::hash(&bytes),
        };
        self.store.put(&Path::from(written), bytes.into()).await?;
        Ok(file)
    }

    /// Lists a written summary file in the current manifest. Returns false
    /// when the segment is no longer listed (or already has a summary).
    async fn record_summary(
        &self,
        tenant_id: &str,
        namespace: &str,
        segment_id: &str,
        file: &SegmentFile,
        table: &SummaryTable,
        hold: &ManifestHold,
    ) -> Result<bool, CompactError> {
        for attempt in 1..=MANIFEST_ATTEMPTS {
            let Some(mut manifest) =
                read_manifest(&self.store, &self.base_path, tenant_id, namespace).await?
            else {
                return Ok(false);
            };
            let Some(entry) = manifest
                .segments
                .iter_mut()
                .find(|entry| entry.segment_id == segment_id && needs_summary(entry))
            else {
                return Ok(false);
            };
            entry.files.push(file.clone());
            fill_summary_stats(&mut entry.stats, table);
            manifest.owner = self.owner.clone();
            match publish_held(&self.store, &self.base_path, &manifest, hold).await {
                Ok(()) => return Ok(true),
                Err(CompactError::ManifestConflict { .. }) if attempt < MANIFEST_ATTEMPTS => {}
                Err(error) => return Err(error),
            }
        }
        Ok(false)
    }
}

/// A trace segment with no summary file.
fn needs_summary(entry: &SegmentEntry) -> bool {
    entry.record_stats.is_none() && segment_file(entry, SegmentFileKind::Summary).is_none()
}

fn segment_file(entry: &SegmentEntry, kind: SegmentFileKind) -> Option<&SegmentFile> {
    entry.files.iter().find(|file| file.kind == kind)
}

async fn fetch(
    store: &Arc<dyn ObjectStore>,
    path: &str,
) -> Result<slatedb::bytes::Bytes, CompactError> {
    Ok(store.get(&Path::from(path)).await?.bytes().await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest_writer::publish_manifest;
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use slatedb::object_store::memory::InMemory;
    use tracelake_core::{SegmentManifest, SegmentStats, SpanStatus, SpanType};
    use tracelake_ingest::TraceLakeDb;

    const BASE_PATH: &str = "tracelake/segments";
    const TENANT: &str = "tenant-1";
    const NAMESPACE: &str = "default";

    fn span(trace_id: &str, span_id: &str, parent: Option<&str>, second: u32) -> Span {
        Span {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: parent.map(str::to_string),
            span_type: SpanType::Llm,
            name: format!("{trace_id}/{span_id}"),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, second).unwrap(),
            end_time: None,
            status: SpanStatus::Ok,
            attributes: json!({ "n": second }),
            input: Some(json!({ "prompt": format!("hello {span_id}") })),
            output: None,
            tokens: None,
            cost_usd: Some(0.5),
            model: Some(format!("model-{}", second % 2)),
            provider: None,
            error: None,
            tags: vec![format!("tag-{}", second % 3)],
            scores: Vec::new(),
        }
    }

    /// Compacts traces whose ids do not sort in arrival order, with children
    /// that start before their parents, and returns the store and manifest.
    async fn compacted() -> (Arc<dyn ObjectStore>, SegmentManifest) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-summary-backfill")
            .await
            .expect("db should open");
        let mut spans = Vec::new();
        for (trace, second) in [("t-9", 1), ("t-10", 5), ("t-1", 9), ("a", 13)] {
            spans.push(span(trace, "root", None, second + 2));
            spans.push(span(trace, "child", Some("root"), second));
            spans.push(span(trace, "orphan", Some("gone"), second + 1));
        }
        db.put_spans(&spans).await.expect("spans should write");
        Compactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&db)
            .await
            .expect("compaction should succeed");
        let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        (store, manifest)
    }

    /// Rewrites the manifest as an older version wrote it: no summary file
    /// and none of the statistics a summary gives. Returns the summary bytes.
    async fn make_legacy(store: &Arc<dyn ObjectStore>, mut manifest: SegmentManifest) -> Vec<u8> {
        let entry = &mut manifest.segments[0];
        let position = entry
            .files
            .iter()
            .position(|file| file.kind == SegmentFileKind::Summary)
            .expect("summary should be listed");
        let file = entry.files.remove(position);
        entry.stats = SegmentStats {
            trace_start_min: None,
            trace_start_max: None,
            models: None,
            statuses: None,
            span_types: None,
            tags: None,
            score_names: None,
            ..entry.stats.clone()
        };
        let location = Path::from(file.path.as_str());
        let bytes = fetch(store, &file.path).await.expect("summary should read");
        store
            .delete(&location)
            .await
            .expect("summary should delete");
        publish_manifest(store, BASE_PATH, &manifest)
            .await
            .expect("manifest should publish");
        bytes.to_vec()
    }

    #[tokio::test]
    async fn a_legacy_segment_gets_the_summary_compaction_wrote() {
        let (store, original) = compacted().await;
        let summary_bytes = make_legacy(&store, original.clone()).await;
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);

        let written = compactor
            .backfill_summaries()
            .await
            .expect("backfill should run");
        assert_eq!(written, 1);
        let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        let entry = &manifest.segments[0];
        assert_eq!(entry.stats, original.segments[0].stats);
        let file = segment_file(entry, SegmentFileKind::Summary).expect("summary listed");
        let stored = fetch(&store, &file.path)
            .await
            .expect("summary should read");
        assert_eq!(stored.to_vec(), summary_bytes);
        assert_eq!(file.crc32, crc32fast::hash(&stored));
        assert_eq!(file.size_bytes, stored.len() as u64);

        let again = compactor
            .backfill_summaries()
            .await
            .expect("backfill should run");
        assert_eq!(again, 0);
    }

    #[tokio::test]
    async fn a_pack_without_a_path_index_gives_a_table_in_pack_order() {
        let (store, manifest) = compacted().await;
        let mut entry = manifest.segments[0].clone();
        entry.files.retain(|file| {
            !matches!(
                file.kind,
                SegmentFileKind::Paths | SegmentFileKind::PathDirectory
            )
        });

        let summary = build_summary_from_pack(&store, &entry)
            .await
            .expect("summary should build");
        assert!(summary.aligned);
        assert_eq!(summary.table.trace_count(), 4);
        assert_eq!(summary.table.span_count(), 12);
        assert_eq!(summary.table.traces.trace_id.get(0), "a");
    }

    #[tokio::test]
    async fn a_segment_without_a_pack_is_an_error() {
        let (store, manifest) = compacted().await;
        let mut entry = manifest.segments[0].clone();
        entry
            .files
            .retain(|file| file.kind != SegmentFileKind::TracePack);

        let error = build_summary_from_pack(&store, &entry)
            .await
            .expect_err("a segment without a pack has no summary");
        assert!(matches!(error, CompactError::MissingSegmentFile { .. }));
    }

    #[tokio::test]
    async fn on_a_local_store_a_summary_gets_its_name_in_the_publish() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let store: Arc<dyn ObjectStore> = Arc::new(
            slatedb::object_store::local::LocalFileSystem::new_with_prefix(root.path())
                .expect("local store should open"),
        );
        let local = crate::LocalManifests::new(root.path(), "compactor-a");
        let compactor =
            Compactor::new(Arc::clone(&store), BASE_PATH).with_local_manifests(local.clone());
        let db = TraceLakeDb::open_in_memory("/test-summary-backfill-local")
            .await
            .expect("db should open");
        db.put_spans(&[
            span("t-1", "root", None, 2),
            span("t-1", "child", Some("root"), 1),
        ])
        .await
        .expect("spans should write");
        compactor
            .compact(&db)
            .await
            .expect("compaction should succeed");
        let original = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        let summary_bytes = make_legacy(&store, original.clone()).await;

        let written = compactor
            .backfill_summaries()
            .await
            .expect("backfill should run");

        assert_eq!(written, 1);
        let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        let file = segment_file(&manifest.segments[0], SegmentFileKind::Summary)
            .expect("summary should be listed");
        let stored = fetch(&store, &file.path)
            .await
            .expect("summary should read");
        assert_eq!(stored.as_ref(), summary_bytes.as_slice());
        assert_eq!(stored.len() as u64, file.size_bytes);
        assert_eq!(crc32fast::hash(&stored), file.crc32);
        let directory = local.directory(&format!("{BASE_PATH}/{TENANT}/{NAMESPACE}"));
        for entry in std::fs::read_dir(directory).expect("directory should list") {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            assert!(!name.ends_with(".staged"), "{name}");
        }
    }

    #[tokio::test]
    async fn a_summary_for_a_segment_compacted_away_is_not_recorded() {
        let (store, manifest) = compacted().await;
        make_legacy(&store, manifest.clone()).await;
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let mut entry = manifest.segments[0].clone();
        entry.segment_id = "gone".to_string();
        let table = build_summary_from_pack(&store, &entry)
            .await
            .expect("summary should build")
            .table;

        let hold = compactor.hold(TENANT, NAMESPACE).await.expect("hold");
        let file = compactor
            .put_summary(TENANT, NAMESPACE, &entry, &table, &hold)
            .await
            .expect("file should write");
        let recorded = compactor
            .record_summary(TENANT, NAMESPACE, "gone", &file, &table, &hold)
            .await
            .expect("manifest should read");
        assert!(!recorded);
        let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        assert!(segment_file(&manifest.segments[0], SegmentFileKind::Summary).is_none());
    }
}

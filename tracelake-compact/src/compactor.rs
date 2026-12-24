use crate::bloom_writer::build_segment_bloom;
use crate::failpoint;
use crate::lifecycle::{Event as LifecycleEvent, Lifecycle};
use crate::manifest_lock::LocalManifests;
use crate::manifest_writer::{ManifestHold, publish_held, read_manifest};
use crate::stats_writer::build_segment_stats;
use slatedb::object_store::{ObjectStore, path::Path};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use thiserror::Error;
use tracelake_core::{
    BloomFilter, SegmentEntry, SegmentFile, SegmentFileKind, SegmentManifest, SegmentTier, Span,
    Tombstone, TombstoneKey, Trace, decode_tombstone_key, decode_trace_pack, encode_trace_pack,
};
use tracelake_ingest::{PendingTrace, TraceLakeDb};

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

    #[error("trace summary failed: {0}")]
    Summary(#[from] tracelake_core::TraceSummaryError),

    #[error("schema registry changed while updating table '{table}'")]
    SchemaConflict { table: String },

    #[error("manifest generation conflict: expected {expected}, found {actual}")]
    ManifestConflict { expected: u64, actual: u64 },

    #[error(transparent)]
    Segment(#[from] tracelake_core::SegmentError),

    /// This compactor may not write in the directory now. Its lock file
    /// names another compactor, whose lease has not run out or who took the
    /// directory over while this one held it; or another process keeps the
    /// directory's advisory lock. `remaining_ms` is how long the other's
    /// lease still runs if its owner does not renew it, and otherwise a
    /// time after which to try again.
    #[error("manifest is locked by {owner} for another {remaining_ms} ms")]
    ManifestLocked { owner: String, remaining_ms: u64 },

    /// This compactor has given up its directories for good
    /// ([`LocalManifests::retire`]).
    #[error("this compactor has given up its manifest locks and writes no more")]
    Retired,

    #[error("compaction lifecycle invariant failed: {0}")]
    Lifecycle(#[from] crate::lifecycle::LifecycleError),

    #[error("local manifest file failed: {0}")]
    Io(#[from] std::io::Error),

    /// The orphan cleaner found a directory without a manifest that holds
    /// segment files a first, unpublished pass cannot have written.
    #[error(
        "no manifest.json beside {segment_files} segment files that are not a first segment's; \
         nothing is deleted there"
    )]
    ManifestMissing { segment_files: usize },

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

    #[error("segment {segment_id} lists no {kind} file")]
    MissingSegmentFile {
        segment_id: String,
        kind: &'static str,
    },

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

/// Cuts pending traces, in the order taken, into runs of one segment each: a
/// run holds traces of one (tenant, namespace) and ends before the trace that
/// would take it past `max_spans`. A trace larger than that stays whole.
fn chunk_pending(pending: &[PendingTrace], max_spans: usize) -> Vec<&[PendingTrace]> {
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut spans = 0usize;

    for (index, trace) in pending.iter().enumerate() {
        let same_namespace = pending.get(start).is_some_and(|first| {
            first.tenant_id == trace.tenant_id && first.namespace == trace.namespace
        });
        if index > start && (!same_namespace || spans.saturating_add(trace.raw.len()) > max_spans) {
            chunks.push(&pending[start..index]);
            start = index;
            spans = 0;
        }
        spans = spans.saturating_add(trace.raw.len());
    }

    if start < pending.len() {
        chunks.push(&pending[start..]);
    }
    chunks
}

/// Decodes one run of pending traces into the group a segment is written
/// from. Only this run is decoded, so a pass holds one segment's spans.
fn decode_chunk(chunk: &[PendingTrace]) -> Result<TraceGroup, CompactError> {
    let (tenant_id, namespace) = chunk
        .first()
        .map(|trace| (trace.tenant_id.clone(), trace.namespace.clone()))
        .unwrap_or_default();
    let traces = chunk
        .iter()
        .map(|pending| {
            Ok(Trace {
                tenant_id: pending.tenant_id.clone(),
                namespace: pending.namespace.clone(),
                trace_id: pending.trace_id.clone(),
                spans: pending.spans()?,
            })
        })
        .collect::<Result<Vec<_>, tracelake_ingest::IngestError>>()?;

    Ok(TraceGroup {
        tenant_id,
        namespace,
        traces,
    })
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

/// The places (namespaces, or tables) one pass leaves alone because it could
/// not work there, and the first lock file that refused it.
///
/// A pass visits every stored namespace, not only those with hot data. One
/// of them that cannot be read, or that another compactor holds, must not
/// stop compaction everywhere else for as long as it stays that way.
pub(crate) struct SetAside<Place> {
    places: BTreeSet<Place>,
    locked: Option<CompactError>,
}

impl<Place> Default for SetAside<Place> {
    fn default() -> Self {
        Self {
            places: BTreeSet::new(),
            locked: None,
        }
    }
}

impl<Place: Ord> SetAside<Place> {
    /// Whether the pass has given up on this place.
    pub(crate) fn contains(&self, place: &Place) -> bool {
        self.places.contains(place)
    }

    /// Sets a place aside after a sweep failed there: the pass reports the
    /// failure in one line and goes on with the next place. A refusal by
    /// another owner's lock file is kept for [`Self::finish`] instead.
    pub(crate) fn after_sweep(&mut self, place: Place, label: &str, error: CompactError) {
        self.places.insert(place);
        if matches!(error, CompactError::ManifestLocked { .. }) {
            self.locked.get_or_insert(error);
        } else {
            eprintln!("compaction leaves {label} alone in this pass: {error}");
        }
    }

    /// Sets a place aside when another owner's lock file refused the work a
    /// pass had there. Any other failure of such work ends the pass: it is
    /// returned.
    pub(crate) fn unless_locked(
        &mut self,
        place: Place,
        error: CompactError,
    ) -> Result<(), CompactError> {
        if !matches!(error, CompactError::ManifestLocked { .. }) {
            return Err(error);
        }
        self.places.insert(place);
        self.locked.get_or_insert(error);
        Ok(())
    }

    /// The result of the pass: `done`, or the first lock refusal when there
    /// was one, so that the caller knows the pass is not complete and when
    /// to try again. Everything the pass could do elsewhere is done by then.
    pub(crate) fn finish<Done>(self, done: Done) -> Result<Done, CompactError> {
        match self.locked {
            Some(error) => Err(error),
            None => Ok(done),
        }
    }
}

fn namespace_label((tenant_id, namespace): &(String, String)) -> String {
    format!("namespace {tenant_id}/{namespace}")
}

/// Compacts the hot store into segments on an object store.
///
/// Each compaction writes one segment per (tenant, namespace): a trace pack,
/// a bloom filter, and stats, then publishes the manifest with a single PUT.
/// One compactor works in a namespace at a time: a conditional PUT rejects a
/// second one on an object store, and the namespace's lock file does on a
/// local filesystem (see [`Self::with_local_manifests`]).
pub struct Compactor {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) base_path: String,
    pub(crate) owner: String,
    pub(crate) local: Option<LocalManifests>,
    max_spans_per_segment: usize,
    max_segments_per_pass: usize,
    tier: SegmentTier,
}

struct SegmentEncoding<'a> {
    spans: &'a [Span],
    materialized: &'a BTreeSet<String>,
    text_paths: Option<&'a BTreeSet<String>>,
    path_index: &'a tracelake_core::PathIndex,
}

struct SegmentCoreFiles {
    pack: SegmentFile,
    bloom: SegmentFile,
    text: SegmentFile,
    columns: SegmentFile,
}

struct SegmentTailFiles {
    summary: SegmentFile,
    paths: SegmentFile,
    path_directory: SegmentFile,
    stats: SegmentFile,
    stats_value: tracelake_core::SegmentStats,
}

fn group_spans_for_segment(group: &TraceGroup) -> Vec<Span> {
    group
        .traces
        .iter()
        .flat_map(|trace| trace.spans.iter().cloned())
        .collect()
}

fn materialized_attribute_paths(
    schema: Option<&tracelake_core::NamespaceSchema>,
) -> BTreeSet<String> {
    schema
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
        .unwrap_or_default()
}

fn declared_text_paths(
    schema: Option<&tracelake_core::NamespaceSchema>,
) -> Option<BTreeSet<String>> {
    schema.map(|schema| {
        schema
            .paths
            .values()
            .filter(|path| path.full_text_search && path.path.starts_with("attributes."))
            .map(|path| path.path.clone())
            .collect()
    })
}

fn segment_entry(
    segment_id: &str,
    tier: SegmentTier,
    core: SegmentCoreFiles,
    tail: SegmentTailFiles,
) -> SegmentEntry {
    assert!(!segment_id.is_empty(), "a segment id is never empty");
    let trace_count = tail.stats_value.trace_count;
    let span_count = tail.stats_value.span_count;
    SegmentEntry {
        segment_id: segment_id.to_string(),
        trace_count,
        span_count,
        tier,
        files: vec![
            core.pack,
            core.bloom,
            tail.stats,
            core.text,
            core.columns,
            tail.paths,
            tail.path_directory,
            tail.summary,
        ],
        stats: tail.stats_value,
        record_stats: None,
    }
}

impl Compactor {
    /// Creates a compactor writing under one base path, e.g.
    /// `tracelake/segments`.
    pub fn new(store: Arc<dyn ObjectStore>, base_path: impl Into<String>) -> Self {
        Self {
            store,
            base_path: base_path.into(),
            owner: crate::process_owner(),
            local: None,
            max_spans_per_segment: usize::MAX,
            max_segments_per_pass: usize::MAX,
            tier: SegmentTier::Hot,
        }
    }

    /// Tells the compactor that its store is a local filesystem rooted at
    /// `local`'s directory. It then takes each namespace's lock file, as
    /// `local`'s owner, before it writes anything there, and publishes
    /// manifests through a temporary file and a rename. While another
    /// owner's lock on a namespace is live, every call that would write
    /// there fails with [`CompactError::ManifestLocked`].
    pub fn with_local_manifests(mut self, local: LocalManifests) -> Self {
        self.owner = local.owner().to_string();
        self.local = Some(local);
        self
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

    /// Compacts every hot span, applies tombstones, and returns the segments
    /// written, one per namespace unless a segment bound splits it.
    ///
    /// Each segment is published with its id in the manifest's
    /// `hot_deletes_pending`; then the hot keys that went into it are
    /// deleted, each only while it still holds the compacted span, and the id
    /// is removed. A pass first finishes any deletion a crash interrupted, so
    /// no span is compacted twice and a span re-sent meanwhile is not lost.
    ///
    /// A pass also completes what an interrupted pass left in a namespace
    /// that has nothing hot any more, which no other step would visit: it
    /// begins by finishing the pending deletions of every stored namespace,
    /// and ends by rewriting the segments of every stored namespace whose
    /// manifest still lists deleted traces. This costs one manifest read per
    /// stored namespace in every pass.
    ///
    /// A namespace in which one of these two sweeps fails is reported on
    /// stderr and left alone for the rest of the pass; the others are
    /// compacted. A namespace that another compactor's lock file refuses is
    /// left alone too, whatever the pass wanted there, and the pass then
    /// ends with that [`CompactError::ManifestLocked`] after it has done
    /// everything else. Any other failure while a namespace's hot spans or
    /// tombstones are compacted ends the pass at once, as before.
    pub async fn compact(&self, db: &TraceLakeDb) -> Result<Vec<SegmentEntry>, CompactError> {
        if self.local.as_ref().is_some_and(LocalManifests::is_retired) {
            return Err(CompactError::Retired);
        }
        let stored = crate::list_namespace_dirs(&self.store, &self.base_path, None).await?;
        let mut set_aside = SetAside::default();
        self.finish_hot_deletes(db, &stored, &mut set_aside).await;

        let tombstones = self.collect_tombstones(db).await?;
        let deleted = deleted_ids(&tombstones);
        let pending = self.collect_pending(db, &deleted).await?;

        let mut written = Vec::new();
        let mut handled: BTreeSet<(String, String)> = BTreeSet::new();

        for chunk in chunk_pending(&pending, self.max_spans_per_segment) {
            if written.len() >= self.max_segments_per_pass {
                break;
            }
            let Some(first) = chunk.first() else {
                continue;
            };
            let namespace = (first.tenant_id.clone(), first.namespace.clone());
            // A namespace whose interrupted deletions could not be finished
            // keeps its hot spans for a later pass: compacting them now
            // could copy spans a marked segment already holds.
            if set_aside.contains(&namespace) {
                continue;
            }
            let group = decode_chunk(chunk)?;
            let namespace_tombstones = tombstones
                .get(&namespace)
                .map(Vec::as_slice)
                .unwrap_or_default();
            match self.compact_group(db, &group, namespace_tombstones).await {
                Ok(entry) => {
                    written.push(entry);
                    handled.insert(namespace);
                }
                Err(error) => set_aside.unless_locked(namespace, error)?,
            }
        }

        for (namespace, namespace_tombstones) in &tombstones {
            if handled.contains(namespace) || set_aside.contains(namespace) {
                continue;
            }
            match self
                .persist_tombstones(db, namespace, namespace_tombstones)
                .await
            {
                Ok(()) => {
                    handled.insert(namespace.clone());
                }
                Err(error) => set_aside.unless_locked(namespace.clone(), error)?,
            }
        }

        for namespace in stored.difference(&handled) {
            if set_aside.contains(namespace) {
                continue;
            }
            if let Err(error) = self.finish_rewrite(db, &namespace.0, &namespace.1).await {
                set_aside.after_sweep(namespace.clone(), &namespace_label(namespace), error);
            }
        }

        set_aside.finish(written)
    }

    /// Holds a namespace's manifest directory for one compaction step.
    pub(crate) async fn hold(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<ManifestHold, CompactError> {
        ManifestHold::take(
            self.local.as_ref(),
            &self.base_path,
            tenant_id,
            namespace,
            None,
        )
        .await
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

    /// Reads the hot spans this pass can publish, whole traces in
    /// (tenant, namespace, trace id) order up to the segment size times the
    /// segment count per pass, skipping traces with a hot tombstone, and
    /// groups them. A larger backlog stays in the hot store for later passes,
    /// so one pass never copies more than it publishes. The caller completes
    /// the deletions a crash left unfinished first, so spans already
    /// published in a segment are not collected again.
    async fn collect_pending(
        &self,
        db: &TraceLakeDb,
        deleted: &HashMap<(String, String), HashSet<String>>,
    ) -> Result<Vec<PendingTrace>, CompactError> {
        let limit = self
            .max_spans_per_segment
            .saturating_mul(self.max_segments_per_pass);
        let skip = |tenant_id: &str, namespace: &str, trace_id: &str| {
            deleted
                .get(&(tenant_id.to_string(), namespace.to_string()))
                .is_some_and(|ids| ids.contains(trace_id))
        };
        Ok(db.hot_traces_for_compaction(limit, skip).await?)
    }

    /// Finishes the hot key deletions recorded in the manifest of every
    /// stored namespace, whether or not it has hot spans now: the hot copies
    /// of each listed segment's spans are deleted where they still hold the
    /// same span, then the ids are cleared. A pass does this before anything
    /// else, so no segment is rewritten while its id is listed. A listed
    /// segment that is not in the manifest is skipped; a hot copy it leaves
    /// is compacted again into a newer segment, and reads merge the two by
    /// span id. A namespace in which this fails is set aside for the pass.
    async fn finish_hot_deletes(
        &self,
        db: &TraceLakeDb,
        stored: &BTreeSet<(String, String)>,
        set_aside: &mut SetAside<(String, String)>,
    ) {
        for namespace in stored {
            if let Err(error) = self
                .finish_namespace_hot_deletes(db, &namespace.0, &namespace.1)
                .await
            {
                set_aside.after_sweep(namespace.clone(), &namespace_label(namespace), error);
            }
        }
    }

    /// Finishes the pending hot key deletions of one namespace.
    async fn finish_namespace_hot_deletes(
        &self,
        db: &TraceLakeDb,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<(), CompactError> {
        // Looked at without the hold first: most namespaces have nothing
        // pending, and holding them would take every lock file.
        let pending = read_manifest(&self.store, &self.base_path, tenant_id, namespace)
            .await?
            .is_some_and(|manifest| !manifest.hot_deletes_pending.is_empty());
        if !pending {
            return Ok(());
        }

        let hold = self.hold(tenant_id, namespace).await?;
        let Some(manifest) =
            read_manifest(&self.store, &self.base_path, tenant_id, namespace).await?
        else {
            return Ok(());
        };
        if manifest.hot_deletes_pending.is_empty() {
            return Ok(());
        }
        for segment_id in &manifest.hot_deletes_pending {
            let Some(entry) = manifest
                .segments
                .iter()
                .find(|entry| &entry.segment_id == segment_id)
            else {
                continue;
            };
            let traces = self.read_pack_traces(entry, tenant_id, namespace).await?;
            failpoint::hit(failpoint::BEFORE_HOT_KEY_DELETE);
            db.delete_compacted_spans(traces.iter().flat_map(|trace| trace.spans.iter()))
                .await?;
        }
        self.clear_hot_deletes(tenant_id, namespace, &manifest.hot_deletes_pending, &hold)
            .await
    }

    /// Rewrites the segments of a namespace whose manifest lists deleted
    /// traces and that this pass has not visited: the state a crash leaves
    /// between the publish of the tombstones and the end of the rewrite.
    async fn finish_rewrite(
        &self,
        db: &TraceLakeDb,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<(), CompactError> {
        let deleted = read_manifest(&self.store, &self.base_path, tenant_id, namespace)
            .await?
            .is_some_and(|manifest| !manifest.deleted.is_empty());
        if !deleted {
            return Ok(());
        }
        let hold = self.hold(tenant_id, namespace).await?;
        self.rewrite_segments(db, tenant_id, namespace, &hold).await
    }

    /// Removes segment ids from the manifest's pending hot deletions once
    /// their hot keys are deleted.
    async fn clear_hot_deletes(
        &self,
        tenant_id: &str,
        namespace: &str,
        done: &[String],
        hold: &ManifestHold,
    ) -> Result<(), CompactError> {
        let Some(mut manifest) =
            read_manifest(&self.store, &self.base_path, tenant_id, namespace).await?
        else {
            return Ok(());
        };
        manifest
            .hot_deletes_pending
            .retain(|segment_id| !done.contains(segment_id));
        manifest.owner = self.owner.clone();
        publish_held(&self.store, &self.base_path, &manifest, hold).await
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
        let hold = self.hold(tenant_id, namespace_name).await?;
        let mut manifest = read_manifest(&self.store, &self.base_path, tenant_id, namespace_name)
            .await?
            .unwrap_or_else(|| SegmentManifest::new(tenant_id, namespace_name));

        manifest.apply_tombstones(&tombstone_values(tombstones));
        manifest.owner = self.owner.clone();
        publish_held(&self.store, &self.base_path, &manifest, &hold).await?;

        self.delete_hot_tombstones(db, tombstones).await?;
        self.rewrite_segments(db, tenant_id, namespace_name, &hold)
            .await?;
        Ok(())
    }

    /// Deletes hot tombstone keys once a published manifest lists them.
    async fn delete_hot_tombstones(
        &self,
        db: &TraceLakeDb,
        tombstones: &[(Vec<u8>, Tombstone)],
    ) -> Result<(), CompactError> {
        if tombstones.is_empty() {
            return Ok(());
        }
        failpoint::hit(failpoint::BEFORE_HOT_KEY_DELETE);
        db.delete_keys(&tombstone_keys(tombstones)).await?;
        Ok(())
    }

    /// Publishes one segment, deletes the hot keys that went into it, and
    /// clears its pending-deletion mark. The namespace's manifest directory
    /// is held from before the first segment file is written, so no other
    /// compactor writes files of the same names meanwhile.
    async fn compact_group(
        &self,
        db: &TraceLakeDb,
        group: &TraceGroup,
        tombstones: &[(Vec<u8>, Tombstone)],
    ) -> Result<SegmentEntry, CompactError> {
        let hold = self.hold(&group.tenant_id, &group.namespace).await?;
        let mut lifecycle = Lifecycle::new();
        lifecycle.apply(LifecycleEvent::SpanArrival)?;
        lifecycle.apply(LifecycleEvent::PassStart)?;
        let fail = |lifecycle: &mut Lifecycle, error: CompactError| -> CompactError {
            let _ = lifecycle.apply(LifecycleEvent::Fail);
            error
        };
        let entry = match self
            .publish_group(group, tombstones, &hold, &mut lifecycle)
            .await
        {
            Ok(entry) => entry,
            Err(error) => return Err(fail(&mut lifecycle, error)),
        };

        lifecycle.apply(LifecycleEvent::HotDeleteBegin)?;
        failpoint::hit(failpoint::BEFORE_HOT_KEY_DELETE);
        db.delete_compacted_spans(group.traces.iter().flat_map(|trace| trace.spans.iter()))
            .await
            .map_err(|error| fail(&mut lifecycle, error.into()))?;
        self.delete_hot_tombstones(db, tombstones)
            .await
            .map_err(|error| fail(&mut lifecycle, error))?;
        lifecycle.apply(LifecycleEvent::HotKeysDeleted)?;
        self.clear_hot_deletes(
            &group.tenant_id,
            &group.namespace,
            std::slice::from_ref(&entry.segment_id),
            &hold,
        )
        .await
        .map_err(|error| fail(&mut lifecycle, error))?;

        lifecycle.apply(LifecycleEvent::TombstoneRewrite)?;
        self.rewrite_segments(db, &group.tenant_id, &group.namespace, &hold)
            .await
            .map_err(|error| fail(&mut lifecycle, error))?;
        lifecycle.apply(LifecycleEvent::Complete)?;

        Ok(entry)
    }

    /// Writes a segment's files and publishes it with its id marked as
    /// having hot keys still to delete. The publish is the commit point.
    async fn publish_group(
        &self,
        group: &TraceGroup,
        tombstones: &[(Vec<u8>, Tombstone)],
        hold: &ManifestHold,
        lifecycle: &mut Lifecycle,
    ) -> Result<SegmentEntry, CompactError> {
        let mut manifest = read_manifest(
            &self.store,
            &self.base_path,
            &group.tenant_id,
            &group.namespace,
        )
        .await?
        .unwrap_or_else(|| SegmentManifest::new(&group.tenant_id, &group.namespace));

        let segment_id = tracelake_core::segment_id(manifest.next_segment_number()?);
        let entry = self.write_segment_files(group, &segment_id, hold).await?;
        lifecycle.apply(LifecycleEvent::SegmentStaged)?;

        manifest.segments.push(entry.clone());
        manifest.watermark = None;
        manifest.hot_deletes_pending.push(segment_id);
        manifest.apply_tombstones(&tombstone_values(tombstones));
        manifest.owner = self.owner.clone();
        if let Err(error) = publish_held(&self.store, &self.base_path, &manifest, hold).await {
            let _ = lifecycle.apply(LifecycleEvent::Fail);
            return Err(error);
        }
        lifecycle.apply(LifecycleEvent::ManifestPublished)?;
        Ok(entry)
    }

    /// Writes every file of one segment and returns its manifest entry. The
    /// caller holds the namespace's manifest directory; on a local
    /// filesystem the files are under their staged names until `hold`
    /// publishes a manifest that names them.
    async fn write_segment_files(
        &self,
        group: &TraceGroup,
        segment_id: &str,
        hold: &ManifestHold,
    ) -> Result<SegmentEntry, CompactError> {
        assert!(!segment_id.is_empty(), "a segment id is never empty");
        let spans = group_spans_for_segment(group);
        let schema = crate::read_path_schema(
            &self.store,
            &self.base_path,
            &group.tenant_id,
            &group.namespace,
            "spans",
        )
        .await?;
        let materialized = materialized_attribute_paths(schema.as_ref());
        let text_paths = declared_text_paths(schema.as_ref());
        let path_index = tracelake_core::PathIndex::from_spans(&spans)?;
        let encoding = SegmentEncoding {
            spans: &spans,
            materialized: &materialized,
            text_paths: text_paths.as_ref(),
            path_index: &path_index,
        };
        let core = self
            .write_segment_core(hold, group, segment_id, &encoding)
            .await?;
        let summary = tracelake_core::SummaryTable::from_traces(&group.traces)?;
        let tail = self
            .write_segment_tail(hold, group, segment_id, &summary, &path_index, text_paths)
            .await?;

        failpoint::hit(failpoint::AFTER_SEGMENT_CREATE);
        Ok(segment_entry(segment_id, self.tier, core, tail))
    }

    /// Writes the trace pack, bloom, text index and Parquet columns of one
    /// segment.
    async fn write_segment_core(
        &self,
        hold: &ManifestHold,
        group: &TraceGroup,
        segment_id: &str,
        encoding: &SegmentEncoding<'_>,
    ) -> Result<SegmentCoreFiles, CompactError> {
        let pack = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::TracePack,
                encode_trace_pack(&group.traces)?,
            )
            .await?;
        let bloom = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::Bloom,
                build_segment_bloom(group),
            )
            .await?;
        let text = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::Text,
                crate::text_indexer::build_text_index_with_paths(
                    &group.traces,
                    encoding.text_paths,
                )?,
            )
            .await?;
        let columns = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::Columns,
                crate::column_writer::encode_parquet(
                    &crate::column_writer::build_span_batch_with_paths(
                        encoding.spans,
                        encoding.path_index,
                        encoding.materialized,
                    )?,
                )?,
            )
            .await?;
        Ok(SegmentCoreFiles {
            pack,
            bloom,
            text,
            columns,
        })
    }

    /// Writes the summary, path index and stats of one segment.
    async fn write_segment_tail(
        &self,
        hold: &ManifestHold,
        group: &TraceGroup,
        segment_id: &str,
        summary: &tracelake_core::SummaryTable,
        path_index: &tracelake_core::PathIndex,
        text_paths: Option<BTreeSet<String>>,
    ) -> Result<SegmentTailFiles, CompactError> {
        let summary_file = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::Summary,
                summary.encode()?,
            )
            .await?;
        let (paths_bytes, path_directory) = path_index.encode_with_directory()?;
        let paths_file = self
            .put_file(hold, group, segment_id, SegmentFileKind::Paths, paths_bytes)
            .await?;
        let path_directory_file = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::PathDirectory,
                path_directory.encode()?,
            )
            .await?;
        let mut stats = build_segment_stats(group, summary);
        stats.paths = path_index.stats();
        stats.paths_indexed = true;
        stats.paths_truncated = path_index.truncated;
        stats.text_paths = text_paths.map(|paths| paths.into_iter().collect());
        let stats_file = self
            .put_file(
                hold,
                group,
                segment_id,
                SegmentFileKind::Stats,
                serde_json::to_vec(&stats)?,
            )
            .await?;
        Ok(SegmentTailFiles {
            summary: summary_file,
            paths: paths_file,
            path_directory: path_directory_file,
            stats: stats_file,
            stats_value: stats,
        })
    }

    /// Rewrites segments that still hold tombstoned traces, then deletes the
    /// old files. A segment that becomes empty is removed from the manifest.
    ///
    /// A crash before the publish leaves the replacement files unnamed by
    /// any manifest; the next rewrite writes them again. A crash after it
    /// leaves old files that nothing names any more. The orphan cleaner
    /// removes either kind.
    async fn rewrite_segments(
        &self,
        db: &TraceLakeDb,
        tenant_id: &str,
        namespace: &str,
        hold: &ManifestHold,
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
        let mut next_segment = manifest.next_segment_number()?;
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
            next_segment = next_segment.checked_add(1).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "segment number overflow during trace rewrite",
                )
            })?;
            let group = TraceGroup {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                traces: kept,
            };
            let replacement = self.write_segment_files(&group, &segment_id, hold).await?;
            failpoint::hit(failpoint::RETENTION_REWRITE_MIDWAY);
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
        publish_held(&self.store, &self.base_path, &manifest, hold).await?;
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
            .ok_or_else(|| CompactError::MissingSegmentFile {
                segment_id: entry.segment_id.clone(),
                kind: SegmentFileKind::TracePack.extension(),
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

    /// Deletes the files of segments a rewrite has replaced. The rewrite's
    /// manifest is published by then and does not name them, and no later
    /// manifest can: a segment number is never given out a second time. So
    /// this is safe even for a compactor that lost the directory to another
    /// one right after its publish.
    async fn delete_files(&self, paths: &[String]) -> Result<(), CompactError> {
        for path in paths {
            match self.store.delete(&Path::from(path.as_str())).await {
                Ok(()) => {}
                Err(slatedb::object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
            failpoint::hit(failpoint::RETENTION_REWRITE_MIDWAY);
        }

        Ok(())
    }

    /// Writes one segment file where `hold` says and returns its manifest
    /// record, which carries the name the file has once it is published.
    async fn put_file(
        &self,
        hold: &ManifestHold,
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
        let written = hold.write_path(&path);
        let path = hold.published_path(&path);
        let crc32 = crc32fast::hash(&bytes);
        let size_bytes = bytes.len() as u64;

        self.store.put(&Path::from(written), bytes.into()).await?;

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
    use crate::manifest_writer::publish_manifest;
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

    /// What one pass would compact, decoded and grouped by namespace.
    async fn collect_groups(
        compactor: &Compactor,
        db: &TraceLakeDb,
        deleted: &HashMap<(String, String), HashSet<String>>,
    ) -> Vec<TraceGroup> {
        let pending = compactor.collect_pending(db, deleted).await.unwrap();
        chunk_pending(&pending, usize::MAX)
            .into_iter()
            .map(|chunk| decode_chunk(chunk).unwrap())
            .collect()
    }

    async fn publish_for_test(
        compactor: &Compactor,
        group: &TraceGroup,
        tombstones: &[(Vec<u8>, Tombstone)],
        hold: &ManifestHold,
    ) -> Result<SegmentEntry, CompactError> {
        let mut lifecycle = Lifecycle::new();
        lifecycle.apply(LifecycleEvent::SpanArrival).unwrap();
        lifecycle.apply(LifecycleEvent::PassStart).unwrap();
        compactor
            .publish_group(group, tombstones, hold, &mut lifecycle)
            .await
    }

    fn pending(namespace: &str, trace_id: &str, spans: usize) -> PendingTrace {
        PendingTrace {
            tenant_id: "tenant-1".to_string(),
            namespace: namespace.to_string(),
            trace_id: trace_id.to_string(),
            raw: (0..spans).map(|_| Arc::from(&b"{}"[..])).collect(),
        }
    }

    #[test]
    fn pending_traces_are_cut_at_namespaces_and_the_span_bound() {
        let traces = vec![
            pending("a", "t1", 2),
            pending("a", "t2", 1),
            pending("a", "t3", 3),
            pending("b", "t1", 1),
            pending("b", "t2", 5),
        ];
        let cut = |max_spans| -> Vec<Vec<&str>> {
            chunk_pending(&traces, max_spans)
                .iter()
                .map(|chunk| chunk.iter().map(|trace| trace.trace_id.as_str()).collect())
                .collect()
        };
        assert_eq!(
            cut(3),
            vec![vec!["t1", "t2"], vec!["t3"], vec!["t1"], vec!["t2"]]
        );
        assert_eq!(
            cut(usize::MAX),
            vec![vec!["t1", "t2", "t3"], vec!["t1", "t2"]]
        );
        assert_eq!(
            cut(1),
            vec![vec!["t1"], vec!["t2"], vec!["t3"], vec!["t1"], vec!["t2"]]
        );
        assert!(chunk_pending(&[], 3).is_empty());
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
        let groups = collect_groups(&Compactor::new(store, BASE_PATH), &db, &HashMap::new()).await;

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
        let groups = collect_groups(&Compactor::new(store, BASE_PATH), &db, &HashMap::new()).await;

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
        // Two publishes per segment: the segment with its pending hot
        // deletion, then the cleared mark once the hot keys are gone.
        assert_eq!(manifest.generation, 6);
        assert!(manifest.hot_deletes_pending.is_empty());
    }

    #[tokio::test]
    async fn stale_object_store_writer_cannot_overwrite_published_segment_files() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let group = |trace_id: &str, span_id: &str| TraceGroup {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            traces: vec![Trace {
                tenant_id: "tenant-1".to_string(),
                namespace: "default".to_string(),
                trace_id: trace_id.to_string(),
                spans: vec![make_span("tenant-1", "default", trace_id, span_id, 1)],
            }],
        };
        let first_hold = compactor.hold("tenant-1", "default").await.unwrap();
        let stale_hold = compactor.hold("tenant-1", "default").await.unwrap();
        let first = compactor
            .write_segment_files(&group("trace-a", "span-a"), "segment-000001", &first_hold)
            .await
            .unwrap();
        let mut manifest = SegmentManifest::new("tenant-1", "default");
        manifest.segments.push(first);
        publish_held(&store, BASE_PATH, &manifest, &first_hold)
            .await
            .expect("first writer publishes");
        let mut saved = Vec::with_capacity(manifest.segments[0].files.len());
        for file in &manifest.segments[0].files {
            saved.push((file.path.clone(), store_get(&store, &file.path).await));
        }

        // Both attempts read generation zero and chose segment one. The stale
        // writer finishes only after the first writer has published.
        let stale = compactor
            .write_segment_files(&group("trace-b", "span-b"), "segment-000001", &stale_hold)
            .await
            .unwrap();
        assert!(
            manifest.segments[0]
                .files
                .iter()
                .zip(&stale.files)
                .all(|(published, stale)| published.path != stale.path)
        );
        let mut rejected = SegmentManifest::new("tenant-1", "default");
        rejected.segments.push(stale);
        let error = publish_held(&store, BASE_PATH, &rejected, &stale_hold)
            .await
            .expect_err("stale manifest is rejected");
        assert!(matches!(error, CompactError::ManifestConflict { .. }));

        let current = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.segments, manifest.segments);
        for (path, bytes) in saved {
            assert_eq!(store_get(&store, &path).await, bytes, "{path}");
        }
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
        assert_eq!(entry.files.len(), 8);

        let kinds: Vec<_> = entry
            .files
            .iter()
            .map(|file| (file.kind, file.path.as_str()))
            .collect();
        for (kind, path) in &kinds {
            let (stem, extension) = (
                format!("{BASE_PATH}/tenantid-1/default/segment-000001"),
                kind.extension(),
            );
            let token = path
                .strip_prefix(&format!("{stem}."))
                .and_then(|rest| rest.strip_suffix(&format!(".{extension}")))
                .unwrap_or_default();
            assert!(
                !token.is_empty() && !token.contains('/'),
                "unexpected unique object path: {path}"
            );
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
    async fn summary_path_index_and_text_index_share_span_ordinals() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-summary-ordinals")
            .await
            .expect("db should open");
        let mut spans = Vec::new();
        for (trace, count) in [("t-1", 3), ("t", 2), ("t-10", 4), ("t.2", 1)] {
            for span in 0..count {
                let mut row = make_span("tenant-1", "default", trace, &format!("s{span}"), span);
                row.attributes = json!({ "n": span });
                spans.push(row);
            }
        }
        db.put_spans(&spans).await.expect("spans should write");
        let entries = Compactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&db)
            .await
            .expect("compaction should succeed");
        let entry = &entries[0];
        let file = |kind| {
            entry
                .files
                .iter()
                .find(|file| file.kind == kind)
                .expect("file should exist")
                .path
                .clone()
        };

        let summary = tracelake_core::SummaryTable::decode(
            &store_get(&store, &file(SegmentFileKind::Summary)).await,
        )
        .expect("summary should decode");
        let path_index = PathIndex::decode(&store_get(&store, &file(SegmentFileKind::Paths)).await)
            .expect("path index should decode");
        assert_eq!(summary.span_count(), spans.len());
        assert_eq!(summary.trace_count(), 4);
        for doc in 0..spans.len() {
            let trace = summary.spans.trace[doc];
            assert_eq!(path_index.doc_trace[doc], trace);
            assert_eq!(
                path_index.trace_for_doc(doc as u32),
                Some(summary.traces.trace_id.get(trace as usize))
            );
        }

        let dir = tempfile::TempDir::new().expect("temp dir");
        let text = crate::text_indexer::open_text_index(
            &store_get(&store, &file(SegmentFileKind::Text)).await,
            dir.path(),
        )
        .expect("text index should open");
        let searcher = text.reader().expect("reader").searcher();
        let query =
            crate::text_indexer::parse_text_query(&text, "hello", None).expect("query parses");
        let mut by_ordinal: Vec<(String, String)> =
            crate::text_indexer::search_ordinals(&searcher, query.as_ref())
                .expect("search")
                .expect("new index has ordinals")
                .into_iter()
                .map(|(trace, span)| {
                    assert_eq!(summary.spans.trace[span as usize], trace);
                    let trace_id = summary.traces.trace_id.get(trace as usize).to_string();
                    (
                        trace_id,
                        summary.spans.span_id.get(span as usize).to_string(),
                    )
                })
                .collect();
        let mut stored =
            crate::text_indexer::search_span_ids(&searcher, query.as_ref()).expect("search");
        by_ordinal.sort();
        stored.sort();
        assert_eq!(by_ordinal.len(), spans.len());
        assert_eq!(by_ordinal, stored);
    }

    #[tokio::test]
    async fn a_span_resent_with_an_earlier_start_does_not_narrow_the_trace_start_bounds() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-shadowed-start")
            .await
            .expect("db should open");
        let live = make_span("tenant-1", "default", "r1", "a", 30);
        let resent = make_span("tenant-1", "default", "r1", "a", 10);
        db.put_spans(std::slice::from_ref(&live))
            .await
            .expect("span should write");
        db.put_spans(&[resent]).await.expect("span should write");

        let entries = Compactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&db)
            .await
            .expect("compaction should succeed");
        let entry = &entries[0];
        let summary_path = &entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Summary)
            .expect("summary file")
            .path;
        let summary = tracelake_core::SummaryTable::decode(&store_get(&store, summary_path).await)
            .expect("summary should decode");
        let trace_start = chrono::DateTime::from_timestamp_nanos(summary.traces.start_ns[0]);

        assert_eq!(trace_start, live.start_time);
        assert_eq!(entry.stats.trace_start_min, Some(live.start_time));
        assert_eq!(entry.stats.trace_start_max, Some(live.start_time));
        assert!(
            entry
                .stats
                .span_start_may_overlap(Some(live.start_time - chrono::Duration::seconds(5)), None)
        );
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
        // Span compaction no longer keeps a watermark: every hot span is
        // compacted and its hot key deleted, and the pending-deletion mark is
        // cleared once that is done.
        assert_eq!(manifest.watermark, None);
        assert!(manifest.hot_deletes_pending.is_empty());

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
        assert!(manifest.hot_deletes_pending.is_empty());
        assert_eq!(manifest.segments.len(), 1);
    }

    #[tokio::test]
    async fn a_span_that_sorts_below_the_old_watermark_is_compacted() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-below-watermark")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        db.put_span(&make_span("tenant-1", "default", "trace-5", "span-a", 5))
            .await
            .expect("span should write");
        compactor.compact(&db).await.expect("first compaction");

        // A manifest left by the old compactor, with a watermark above every
        // key written below.
        let mut manifest = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        let high = make_span("tenant-1", "default", "trace-9", "span-z", 59);
        let high_key = tracelake_core::encode_span_storage_key(&high).unwrap();
        manifest.watermark = Some(String::from_utf8(high_key).unwrap());
        publish_manifest(&store, BASE_PATH, &manifest)
            .await
            .unwrap();

        // A trace with a smaller id, and a late span of a compacted trace
        // that starts before the compacted one.
        let smaller_id = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        let late = make_span("tenant-1", "default", "trace-5", "span-0", 0);
        db.put_spans(&[smaller_id, late])
            .await
            .expect("spans should write");

        let written = compactor.compact(&db).await.expect("second compaction");
        assert_eq!(written.len(), 1);
        assert_eq!(written[0].span_count, 2);
        assert!(
            db.scan_all_spans().await.unwrap().is_empty(),
            "nothing stays hot"
        );

        let manifest = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.segments.len(), 2);
        assert_eq!(manifest.watermark, None, "the old watermark is cleared");
        assert!(manifest.hot_deletes_pending.is_empty());
    }

    async fn pack_trace(
        store: &Arc<dyn ObjectStore>,
        entry: &SegmentEntry,
        trace_id: &str,
    ) -> Option<Vec<Span>> {
        let pack = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .expect("pack file should exist");
        crate::TracePackWriter::new(Arc::clone(store))
            .read_trace(&pack.path, trace_id)
            .await
            .expect("pack should read")
    }

    #[tokio::test]
    async fn a_crash_between_publish_and_delete_duplicates_nothing_and_loses_no_update() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-crash-after-publish")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let first = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        let second = make_span("tenant-1", "default", "trace-1", "span-b", 2);
        let other = make_span("tenant-1", "default", "trace-2", "span-c", 3);
        db.put_spans(&[first.clone(), second.clone(), other.clone()])
            .await
            .expect("spans should write");

        // The crash: the segment is published, its hot keys are not deleted.
        let groups = collect_groups(&compactor, &db, &HashMap::new()).await;
        let hold = compactor.hold("tenant-1", "default").await.unwrap();
        publish_for_test(&compactor, &groups[0], &[], &hold)
            .await
            .unwrap();
        drop(hold);
        let manifest = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            manifest.hot_deletes_pending,
            vec!["segment-000001".to_string()]
        );

        // Before the next pass, one span is sent again with new content.
        let mut updated = second.clone();
        updated.output = Some(json!({ "text": "sent again" }));
        db.put_span(&updated).await.expect("span should rewrite");

        let written = compactor.compact(&db).await.expect("recovering pass");
        assert_eq!(written.len(), 1, "only the update is compacted again");
        assert_eq!(written[0].span_count, 1);
        assert!(db.scan_all_spans().await.unwrap().is_empty());

        let manifest = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert!(manifest.hot_deletes_pending.is_empty());
        assert_eq!(manifest.segments.len(), 2);
        let (older, newer) = (&manifest.segments[0], &manifest.segments[1]);
        assert_eq!(
            pack_trace(&store, older, "trace-1").await,
            Some(vec![first, second])
        );
        assert_eq!(
            pack_trace(&store, older, "trace-2").await,
            Some(vec![other])
        );
        // The newer segment wins a span_id conflict in reads.
        assert_eq!(
            pack_trace(&store, newer, "trace-1").await,
            Some(vec![updated])
        );
        assert_eq!(pack_trace(&store, newer, "trace-2").await, None);
    }

    #[tokio::test]
    async fn a_crash_after_the_deletes_only_leaves_the_mark_to_clear() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-crash-after-delete")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let span = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        db.put_span(&span).await.expect("span should write");

        let groups = collect_groups(&compactor, &db, &HashMap::new()).await;
        let hold = compactor.hold("tenant-1", "default").await.unwrap();
        publish_for_test(&compactor, &groups[0], &[], &hold)
            .await
            .unwrap();
        drop(hold);
        db.delete_compacted_spans([&span]).await.unwrap();
        // The same span sent again, unchanged, and a new one.
        db.put_span(&span).await.unwrap();
        let fresh = make_span("tenant-1", "default", "trace-3", "span-a", 4);
        db.put_span(&fresh).await.unwrap();

        let written = compactor.compact(&db).await.expect("recovering pass");
        assert_eq!(written.len(), 1);
        assert_eq!(
            written[0].span_count, 1,
            "the unchanged copy is not compacted twice"
        );
        assert_eq!(
            pack_trace(&store, &written[0], "trace-3").await,
            Some(vec![fresh])
        );
        let manifest = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert!(manifest.hot_deletes_pending.is_empty());
        assert!(db.scan_all_spans().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn bounded_passes_make_progress_past_late_spans() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-bounded-late")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH)
            .with_max_spans_per_segment(2)
            .with_max_segments_per_pass(1);
        let trace_spans = |trace: u32| {
            (1..=2)
                .map(|span| {
                    let span_id = format!("span-{trace}-{span}");
                    make_span(
                        "tenant-1",
                        "default",
                        &format!("trace-{trace}"),
                        &span_id,
                        trace * 10 + span,
                    )
                })
                .collect::<Vec<_>>()
        };
        db.put_spans(&[trace_spans(2), trace_spans(3), trace_spans(4)].concat())
            .await
            .unwrap();
        assert_eq!(compactor.compact(&db).await.unwrap().len(), 1);

        // A late trace sorting below everything compacted so far.
        db.put_spans(&trace_spans(1)).await.unwrap();
        let mut passes = 1;
        while !compactor.compact(&db).await.unwrap().is_empty() {
            passes += 1;
            assert!(passes <= 4, "each pass publishes one segment");
        }
        assert_eq!(passes, 4);
        assert!(db.scan_all_spans().await.unwrap().is_empty());
        let manifest = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.segments.len(), 4);
        let spans: u64 = manifest.segments.iter().map(|entry| entry.span_count).sum();
        assert_eq!(spans, 8, "every span in exactly one segment");
    }

    #[tokio::test]
    async fn a_pass_reads_only_what_it_can_publish_and_skips_deleted_traces() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-bounded-collect")
            .await
            .expect("db should open");
        let spans_of = |trace: u32| {
            (1..=2)
                .map(|span| {
                    let span_id = format!("span-{trace}-{span}");
                    let trace_id = format!("trace-{trace}");
                    make_span(
                        "tenant-1",
                        "default",
                        &trace_id,
                        &span_id,
                        trace * 10 + span,
                    )
                })
                .collect::<Vec<_>>()
        };
        // trace-0 is deleted and then sent again: it stays hot under a
        // tombstone and must not use up the pass.
        db.put_spans(&spans_of(0)).await.unwrap();
        db.delete_trace("tenant-1", "default", "trace-0")
            .await
            .unwrap();
        db.put_spans(&[spans_of(0), spans_of(1), spans_of(2), spans_of(3)].concat())
            .await
            .unwrap();

        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH)
            .with_max_spans_per_segment(2)
            .with_max_segments_per_pass(2);
        let deleted = deleted_ids(&compactor.collect_tombstones(&db).await.unwrap());
        let groups = collect_groups(&compactor, &db, &deleted).await;
        assert_eq!(
            summarize(&groups),
            vec![(
                "tenant-1",
                "default",
                vec![
                    ("trace-1", vec!["span-1-1", "span-1-2"]),
                    ("trace-2", vec!["span-2-1", "span-2-2"]),
                ]
            )],
            "two segments of two spans, nothing more"
        );

        let first = compactor.compact(&db).await.unwrap();
        assert_eq!(first.len(), 2);
        // Later passes continue with trace-3. Once its hot tombstone has
        // moved into the manifest, trace-0's copies are compacted too and the
        // rewrite of segments drops them again.
        let mut passes = 1;
        while !compactor.compact(&db).await.unwrap().is_empty() {
            passes += 1;
            assert!(passes <= 4, "passes keep making progress");
        }
        assert!(db.scan_all_spans().await.unwrap().is_empty());
        let manifest = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        let compacted: u64 = manifest.segments.iter().map(|entry| entry.span_count).sum();
        assert_eq!(compacted, 6, "traces 1 to 3, each once");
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
        assert_eq!(manifest.next_segment_number(), Ok(3));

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

    async fn manifest_of(store: &Arc<dyn ObjectStore>, namespace: &str) -> SegmentManifest {
        read_manifest(store, BASE_PATH, "tenant-1", namespace)
            .await
            .expect("manifest should read")
            .expect("manifest should exist")
    }

    /// Checks that every file a manifest names is stored with the size and
    /// checksum the manifest records.
    async fn assert_files_match(store: &Arc<dyn ObjectStore>, manifest: &SegmentManifest) {
        for file in manifest.segments.iter().flat_map(|entry| &entry.files) {
            let stored = store_get(store, &file.path).await;
            assert_eq!(stored.len() as u64, file.size_bytes, "{}", file.path);
            assert_eq!(crc32fast::hash(&stored), file.crc32, "{}", file.path);
        }
    }

    /// Moves the hot tombstones of "tenant-1/default" into its manifest and
    /// deletes their hot keys, as a pass does before it rewrites segments.
    async fn publish_tombstones_without_rewrite(store: &Arc<dyn ObjectStore>, db: &TraceLakeDb) {
        let tombstones = db.scan_all_tombstones().await.unwrap();
        assert!(!tombstones.is_empty());
        let mut manifest = manifest_of(store, "default").await;
        manifest.apply_tombstones(&tombstone_values(&tombstones));
        publish_manifest(store, BASE_PATH, &manifest).await.unwrap();
        db.delete_keys(&tombstone_keys(&tombstones)).await.unwrap();
    }

    async fn hot_store_is_empty(db: &TraceLakeDb) -> bool {
        db.scan_all_spans().await.unwrap().is_empty()
            && db.scan_all_tombstones().await.unwrap().is_empty()
    }

    #[tokio::test]
    async fn a_mark_left_in_a_namespace_with_nothing_hot_is_cleared_by_the_next_pass() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-crash-before-clear")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let span = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        db.put_span(&span).await.expect("span should write");

        // The crash: the segment is published and its hot keys are deleted;
        // the mark is not cleared, and nothing is sent afterwards.
        let groups = collect_groups(&compactor, &db, &HashMap::new()).await;
        let hold = compactor.hold("tenant-1", "default").await.unwrap();
        publish_for_test(&compactor, &groups[0], &[], &hold)
            .await
            .unwrap();
        drop(hold);
        db.delete_compacted_spans([&span]).await.unwrap();
        assert!(hot_store_is_empty(&db).await);
        assert_eq!(
            manifest_of(&store, "default").await.hot_deletes_pending,
            vec!["segment-000001".to_string()]
        );

        let written = compactor.compact(&db).await.expect("recovering pass");
        assert!(written.is_empty());
        let manifest = manifest_of(&store, "default").await;
        assert!(manifest.hot_deletes_pending.is_empty());
        assert_eq!(manifest.segments.len(), 1);
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-1").await,
            Some(vec![span])
        );

        // A clean namespace is left as it is.
        compactor.compact(&db).await.expect("idle pass");
        assert_eq!(manifest_of(&store, "default").await, manifest);
    }

    #[tokio::test]
    async fn a_bounded_pass_finishes_interrupted_deletions_in_namespaces_it_does_not_reach() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-crash-other-namespace")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH)
            .with_max_spans_per_segment(1)
            .with_max_segments_per_pass(1);
        let late = make_span("tenant-1", "later", "trace-1", "span-a", 1);
        db.put_span(&late).await.expect("span should write");

        // The crash: namespace "later" is published, its hot key not deleted.
        let groups = collect_groups(&compactor, &db, &HashMap::new()).await;
        let hold = compactor.hold("tenant-1", "later").await.unwrap();
        publish_for_test(&compactor, &groups[0], &[], &hold)
            .await
            .unwrap();
        drop(hold);

        // Spans arrive in a namespace that sorts first and uses up the pass.
        let early = make_span("tenant-1", "earlier", "trace-1", "span-a", 1);
        db.put_span(&early).await.expect("span should write");

        let written = compactor.compact(&db).await.expect("recovering pass");
        assert_eq!(written.len(), 1);
        assert_eq!(manifest_of(&store, "earlier").await.segments, written);
        assert!(
            db.get_namespace_spans("tenant-1", "later")
                .await
                .unwrap()
                .is_empty(),
            "the published span's hot copy is deleted, not compacted again"
        );
        assert!(
            manifest_of(&store, "later")
                .await
                .hot_deletes_pending
                .is_empty()
        );

        assert!(compactor.compact(&db).await.expect("idle pass").is_empty());
        let manifest = manifest_of(&store, "later").await;
        assert_eq!(manifest.segments.len(), 1);
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-1").await,
            Some(vec![late])
        );
    }

    #[tokio::test]
    async fn tombstones_a_crash_left_in_a_manifest_are_applied_by_the_next_pass() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-crash-before-rewrite")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let gone = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        let kept = make_span("tenant-1", "default", "trace-2", "span-b", 2);
        db.put_spans(&[gone, kept.clone()]).await.unwrap();
        compactor.compact(&db).await.expect("first compact");
        let old_pack = manifest_of(&store, "default").await.segments[0].files[0]
            .path
            .clone();
        db.delete_trace("tenant-1", "default", "trace-1")
            .await
            .expect("delete should succeed");

        // The crash: the manifest lists the tombstone and the hot tombstone
        // key is deleted; the segment still holds the trace.
        publish_tombstones_without_rewrite(&store, &db).await;
        assert!(hot_store_is_empty(&db).await);
        assert_eq!(manifest_of(&store, "default").await.deleted.len(), 1);

        let written = compactor.compact(&db).await.expect("recovering pass");
        assert!(written.is_empty());
        let manifest = manifest_of(&store, "default").await;
        assert!(manifest.deleted.is_empty());
        assert_eq!(manifest.segments.len(), 1);
        assert_eq!(manifest.segments[0].segment_id, "segment-000002");
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-1").await,
            None
        );
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-2").await,
            Some(vec![kept])
        );
        assert_files_match(&store, &manifest).await;
        assert!(
            store.get(&Path::from(old_pack.as_str())).await.is_err(),
            "the replaced segment's files are deleted"
        );
    }

    #[tokio::test]
    async fn a_mark_and_tombstones_left_together_are_both_finished_by_one_pass() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-crash-mark-and-tombstones")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let gone = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        db.put_span(&gone).await.unwrap();
        compactor.compact(&db).await.expect("first compact");
        db.delete_trace("tenant-1", "default", "trace-1")
            .await
            .expect("delete should succeed");
        let kept = make_span("tenant-1", "default", "trace-2", "span-b", 2);
        db.put_span(&kept).await.unwrap();

        // The crash: a pass published the new segment together with the
        // tombstone, deleted the hot span and the hot tombstone, and
        // neither cleared the mark nor rewrote the older segment.
        let tombstones = db.scan_all_tombstones().await.unwrap();
        let deleted = deleted_ids(&compactor.collect_tombstones(&db).await.unwrap());
        let groups = collect_groups(&compactor, &db, &deleted).await;
        let hold = compactor.hold("tenant-1", "default").await.unwrap();
        publish_for_test(&compactor, &groups[0], &tombstones, &hold)
            .await
            .unwrap();
        drop(hold);
        db.delete_compacted_spans([&kept]).await.unwrap();
        db.delete_keys(&tombstone_keys(&tombstones)).await.unwrap();
        assert!(hot_store_is_empty(&db).await);
        let crashed = manifest_of(&store, "default").await;
        assert_eq!(crashed.hot_deletes_pending.len(), 1);
        assert_eq!(crashed.deleted.len(), 1);
        assert_eq!(crashed.segments.len(), 2);

        assert!(compactor.compact(&db).await.expect("recovery").is_empty());
        let manifest = manifest_of(&store, "default").await;
        assert!(manifest.hot_deletes_pending.is_empty());
        assert!(manifest.deleted.is_empty());
        assert_eq!(
            manifest.segments.len(),
            1,
            "the deleted trace's segment is gone"
        );
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-1").await,
            None
        );
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-2").await,
            Some(vec![kept])
        );
        assert_files_match(&store, &manifest).await;
    }

    #[tokio::test]
    async fn tombstones_published_before_a_crash_are_applied_again_with_their_hot_keys() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-crash-before-tombstone-delete")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let gone = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        db.put_span(&gone).await.unwrap();
        compactor.compact(&db).await.expect("first compact");
        db.delete_trace("tenant-1", "default", "trace-1")
            .await
            .expect("delete should succeed");

        // The crash: the manifest lists the tombstone; its hot key is still
        // there.
        let tombstones = db.scan_all_tombstones().await.unwrap();
        let mut manifest = manifest_of(&store, "default").await;
        manifest.apply_tombstones(&tombstone_values(&tombstones));
        publish_manifest(&store, BASE_PATH, &manifest)
            .await
            .unwrap();

        assert!(compactor.compact(&db).await.expect("recovery").is_empty());
        let manifest = manifest_of(&store, "default").await;
        assert!(manifest.deleted.is_empty());
        assert!(manifest.segments.is_empty());
        assert!(hot_store_is_empty(&db).await);
    }

    #[tokio::test]
    async fn segment_files_a_crash_left_unpublished_are_written_over() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-crash-before-publish")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let first = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        db.put_span(&first).await.unwrap();

        // The crash: every file of segment 1 is written, no manifest names
        // it, and the hot span is untouched.
        let groups = collect_groups(&compactor, &db, &HashMap::new()).await;
        let hold = compactor.hold("tenant-1", "default").await.unwrap();
        let unpublished = compactor
            .write_segment_files(&groups[0], "segment-000001", &hold)
            .await
            .unwrap();
        drop(hold);
        assert!(
            read_manifest(&store, BASE_PATH, "tenant-1", "default")
                .await
                .unwrap()
                .is_none()
        );

        // More arrives before the next pass, so the files differ.
        let second = make_span("tenant-1", "default", "trace-2", "span-b", 2);
        db.put_span(&second).await.unwrap();
        let written = compactor.compact(&db).await.expect("recovering pass");
        assert_eq!(written.len(), 1);
        assert_eq!(written[0].segment_id, "segment-000001");
        assert_ne!(written[0].files, unpublished.files);

        let manifest = manifest_of(&store, "default").await;
        assert_eq!(manifest.segments, written);
        assert_files_match(&store, &manifest).await;
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-1").await,
            Some(vec![first])
        );
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-2").await,
            Some(vec![second])
        );
        assert!(hot_store_is_empty(&db).await);
    }

    #[tokio::test]
    async fn a_rewrite_that_crashed_before_its_publish_is_done_again() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-crash-mid-rewrite")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        let gone = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        let kept = make_span("tenant-1", "default", "trace-2", "span-b", 2);
        let also_kept = make_span("tenant-1", "default", "trace-3", "span-c", 3);
        db.put_spans(&[gone, kept.clone(), also_kept.clone()])
            .await
            .unwrap();
        compactor.compact(&db).await.expect("first compact");
        db.delete_trace("tenant-1", "default", "trace-1")
            .await
            .expect("delete should succeed");
        publish_tombstones_without_rewrite(&store, &db).await;

        // The crash: the rewrite wrote a replacement segment and did not
        // publish it. The replacement here holds less than the real one
        // will, so a file left over from it would not match the manifest.
        let partial = TraceGroup {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            traces: vec![Trace {
                tenant_id: "tenant-1".to_string(),
                namespace: "default".to_string(),
                trace_id: "trace-2".to_string(),
                spans: vec![kept.clone()],
            }],
        };
        let hold = compactor.hold("tenant-1", "default").await.unwrap();
        compactor
            .write_segment_files(&partial, "segment-000002", &hold)
            .await
            .unwrap();
        drop(hold);
        let crashed = manifest_of(&store, "default").await;
        assert_eq!(crashed.segments[0].segment_id, "segment-000001");
        assert_eq!(crashed.deleted.len(), 1);

        assert!(compactor.compact(&db).await.expect("recovery").is_empty());
        let manifest = manifest_of(&store, "default").await;
        assert!(manifest.deleted.is_empty());
        assert_eq!(manifest.segments.len(), 1);
        assert_eq!(manifest.segments[0].segment_id, "segment-000002");
        assert_files_match(&store, &manifest).await;
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-1").await,
            None
        );
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-2").await,
            Some(vec![kept])
        );
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-3").await,
            Some(vec![also_kept])
        );
    }

    #[tokio::test]
    async fn a_segment_id_is_never_given_to_a_second_segment() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-segment-id-reuse")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        // Every id a published manifest has named, and the ids of the
        // manifest before the current one.
        let mut named: BTreeSet<String> = BTreeSet::new();
        let mut previous: Vec<String> = Vec::new();
        let mut history: Vec<Vec<String>> = Vec::new();
        let put = async |trace: &str| {
            db.put_span(&make_span("tenant-1", "default", trace, "span-a", 1))
                .await
                .expect("span should write");
        };
        let delete = async |trace: &str| {
            db.delete_trace("tenant-1", "default", trace)
                .await
                .expect("delete should succeed");
        };

        // Each step ends with a pass. A rewrite after a delete removes or
        // replaces the newest segment, which is when its number was reused.
        for step in 0..7 {
            match step {
                0 => put("trace-1").await,
                1 => delete("trace-1").await,
                2 => {
                    put("trace-2").await;
                    put("trace-3").await;
                }
                3 => delete("trace-2").await,
                4 => delete("trace-3").await,
                5 => put("trace-4").await,
                _ => put("trace-5").await,
            }
            compactor.compact(&db).await.expect("pass");
            let ids: Vec<String> = manifest_of(&store, "default")
                .await
                .segments
                .into_iter()
                .map(|entry| entry.segment_id)
                .collect();
            for id in ids.iter().filter(|id| !previous.contains(id)) {
                assert!(
                    named.insert(id.clone()),
                    "step {step}: {id} was the id of an earlier segment; history {history:?}"
                );
            }
            history.push(ids.clone());
            previous = ids;
        }

        assert_eq!(
            history,
            [
                vec!["segment-000001"],
                vec![],
                vec!["segment-000002"],
                vec!["segment-000003"],
                vec![],
                vec!["segment-000004"],
                vec!["segment-000004", "segment-000005"],
            ]
        );
        let manifest = manifest_of(&store, "default").await;
        assert_eq!(manifest.highest_segment_number, 5);
        assert_eq!(manifest.next_segment_number(), Ok(6));
    }

    #[tokio::test]
    async fn a_namespace_whose_manifest_cannot_be_read_does_not_stop_the_others() {
        let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-broken-namespace")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);

        // "idle" is left by a crash with a tombstone in its manifest and
        // nothing hot: only the sweeps visit it.
        let gone = make_span("tenant-1", "idle", "trace-1", "span-a", 1);
        db.put_span(&gone).await.unwrap();
        compactor.compact(&db).await.expect("first compact");
        db.delete_trace("tenant-1", "idle", "trace-1")
            .await
            .unwrap();
        let tombstones = db.scan_all_tombstones().await.unwrap();
        let mut manifest = manifest_of(&store, "idle").await;
        manifest.apply_tombstones(&tombstone_values(&tombstones));
        publish_manifest(&store, BASE_PATH, &manifest)
            .await
            .unwrap();
        db.delete_keys(&tombstone_keys(&tombstones)).await.unwrap();

        // "broken" sorts first and has a manifest that does not parse, and
        // hot spans. "working" has hot spans.
        let broken_manifest = Path::from(format!("{BASE_PATH}/tenant-1/broken/manifest.json"));
        store
            .put(&broken_manifest, "{ not a manifest".into())
            .await
            .unwrap();
        let stuck = make_span("tenant-1", "broken", "trace-1", "span-a", 1);
        let fine = make_span("tenant-1", "working", "trace-1", "span-a", 1);
        db.put_spans(&[stuck.clone(), fine.clone()]).await.unwrap();

        for _ in 0..2 {
            let written = compactor.compact(&db).await.expect("the pass goes on");
            let working = manifest_of(&store, "working").await;
            assert_eq!(working.segments.len(), 1);
            assert!(written.len() <= 1);
            assert_eq!(
                pack_trace(&store, &working.segments[0], "trace-1").await,
                Some(vec![fine.clone()])
            );
            let idle = manifest_of(&store, "idle").await;
            assert!(idle.deleted.is_empty() && idle.segments.is_empty());
            // The broken namespace keeps its hot spans and its manifest.
            assert_eq!(
                db.get_namespace_spans("tenant-1", "broken").await.unwrap(),
                vec![stuck.clone()]
            );
            assert_eq!(
                store_get(&store, broken_manifest.as_ref()).await,
                b"{ not a manifest"
            );
        }

        // Once the manifest is repaired (here: removed), the next pass
        // compacts the namespace.
        store.delete(&broken_manifest).await.unwrap();
        assert_eq!(compactor.compact(&db).await.expect("pass").len(), 1);
        assert!(db.scan_all_spans().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_namespace_another_compactor_holds_is_left_alone_and_reported_at_the_end() {
        let lease = std::time::Duration::from_millis(600);
        let root = tempfile::TempDir::new().expect("temp dir");
        let compactor = |owner: &str| {
            Compactor::new(local_store(root.path()), "segments")
                .with_local_manifests(LocalManifests::new(root.path(), owner).with_lease(lease))
        };
        let (first, second) = (compactor("compactor-a"), compactor("compactor-b"));
        let store = local_store(root.path());
        let manifest = async |namespace: &str| {
            read_manifest(&store, "segments", "tenant-1", namespace)
                .await
                .unwrap()
                .unwrap()
        };

        // The second compactor holds namespace "held".
        let second_db = TraceLakeDb::open_in_memory("/test-held-namespace-b")
            .await
            .expect("db should open");
        second_db
            .put_span(&make_span("tenant-1", "held", "trace-b", "span-b", 1))
            .await
            .unwrap();
        second.compact(&second_db).await.expect("b publishes");

        // The first has hot spans there and in a namespace on either side
        // of it in the order a pass works through.
        let first_db = TraceLakeDb::open_in_memory("/test-held-namespace-a")
            .await
            .expect("db should open");
        let refused = make_span("tenant-1", "held", "trace-a", "span-a", 1);
        first_db
            .put_spans(&[
                make_span("tenant-1", "before", "trace-a", "span-a", 1),
                refused.clone(),
                make_span("tenant-1", "past", "trace-a", "span-a", 1),
            ])
            .await
            .unwrap();

        let error = first
            .compact(&first_db)
            .await
            .expect_err("the pass is not complete");
        assert!(
            matches!(error, CompactError::ManifestLocked { ref owner, .. } if owner == "compactor-b"),
            "{error}"
        );
        assert_eq!(manifest("before").await.segments.len(), 1);
        assert_eq!(manifest("past").await.segments.len(), 1);
        let held = manifest("held").await;
        assert_eq!(held.owner, "compactor-b");
        assert_eq!(held.segments.len(), 1);
        assert_eq!(first_db.scan_all_spans().await.unwrap(), vec![refused]);

        // Once the other compactor is gone and its lease over, the pass
        // finishes the namespace.
        drop(second);
        tokio::time::sleep(lease * 2).await;
        assert_eq!(
            first.compact(&first_db).await.expect("a publishes").len(),
            1
        );
        assert_eq!(manifest("held").await.segments.len(), 2);
        assert!(first_db.scan_all_spans().await.unwrap().is_empty());
    }

    fn local_store(root: &std::path::Path) -> Arc<dyn ObjectStore> {
        Arc::new(
            slatedb::object_store::local::LocalFileSystem::new_with_prefix(root)
                .expect("local store should open"),
        )
    }

    /// Names of the files in one directory on disk, sorted.
    fn file_names(directory: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(directory)
            .expect("directory should list")
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn a_local_compaction_publishes_through_the_lock_file_and_a_rename() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let store = local_store(root.path());
        let local = LocalManifests::new(root.path(), "compactor-a");
        let compactor =
            Compactor::new(Arc::clone(&store), "segments").with_local_manifests(local.clone());
        let db = TraceLakeDb::open_in_memory("/test-local-publish")
            .await
            .expect("db should open");
        // A namespace whose directory name the object store escapes.
        let span = make_span("tenant-1", "a#b", "trace-1", "span-a", 1);
        db.put_span(&span).await.expect("span should write");

        let written = compactor.compact(&db).await.expect("compaction");
        assert_eq!(written.len(), 1);

        // The object store reads what the rename published.
        let manifest = read_manifest(&store, "segments", "tenant-1", "a#b")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        assert_eq!(manifest.owner, "compactor-a");
        assert_eq!(manifest.generation, 2);
        assert_eq!(manifest.segments, written);
        assert!(manifest.hot_deletes_pending.is_empty());
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-1").await,
            Some(vec![span])
        );

        let directory = local.directory("segments/tenant-1/a#b");
        assert!(directory.ends_with("segments/tenant-1/a%23b"));
        let lock = crate::manifest_lock::read_lock_file(&directory)
            .expect("lock file should read")
            .expect("lock file should exist");
        assert_eq!(lock.owner, "compactor-a");
        let mut expected: Vec<String> = manifest.segments[0]
            .files
            .iter()
            .map(|file| file.path.rsplit('/').next().unwrap().to_string())
            .chain(["manifest.json".to_string(), "manifest.lock".to_string()])
            .collect();
        expected.sort();
        assert_eq!(
            file_names(&directory),
            expected,
            "no temporary file is left"
        );
    }

    #[tokio::test]
    async fn of_two_compactors_in_one_local_directory_only_one_ever_publishes() {
        let lease = std::time::Duration::from_millis(600);
        let root = tempfile::TempDir::new().expect("temp dir");
        let compactor = |owner: &str| {
            Compactor::new(local_store(root.path()), "segments")
                .with_local_manifests(LocalManifests::new(root.path(), owner).with_lease(lease))
        };
        let (first, second) = (compactor("compactor-a"), compactor("compactor-b"));
        let first_db = TraceLakeDb::open_in_memory("/test-two-compactors-a")
            .await
            .expect("db should open");
        let second_db = TraceLakeDb::open_in_memory("/test-two-compactors-b")
            .await
            .expect("db should open");
        let theirs = make_span("tenant-1", "default", "trace-b", "span-b", 1);
        second_db
            .put_span(&theirs)
            .await
            .expect("span should write");

        // Both keep trying for more than three leases. The first to publish
        // holds the namespace; the other is refused every time and writes
        // no file.
        let store = local_store(root.path());
        let directory = root.path().join("segments/tenant-1/default");
        for round in 0..6u32 {
            let ours = make_span(
                "tenant-1",
                "default",
                &format!("trace-a{round}"),
                "span-a",
                1,
            );
            first_db.put_span(&ours).await.expect("span should write");
            assert_eq!(
                first.compact(&first_db).await.expect("a publishes").len(),
                1
            );

            let error = second
                .compact(&second_db)
                .await
                .expect_err("b must be refused");
            assert!(
                matches!(error, CompactError::ManifestLocked { ref owner, .. } if owner == "compactor-a"),
                "round {round}: {error}"
            );

            let manifest = read_manifest(&store, "segments", "tenant-1", "default")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(manifest.owner, "compactor-a");
            assert_eq!(manifest.segments.len(), round as usize + 1);
            assert_eq!(
                pack_trace(&store, &manifest.segments[0], "trace-b").await,
                None
            );
            let packs = file_names(&directory)
                .iter()
                .filter(|name| name.ends_with(".tracepack"))
                .count();
            assert_eq!(packs, manifest.segments.len(), "b wrote no segment file");
            tokio::time::sleep(lease * 3 / 5).await;
        }
        assert_eq!(
            second_db.scan_all_spans().await.unwrap(),
            vec![theirs.clone()]
        );

        // Once the first compactor is gone and its lease over, the second
        // takes the namespace over and keeps what the first published.
        drop(first);
        tokio::time::sleep(lease * 2).await;
        assert_eq!(
            second.compact(&second_db).await.expect("b publishes").len(),
            1
        );
        let manifest = read_manifest(&store, "segments", "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.owner, "compactor-b");
        assert_eq!(manifest.segments.len(), 7);
        assert_eq!(
            pack_trace(&store, &manifest.segments[6], "trace-b").await,
            Some(vec![theirs])
        );
        assert!(second_db.scan_all_spans().await.unwrap().is_empty());
    }

    /// Gives every staged file in a directory its final name, as a publish
    /// does before it replaces the manifest, and returns how many.
    fn name_staged_files(directory: &std::path::Path) -> usize {
        let mut named = 0;
        for name in file_names(directory) {
            if let Some((final_name, _token)) = name
                .strip_suffix(".staged")
                .and_then(|rest| rest.rsplit_once('.'))
            {
                std::fs::rename(directory.join(&name), directory.join(final_name)).unwrap();
                named += 1;
            }
        }
        named
    }

    /// Writes a lock file in `owner`'s name whose lease has run out: what a
    /// compactor leaves that stood still for longer than its lease, or was
    /// killed that long ago.
    fn expire_lock(directory: &std::path::Path, owner: &str) {
        let lock = crate::manifest_lock::LockFile {
            owner: owner.to_string(),
            lease_expires_unix_ms: 1,
        };
        std::fs::write(
            directory.join(crate::manifest_lock::LOCK_FILE),
            serde_json::to_vec(&lock).unwrap(),
        )
        .unwrap();
    }

    /// A manifest as a compactor holds it that read none on disk and wrote
    /// `entry` as the first segment.
    fn first_manifest(owner: &str, entry: SegmentEntry) -> SegmentManifest {
        let mut manifest = SegmentManifest::new("tenant-1", "default");
        manifest.hot_deletes_pending.push(entry.segment_id.clone());
        manifest.segments.push(entry);
        manifest.owner = owner.to_string();
        manifest
    }

    #[tokio::test]
    async fn a_compactor_stopped_past_its_lease_cannot_write_over_what_the_next_one_published() {
        // The compactor is stopped right after it took the namespace, or
        // after it wrote the first file of its segment.
        for stopped_after_a_file in [false, true] {
            let root = tempfile::TempDir::new().expect("temp dir");
            let store = local_store(root.path());
            let compactor = |owner: &str| {
                Compactor::new(local_store(root.path()), "segments")
                    .with_local_manifests(LocalManifests::new(root.path(), owner))
            };
            let (stopped, other) = (compactor("compactor-b"), compactor("compactor-a"));
            let directory = root.path().join("segments/tenant-1/default");
            let stopped_db =
                TraceLakeDb::open_in_memory(&format!("/test-stopped-b-{stopped_after_a_file}"))
                    .await
                    .expect("db should open");
            let other_db =
                TraceLakeDb::open_in_memory(&format!("/test-stopped-a-{stopped_after_a_file}"))
                    .await
                    .expect("db should open");
            let theirs = make_span("tenant-1", "default", "trace-b", "span-b", 1);
            stopped_db.put_span(&theirs).await.unwrap();
            let ours = vec![
                make_span("tenant-1", "default", "trace-a", "span-1", 1),
                make_span("tenant-1", "default", "trace-a", "span-2", 2),
                make_span("tenant-1", "default", "trace-a", "span-3", 3),
            ];
            other_db.put_spans(&ours).await.unwrap();

            // The first compactor holds the namespace, has read that no
            // manifest exists, and stands still for longer than its lease.
            let groups = collect_groups(&stopped, &stopped_db, &HashMap::new()).await;
            let hold = stopped.hold("tenant-1", "default").await.unwrap();
            if stopped_after_a_file {
                stopped
                    .put_file(
                        &hold,
                        &groups[0],
                        "segment-000001",
                        SegmentFileKind::TracePack,
                        encode_trace_pack(&groups[0].traces).unwrap(),
                    )
                    .await
                    .unwrap();
            }
            expire_lock(&directory, "compactor-b");

            // The other one takes the namespace over. Segment 1 is its own
            // now, published, and its hot spans are deleted.
            let written = other.compact(&other_db).await.expect("a takes over");
            assert_eq!(written[0].segment_id, "segment-000001");
            assert!(other_db.scan_all_spans().await.unwrap().is_empty());
            let published = read_manifest(&store, "segments", "tenant-1", "default")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(published.owner, "compactor-a");

            // The first one goes on where it stopped: it writes the files
            // of what it takes for segment 1 and publishes.
            let entry = stopped
                .write_segment_files(&groups[0], "segment-000001", &hold)
                .await
                .unwrap();
            let error = publish_held(
                &store,
                "segments",
                &first_manifest("compactor-b", entry),
                &hold,
            )
            .await
            .expect_err("the hold is lost");
            assert!(
                matches!(error, CompactError::ManifestLocked { ref owner, .. } if owner == "compactor-a"),
                "{error}"
            );

            // What the other published is as it was, and reads.
            let manifest = read_manifest(&store, "segments", "tenant-1", "default")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(manifest, published);
            assert_files_match(&store, &manifest).await;
            assert_eq!(
                pack_trace(&store, &manifest.segments[0], "trace-a").await,
                Some(ours)
            );
            // The first one's span is still in its hot store, and a whole
            // pass of it is refused as well.
            drop(hold);
            assert!(stopped.compact(&stopped_db).await.is_err());
            assert_eq!(stopped_db.scan_all_spans().await.unwrap(), vec![theirs]);
            assert_files_match(&store, &manifest).await;
        }
    }

    #[tokio::test]
    async fn a_compactor_stopped_past_its_lease_does_not_publish_after_a_takeover_that_died() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let store = local_store(root.path());
        let compactor = |owner: &str| {
            Compactor::new(local_store(root.path()), "segments")
                .with_local_manifests(LocalManifests::new(root.path(), owner))
        };
        let (stopped, other) = (compactor("compactor-b"), compactor("compactor-a"));
        let directory = root.path().join("segments/tenant-1/default");
        let stopped_db = TraceLakeDb::open_in_memory("/test-stale-publish-b")
            .await
            .expect("db should open");
        let other_db = TraceLakeDb::open_in_memory("/test-stale-publish-a")
            .await
            .expect("db should open");
        let theirs = vec![
            make_span("tenant-1", "default", "trace-b", "span-1", 1),
            make_span("tenant-1", "default", "trace-b", "span-2", 2),
        ];
        stopped_db.put_spans(&theirs).await.unwrap();
        other_db
            .put_span(&make_span("tenant-1", "default", "trace-a", "span-a", 1))
            .await
            .unwrap();
        let pack = |group: &TraceGroup| encode_trace_pack(&group.traces).unwrap();

        // The first compactor holds the namespace, writes the pack of its
        // segment 1, and stands still for longer than its lease.
        let groups = collect_groups(&stopped, &stopped_db, &HashMap::new()).await;
        let hold = stopped.hold("tenant-1", "default").await.unwrap();
        let pack_file = stopped
            .put_file(
                &hold,
                &groups[0],
                "segment-000001",
                SegmentFileKind::TracePack,
                pack(&groups[0]),
            )
            .await
            .unwrap();
        expire_lock(&directory, "compactor-b");

        // The other one takes the namespace over, writes the pack of its
        // own segment 1, and is killed before it publishes. Its lease runs
        // out.
        let other_groups = collect_groups(&other, &other_db, &HashMap::new()).await;
        let other_hold = other.hold("tenant-1", "default").await.expect("takeover");
        other
            .put_file(
                &other_hold,
                &other_groups[0],
                "segment-000001",
                SegmentFileKind::TracePack,
                pack(&other_groups[0]),
            )
            .await
            .unwrap();
        drop(other_hold);
        drop(other);
        expire_lock(&directory, "compactor-a");

        // The first one goes on: the next file of its segment, then the
        // publish. No manifest was published meanwhile, and every name it
        // is about to publish exists. Still the namespace was another's in
        // between, and the publish is refused.
        let bloom_file = stopped
            .put_file(
                &hold,
                &groups[0],
                "segment-000001",
                SegmentFileKind::Bloom,
                build_segment_bloom(&groups[0]),
            )
            .await
            .unwrap();
        let entry = SegmentEntry {
            segment_id: "segment-000001".to_string(),
            trace_count: 1,
            span_count: 2,
            tier: Default::default(),
            files: vec![pack_file, bloom_file],
            stats: Default::default(),
            record_stats: None,
        };
        let error = publish_held(
            &store,
            "segments",
            &first_manifest("compactor-b", entry),
            &hold,
        )
        .await
        .expect_err("the namespace was another's in between");
        assert!(
            matches!(error, CompactError::ManifestLocked { ref owner, .. } if owner == "compactor-a"),
            "{error}"
        );
        assert!(
            read_manifest(&store, "segments", "tenant-1", "default")
                .await
                .unwrap()
                .is_none()
        );
        let final_names = file_names(&directory)
            .into_iter()
            .filter(|name| name.starts_with("segment-") && !name.ends_with(".staged"))
            .count();
        assert_eq!(final_names, 0, "no file got a name a manifest could use");
        assert_eq!(stopped_db.scan_all_spans().await.unwrap(), theirs);
        drop(hold);

        // Its next pass starts over from what is on disk and publishes its
        // own files.
        let written = stopped.compact(&stopped_db).await.expect("b publishes");
        assert_eq!(written.len(), 1);
        let manifest = read_manifest(&store, "segments", "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.owner, "compactor-b");
        assert_eq!(manifest.segments, written);
        assert_files_match(&store, &manifest).await;
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-b").await,
            Some(theirs)
        );
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-a").await,
            None
        );
        assert!(stopped_db.scan_all_spans().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn files_a_killed_publish_left_under_final_names_are_replaced_by_the_next_publish() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let store = local_store(root.path());
        let local = LocalManifests::new(root.path(), "compactor-a");
        let compactor =
            Compactor::new(Arc::clone(&store), "segments").with_local_manifests(local.clone());
        let db = TraceLakeDb::open_in_memory("/test-killed-inside-publish")
            .await
            .expect("db should open");
        let directory = local.directory("segments/tenant-1/default");
        let first = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        db.put_span(&first).await.unwrap();

        // The kill: every file of segment 1 has its final name, no manifest
        // names them, and the hot span is untouched.
        let groups = collect_groups(&compactor, &db, &HashMap::new()).await;
        let hold = compactor.hold("tenant-1", "default").await.unwrap();
        let unpublished = compactor
            .write_segment_files(&groups[0], "segment-000001", &hold)
            .await
            .unwrap();
        drop(hold);
        assert_eq!(name_staged_files(&directory), 8);
        let left = snapshot(&directory, &file_names(&directory));

        // More arrives before the next pass, so every file differs.
        let second = make_span("tenant-1", "default", "trace-2", "span-b", 2);
        db.put_span(&second).await.unwrap();
        let written = compactor.compact(&db).await.expect("recovering pass");
        assert_eq!(written.len(), 1);
        assert_eq!(written[0].segment_id, "segment-000001");
        assert_ne!(written[0].files, unpublished.files);

        let manifest = read_manifest(&store, "segments", "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.segments, written);
        assert_files_match(&store, &manifest).await;
        for (name, bytes) in &left {
            if name.ends_with(".tracepack") {
                assert_ne!(&std::fs::read(directory.join(name)).unwrap(), bytes);
            }
        }
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-1").await,
            Some(vec![first])
        );
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-2").await,
            Some(vec![second])
        );
        assert!(db.scan_all_spans().await.unwrap().is_empty());
        assert!(
            file_names(&directory)
                .iter()
                .all(|name| !name.ends_with(".staged")),
            "the publish left no staged file"
        );
    }

    /// Copies every file of a directory on disk, to put them back later.
    fn snapshot(directory: &std::path::Path, names: &[String]) -> Vec<(String, Vec<u8>)> {
        names
            .iter()
            .map(|name| (name.clone(), std::fs::read(directory.join(name)).unwrap()))
            .collect()
    }

    #[tokio::test]
    async fn files_left_by_crashes_on_a_local_store_are_removed_by_the_orphan_cleaner() {
        let root = tempfile::TempDir::new().expect("temp dir");
        let store = local_store(root.path());
        let local = LocalManifests::new(root.path(), "compactor-a");
        let compactor =
            Compactor::new(Arc::clone(&store), "segments").with_local_manifests(local.clone());
        let db = TraceLakeDb::open_in_memory("/test-local-orphans")
            .await
            .expect("db should open");
        let directory = local.directory("segments/tenant-1/default");
        let segment_files = |names: Vec<String>| -> Vec<String> {
            names
                .into_iter()
                .filter(|name| name.starts_with("segment-"))
                .collect()
        };
        let clean = |grace| crate::clean_orphans(&local, "segments", grace);

        // Crash 1, twice: the files of segment 1 are written and not
        // published. The first time the pass is killed before its publish,
        // and the files are under their staged names. The second time it
        // is killed inside the publish, when the files have their final
        // names and the manifest is not replaced yet. Then the trace is
        // deleted before any later pass, so no pass ever writes segment 1
        // again.
        let span = make_span("tenant-1", "default", "trace-1", "span-a", 1);
        db.put_span(&span).await.unwrap();
        let groups = collect_groups(&compactor, &db, &HashMap::new()).await;
        for killed_inside_the_publish in [true, false] {
            let hold = compactor.hold("tenant-1", "default").await.unwrap();
            compactor
                .write_segment_files(&groups[0], "segment-000001", &hold)
                .await
                .unwrap();
            drop(hold);
            if killed_inside_the_publish {
                assert_eq!(name_staged_files(&directory), 8);
            }
        }
        db.delete_trace("tenant-1", "default", "trace-1")
            .await
            .unwrap();
        assert!(compactor.compact(&db).await.expect("pass").is_empty());
        let left = segment_files(file_names(&directory));
        assert_eq!(left.len(), 16);
        let staged = left.iter().filter(|name| name.ends_with(".staged")).count();
        assert_eq!(staged, 8);

        // The staged files go at once. The files under final names stay
        // inside the grace period and go after it.
        let report = clean(crate::DEFAULT_ORPHAN_GRACE).await.unwrap();
        assert_eq!(report.deleted.len(), 8);
        assert!(report.deleted.iter().all(|path| {
            path.extension()
                .is_some_and(|extension| extension == "staged")
        }));
        assert_eq!(report.young, 8);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let report = clean(std::time::Duration::from_millis(10)).await.unwrap();
        assert_eq!(report.deleted.len(), 8);
        assert!(segment_files(file_names(&directory)).is_empty());

        // Crash 2: a rewrite publishes its manifest and is killed before it
        // deletes the files of the segment it replaced.
        let gone = make_span("tenant-1", "default", "trace-2", "span-a", 1);
        let kept = make_span("tenant-1", "default", "trace-3", "span-b", 2);
        db.put_spans(&[gone, kept.clone()]).await.unwrap();
        compactor.compact(&db).await.expect("compact");
        let replaced = snapshot(&directory, &segment_files(file_names(&directory)));
        assert_eq!(replaced.len(), 8);
        db.delete_trace("tenant-1", "default", "trace-2")
            .await
            .unwrap();
        assert!(compactor.compact(&db).await.expect("rewrite").is_empty());
        for (name, bytes) in &replaced {
            std::fs::write(directory.join(name), bytes).unwrap();
        }
        assert_eq!(segment_files(file_names(&directory)).len(), 16);

        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let report = clean(std::time::Duration::from_millis(10)).await.unwrap();
        assert_eq!(report.deleted.len(), 8);
        assert!(report.locked.is_empty() && report.failed.is_empty());

        // What is left is exactly what the manifest names, and it reads.
        let manifest = read_manifest(&store, "segments", "tenant-1", "default")
            .await
            .unwrap()
            .unwrap();
        assert!(manifest.deleted.is_empty() && manifest.hot_deletes_pending.is_empty());
        let mut named: Vec<String> = manifest
            .segments
            .iter()
            .flat_map(|entry| &entry.files)
            .map(|file| file.path.rsplit('/').next().unwrap().to_string())
            .collect();
        named.sort();
        assert_eq!(segment_files(file_names(&directory)), named);
        assert_files_match(&store, &manifest).await;
        assert_eq!(
            pack_trace(&store, &manifest.segments[0], "trace-3").await,
            Some(vec![kept])
        );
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

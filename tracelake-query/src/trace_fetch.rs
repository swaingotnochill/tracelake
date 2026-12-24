//! `get_trace()`: fetch one full trace by id, merging the hot SlateDB store
//! with compacted segments.

use slatedb::object_store::{ObjectStore, path::Path};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use thiserror::Error;
use tracelake_compact::{CachedTextIndex, TracePackWriter, read_manifest};
use tracelake_core::{
    BloomFilter, KeyError, SegmentEntry, SegmentFile, SegmentFileKind, SegmentManifest, Span,
    Tombstone, Trace, trace_prefix,
};
use tracelake_ingest::TraceLakeDb;

use crate::merge::merge_spans;
use crate::trace_search::cache::{ByteLru, budget_from_env};

/// Default byte budget of decoded segment bloom filters.
const DEFAULT_BLOOM_CACHE_BYTES: usize = 32 * 1024 * 1024;
/// Environment variable that overrides [`DEFAULT_BLOOM_CACHE_BYTES`].
const BLOOM_CACHE_BYTES_ENV: &str = "TRACELAKE_BLOOM_CACHE_BYTES";

/// Errors returned while fetching traces.
#[derive(Debug, Error)]
pub enum QueryError {
    #[error("trace lookup arguments are invalid: {0}")]
    Key(#[from] KeyError),

    #[error("hot store read failed: {0}")]
    Hot(#[from] tracelake_ingest::IngestError),

    #[error("segment read failed: {0}")]
    Segment(#[from] tracelake_compact::CompactError),

    #[error("trace pack decode failed: {0}")]
    Pack(#[from] tracelake_core::TracePackError),

    #[error("record pack decode failed: {0}")]
    RecordPack(#[from] tracelake_core::RecordPackError),

    #[error("text index failed: {0}")]
    Text(#[from] tracelake_compact::TextIndexError),

    #[error("bloom filter decode failed: {0}")]
    Bloom(#[from] tracelake_core::BloomError),

    #[error("path index decode failed: {0}")]
    PathIndex(#[from] tracelake_core::PathIndexError),

    #[error("object store io failed: {0}")]
    ObjectStore(#[from] slatedb::object_store::Error),

    #[error("segment {segment_id} lists no {kind} file")]
    MissingSegmentFile {
        segment_id: String,
        kind: &'static str,
    },

    #[error("segment {segment_id} lists no record pack")]
    MissingRecordPack { segment_id: String },

    #[error("table '{table}' has no registered schema")]
    SchemaMissing { table: String },

    #[error("query is invalid: {reason}")]
    InvalidQuery { reason: String },

    #[error("record does not match its schema: {0}")]
    Record(#[from] tracelake_core::RecordError),

    #[error("aggregation failed: {reason}")]
    Aggregate { reason: String },

    #[error("trace summary failed: {0}")]
    Summary(#[from] tracelake_core::TraceSummaryError),

    #[error("stored span cannot be decoded: {0}")]
    SpanDecode(serde_json::Error),

    #[error(
        "compaction replaced segment files {attempts} times while this read followed them; \
         try again"
    )]
    Overtaken { attempts: usize },
}

impl QueryError {
    /// Whether the error is an object-store read of a file that does not
    /// exist, which is what a reader sees when compaction replaces a segment
    /// between the manifest read and the file read.
    pub fn is_missing_object(&self) -> bool {
        self.missing_object().is_some()
    }

    /// The path of the object that does not exist, for an error that
    /// [`Self::is_missing_object`].
    fn missing_object(&self) -> Option<&str> {
        use slatedb::object_store::Error as StoreError;
        match self {
            QueryError::ObjectStore(StoreError::NotFound { path, .. })
            | QueryError::Segment(tracelake_compact::CompactError::ObjectStore(
                StoreError::NotFound { path, .. },
            )) => Some(path),
            _ => None,
        }
    }
}

/// Most attempts of one read that compaction keeps overtaking.
const MAX_READ_ATTEMPTS: usize = 5;
const _: () = assert!(MAX_READ_ATTEMPTS > 0);

/// How many namespaces may keep a hot text index. Beyond this the cache is
/// cleared, which bounds memory when a process serves many namespaces.
const MAX_CACHED_HOT_INDEXES: usize = 32;
const _: () = assert!(MAX_CACHED_HOT_INDEXES > 0);

pub(crate) struct HotTextState {
    pub version: u64,
    pub base: Arc<CachedTextIndex>,
    pub fingerprints: HashMap<(String, String), u64>,
    pub deltas: Vec<Arc<CachedTextIndex>>,
    pub delta_spans: usize,
}

type HotTextEntries = HashMap<(String, String), Arc<Mutex<HotTextState>>>;

/// Hot text indexes keyed by tenant and namespace. A base index is reused
/// across writes; new spans form small delta indexes, and an update or delete
/// forces a full rebuild.
#[derive(Default)]
pub(crate) struct HotTextCache {
    builds: AtomicU64,
    entries: Mutex<HotTextEntries>,
}

impl HotTextCache {
    pub(crate) fn state(&self, key: &(String, String)) -> Option<Arc<Mutex<HotTextState>>> {
        let entries = match self.entries.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };

        entries.get(key).map(Arc::clone)
    }

    pub(crate) fn store_state(&self, key: (String, String), state: Arc<Mutex<HotTextState>>) {
        let mut entries = match self.entries.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };

        if entries.len() >= MAX_CACHED_HOT_INDEXES {
            entries.clear();
            assert!(entries.is_empty());
        }
        entries.insert(key, state);
        assert!(entries.len() <= MAX_CACHED_HOT_INDEXES);
    }

    pub(crate) fn record_build(&self) {
        self.builds.fetch_add(1, Ordering::Relaxed);
    }
}

/// Reads traces by merging the hot SlateDB store with compacted segments.
/// Cloning shares the hot store, segment stores, decoded bloom filters,
/// hot text indexes, and trace-pack metadata.
#[derive(Clone)]
pub struct TraceLakeReader {
    pub(crate) db: TraceLakeDb,
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) packs: TracePackWriter,
    pub(crate) base_path: String,
    pub(crate) hot_text: Arc<HotTextCache>,
    pub(crate) search: Arc<crate::trace_search::cache::SearchCaches>,
    pub(crate) blooms: Arc<ByteLru<String, BloomFilter>>,
}

impl TraceLakeReader {
    /// Creates a reader over one hot store and one segment store. The
    /// `base_path` must match the compactor's, e.g. `tracelake/segments`.
    pub fn new(db: TraceLakeDb, store: Arc<dyn ObjectStore>, base_path: impl Into<String>) -> Self {
        Self {
            db,
            packs: TracePackWriter::new(Arc::clone(&store)),
            store,
            base_path: base_path.into(),
            hot_text: Arc::new(HotTextCache::default()),
            search: Arc::new(crate::trace_search::cache::SearchCaches::default()),
            blooms: Arc::new(ByteLru::new(budget_from_env(
                BLOOM_CACHE_BYTES_ENV,
                DEFAULT_BLOOM_CACHE_BYTES,
            ))),
        }
    }

    /// Caches hot and warm segment blocks under `dir`, which is expected to be
    /// disposable local storage.
    pub fn with_pack_cache(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.packs = self.packs.clone().with_cache(dir);
        self
    }

    /// Number of hot text indexes built by this reader. A repeated search with
    /// no writes between leaves it unchanged.
    pub fn hot_text_index_builds(&self) -> u64 {
        self.hot_text.builds.load(Ordering::Relaxed)
    }

    /// Runs a read that merges the hot store with segments, so that a
    /// compaction pass running beside it cannot make it miss a span, show a
    /// deleted trace or record, or fail.
    ///
    /// The read comes in two parts. `take` reads the hot store (spans or
    /// records, and tombstones) and then the manifest, in that order, and
    /// nothing else. `read` gets what `take` returned and reads the segment
    /// files the manifest names.
    ///
    /// Why the hot store first: a pass publishes a segment before it deletes
    /// the hot spans that went into it, so a read that finds a hot span gone
    /// finds its segment in the manifest it reads next; with the manifest
    /// read first, the span could be in neither. Where both hold it, the
    /// merge keeps one copy, the hot one. A pass likewise publishes a
    /// tombstone in the manifest before it deletes the hot tombstone, and
    /// drops it from the manifest only in the publish that removes the
    /// trace from every segment.
    ///
    /// Two things can still overtake a read:
    ///
    /// - Compaction takes keys out of the hot store between the two reads
    ///   of `take` ([`TraceLakeDb::compaction_epoch`] moves). The order
    ///   above covers what one pass does. It does not cover a delete
    ///   followed by a whole pass in that gap: the hot spans would be from
    ///   before the delete and the segments from after it, with the trace's
    ///   compacted spans gone. So `take` runs again until the epoch stood
    ///   still around it. What it returns then is a pair no compaction
    ///   delete separates, and segment files never change, so nothing that
    ///   happens later can make the answer inconsistent.
    /// - A segment file the manifest names is gone when `read` asks for it.
    ///   A rewrite (after deletes or retention, or a table migration)
    ///   publishes a manifest that names replacement segments and then
    ///   deletes the files it replaced. The whole read starts over and
    ///   follows the newer manifest; a segment number is never used twice,
    ///   so it cannot meet the missing file again. When the same file is
    ///   missing twice in a row, the manifest read a moment ago names a file
    ///   that does not exist, which no retry repairs: the read fails with
    ///   that error.
    ///
    /// Both retries stop after [`MAX_READ_ATTEMPTS`]. An unstable hot-read
    /// epoch, or a different missing segment file on every attempt, fails with
    /// [`QueryError::Overtaken`], which tells the caller that the same request
    /// can succeed a moment later.
    pub(crate) async fn read_beside_compaction<Taken, T, Take, Read>(
        &self,
        mut take: impl FnMut() -> Take,
        mut read: impl FnMut(Taken) -> Read,
    ) -> Result<T, QueryError>
    where
        Take: Future<Output = Result<Taken, QueryError>>,
        Read: Future<Output = Result<T, QueryError>>,
    {
        let mut missing: Option<String> = None;
        for attempt in 0..MAX_READ_ATTEMPTS {
            assert!(attempt < MAX_READ_ATTEMPTS);
            let taken = self.take_unseparated(&mut take).await?;
            match read(taken).await {
                Err(error) if error.is_missing_object() => {
                    let path = error.missing_object().map(str::to_string);
                    assert!(path.is_some());
                    if path == missing {
                        assert_eq!(path, missing);
                        return Err(error);
                    }
                    missing = path;
                }
                other => return other,
            }
        }
        assert!(missing.is_some());
        Err(QueryError::Overtaken {
            attempts: MAX_READ_ATTEMPTS,
        })
    }

    /// Runs `take` until compaction took nothing out of the hot store while
    /// it ran, at most [`MAX_READ_ATTEMPTS`] times.
    async fn take_unseparated<Taken, Take>(
        &self,
        take: &mut impl FnMut() -> Take,
    ) -> Result<Taken, QueryError>
    where
        Take: Future<Output = Result<Taken, QueryError>>,
    {
        for attempt in 1..=MAX_READ_ATTEMPTS {
            assert!(attempt <= MAX_READ_ATTEMPTS);
            let epoch = self.db.compaction_epoch();
            let taken = take().await?;
            if self.db.compaction_epoch() == epoch {
                return Ok(taken);
            }
        }
        Err(QueryError::Overtaken {
            attempts: MAX_READ_ATTEMPTS,
        })
    }

    /// The hot store's part of some traces of one namespace: each trace's
    /// hot spans, and the ids of the traces deleted in the hot store.
    ///
    /// A writer takes both from one snapshot of its hot mirror, so they
    /// belong to one moment. A read-only handle has no mirror, and a
    /// snapshot there scans the whole namespace; it scans the traces, then
    /// the tombstones. A delete removes a trace's hot spans and writes its
    /// tombstone in one write, so in this order a delete that lands between
    /// the two scans hides the trace instead of leaving its compacted part.
    async fn hot_traces<'a>(
        &self,
        tenant_id: &str,
        namespace: &str,
        trace_ids: &[&'a str],
    ) -> Result<(HashMap<&'a str, Vec<Span>>, HashSet<String>), QueryError> {
        let mut spans = HashMap::new();
        if self.db.is_read_only() {
            for trace_id in trace_ids {
                let hot = self
                    .db
                    .get_trace_spans(tenant_id, namespace, trace_id)
                    .await?;
                spans.insert(*trace_id, hot);
            }
            assert!(spans.len() <= trace_ids.len());
            assert!(spans.keys().all(|id| trace_ids.contains(id)));
            let tombstones = self.db.scan_trace_tombstones(tenant_id, namespace).await?;
            let deleted = hot_tombstone_ids(tombstones);
            if trace_ids.is_empty() {
                assert!(spans.is_empty());
            }
            return Ok((spans, deleted));
        }
        let hot = self.db.hot_namespace(tenant_id, namespace).await?;
        for trace_id in trace_ids {
            if let Some(trace) = hot.trace(trace_id) {
                spans.insert(*trace_id, trace.spans()?);
            }
        }
        assert!(spans.len() <= trace_ids.len());
        assert!(spans.keys().all(|id| trace_ids.contains(id)));
        let deleted: HashSet<String> = hot.tombstones.iter().map(|t| t.id.clone()).collect();
        assert!(deleted.len() <= hot.tombstones.len());
        Ok((spans, deleted))
    }

    /// The ids of the traces deleted in the hot store of one namespace.
    pub(crate) async fn hot_tombstones(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<HashSet<String>, QueryError> {
        if self.db.is_read_only() {
            let tombstones = self.db.scan_trace_tombstones(tenant_id, namespace).await?;
            let count = tombstones.len();
            let deleted = hot_tombstone_ids(tombstones);
            assert!(deleted.len() <= count);
            return Ok(deleted);
        }
        let hot = self.db.hot_namespace(tenant_id, namespace).await?;
        let deleted: HashSet<String> = hot.tombstones.iter().map(|t| t.id.clone()).collect();
        assert!(deleted.len() <= hot.tombstones.len());
        Ok(deleted)
    }

    /// Every hot span of one namespace, in key order, and the ids of the
    /// traces deleted in the hot store; from one moment on a writer, spans
    /// before tombstones on a read-only handle, as [`Self::hot_traces`].
    pub(crate) async fn hot_spans(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<(Vec<Span>, HashSet<String>), QueryError> {
        if self.db.is_read_only() {
            let spans = self.db.get_namespace_spans(tenant_id, namespace).await?;
            let tombstones = self.db.scan_trace_tombstones(tenant_id, namespace).await?;
            let count = tombstones.len();
            let deleted = hot_tombstone_ids(tombstones);
            assert!(deleted.len() <= count);
            return Ok((spans, deleted));
        }
        let hot = self.db.hot_namespace(tenant_id, namespace).await?;
        let declared_spans = hot.span_count();
        let mut spans = Vec::with_capacity(declared_spans);
        for trace in &hot.traces {
            spans.extend(trace.spans()?);
        }
        assert!(spans.len() <= declared_spans);
        let deleted: HashSet<String> = hot.tombstones.iter().map(|t| t.id.clone()).collect();
        assert!(deleted.len() <= hot.tombstones.len());
        Ok((spans, deleted))
    }

    /// Fetches one full trace by id.
    ///
    /// Every published segment for the (tenant, namespace) is checked: the
    /// segment's bloom filter skips packs that cannot hold the trace, and the
    /// pack is read on a possible hit. The spans are then merged with any
    /// newer copies still in the hot store — on a span_id conflict the hot
    /// span wins, and newer segments override older ones.
    ///
    /// Returns `None` when no source holds a single span of the trace.
    pub async fn get_trace(
        &self,
        tenant_id: &str,
        namespace: &str,
        trace_id: &str,
    ) -> Result<Option<Trace>, QueryError> {
        let mut traces = self
            .get_traces_of(tenant_id, namespace, &[trace_id])
            .await?;
        assert!(traces.len() <= 1);
        let spans = traces.remove(trace_id);
        assert!(traces.is_empty());
        Ok(spans.map(|spans| Trace {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            trace_id: trace_id.to_string(),
            spans,
        }))
    }

    /// Reads one trace from a single segment: the bloom filter is checked
    /// first and the pack is only read on a possible hit. Segments without a
    /// bloom file skip straight to the pack read. Returns `None` when the
    /// segment cannot hold the trace.
    pub(crate) async fn read_segment_trace(
        &self,
        entry: &SegmentEntry,
        trace_id: &str,
    ) -> Result<Option<Vec<Span>>, QueryError> {
        if let Some(bloom) = self.read_bloom(entry).await?
            && !bloom.contains(trace_id.as_bytes())
        {
            return Ok(None);
        }
        self.read_pack_trace(entry, trace_id).await
    }

    /// Fetches several traces of one namespace, as [`Self::get_trace`] does
    /// one at a time, reading the manifest, the tombstones, and each
    /// segment's bloom filter once. A trace without spans is not in the map.
    pub async fn get_traces(
        &self,
        tenant_id: &str,
        namespace: &str,
        trace_ids: &[String],
    ) -> Result<HashMap<String, Vec<Span>>, QueryError> {
        let trace_ids: Vec<&str> = trace_ids.iter().map(String::as_str).collect();
        let traces = self.get_traces_of(tenant_id, namespace, &trace_ids).await?;
        assert!(
            traces
                .keys()
                .all(|id| trace_ids.iter().any(|wanted| wanted == id))
        );
        assert!(traces.values().all(|spans| !spans.is_empty()));
        Ok(traces)
    }

    async fn get_traces_of(
        &self,
        tenant_id: &str,
        namespace: &str,
        trace_ids: &[&str],
    ) -> Result<HashMap<String, Vec<Span>>, QueryError> {
        let mut validated = 0usize;
        for trace_id in trace_ids {
            trace_prefix(tenant_id, namespace, trace_id)?;
            validated += 1;
        }
        assert_eq!(validated, trace_ids.len());
        let traces = self
            .read_beside_compaction(
                || async move {
                    let hot = self.hot_traces(tenant_id, namespace, trace_ids).await?;
                    let manifest =
                        read_manifest(&self.store, &self.base_path, tenant_id, namespace).await?;
                    Ok((hot, manifest))
                },
                |((hot, hot_deleted), manifest)| async move {
                    let deleted = deleted_ids(hot_deleted, manifest.as_ref());
                    self.merge_traces(trace_ids, hot, &deleted, manifest.as_ref())
                        .await
                },
            )
            .await?;
        assert!(traces.keys().all(|id| trace_ids.contains(&id.as_str())));
        assert!(traces.values().all(|spans| !spans.is_empty()));
        Ok(traces)
    }

    /// Merges the hot spans of the wanted traces with their spans in the
    /// manifest's segments, leaving out deleted traces.
    async fn merge_traces(
        &self,
        trace_ids: &[&str],
        mut hot: HashMap<&str, Vec<Span>>,
        deleted: &HashSet<String>,
        manifest: Option<&SegmentManifest>,
    ) -> Result<HashMap<String, Vec<Span>>, QueryError> {
        let wanted: Vec<&str> = trace_ids
            .iter()
            .copied()
            .filter(|trace_id| !deleted.contains(*trace_id))
            .collect();
        assert!(wanted.len() <= trace_ids.len());
        assert!(wanted.iter().all(|trace_id| !deleted.contains(*trace_id)));

        let mut layers: HashMap<&str, Vec<Vec<Span>>> = HashMap::new();
        for entry in manifest.iter().flat_map(|manifest| &manifest.segments) {
            let bloom = self.read_bloom(entry).await?;
            for trace_id in &wanted {
                if bloom
                    .as_ref()
                    .is_some_and(|bloom| !bloom.contains(trace_id.as_bytes()))
                {
                    continue;
                }
                if let Some(spans) = self.read_pack_trace(entry, trace_id).await? {
                    layers.entry(trace_id).or_default().push(spans);
                }
            }
        }

        let mut traces = HashMap::new();
        for trace_id in wanted {
            let mut trace_layers = layers.remove(trace_id).unwrap_or_default();
            trace_layers.push(hot.remove(trace_id).unwrap_or_default());
            let spans = merge_spans(&trace_layers);
            if !spans.is_empty() {
                traces.insert(trace_id.to_string(), spans);
            }
        }
        assert!(traces.len() <= trace_ids.len());
        assert!(
            traces
                .keys()
                .all(|id| trace_ids.contains(&id.as_str()) && !deleted.contains(id))
        );
        assert!(traces.values().all(|spans| !spans.is_empty()));
        if trace_ids.is_empty() {
            assert!(traces.is_empty());
        }
        Ok(traces)
    }

    /// A segment's bloom filter, or `None` for a segment without one.
    async fn read_bloom(
        &self,
        entry: &SegmentEntry,
    ) -> Result<Option<Arc<BloomFilter>>, QueryError> {
        let Some(bloom_file) = segment_file(entry, SegmentFileKind::Bloom) else {
            return Ok(None);
        };
        Ok(Some(self.bloom_for_file(&bloom_file.path).await?))
    }

    /// Reads and decodes one bloom object, reusing a cached decoded filter.
    pub(crate) async fn bloom_for_file(&self, path: &str) -> Result<Arc<BloomFilter>, QueryError> {
        if let Some(bloom) = self.blooms.get(&path.to_string()) {
            return Ok(bloom);
        }
        let bytes = self.store.get(&Path::from(path)).await?.bytes().await?;
        let bloom = Arc::new(BloomFilter::decode(&bytes)?);
        self.blooms.insert(
            path.to_string(),
            Arc::clone(&bloom),
            bytes.len().saturating_add(path.len()),
        );
        Ok(bloom)
    }

    /// Reads one trace from a segment's trace pack.
    async fn read_pack_trace(
        &self,
        entry: &SegmentEntry,
        trace_id: &str,
    ) -> Result<Option<Vec<Span>>, QueryError> {
        let pack_file = segment_file(entry, SegmentFileKind::TracePack).ok_or(
            QueryError::MissingSegmentFile {
                segment_id: entry.segment_id.clone(),
                kind: SegmentFileKind::TracePack.extension(),
            },
        )?;
        assert_eq!(pack_file.kind, SegmentFileKind::TracePack);
        assert!(
            entry
                .files
                .iter()
                .any(|file| file.kind == SegmentFileKind::TracePack)
        );

        Ok(self
            .packs
            .read_trace_tiered(&pack_file.path, trace_id, entry.tier)
            .await?)
    }
}

/// The ids deleted in the hot store together with the ids the manifest
/// lists as deleted.
pub(crate) fn deleted_ids(
    hot: HashSet<String>,
    manifest: Option<&SegmentManifest>,
) -> HashSet<String> {
    let hot_count = hot.len();
    let manifest_count: usize = manifest.iter().map(|manifest| manifest.deleted.len()).sum();
    let mut ids = hot;
    ids.extend(
        manifest
            .iter()
            .flat_map(|manifest| &manifest.deleted)
            .map(|tombstone| tombstone.id.clone()),
    );
    assert!(ids.len() >= hot_count);
    assert!(ids.len() <= hot_count.saturating_add(manifest_count));
    ids
}

/// The ids of hot tombstones scanned with their storage keys.
pub(crate) fn hot_tombstone_ids(hot: Vec<(Vec<u8>, Tombstone)>) -> HashSet<String> {
    let input_len = hot.len();
    let ids: HashSet<String> = hot.into_iter().map(|(_, tombstone)| tombstone.id).collect();
    assert!(ids.len() <= input_len);
    if input_len == 0 {
        assert!(ids.is_empty());
    }
    ids
}

/// Finds one file of a kind in a segment entry.
fn segment_file(entry: &SegmentEntry, kind: SegmentFileKind) -> Option<&SegmentFile> {
    let file = entry.files.iter().find(|file| file.kind == kind);
    if let Some(file) = file {
        assert_eq!(file.kind, kind);
    }
    file
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use chrono::{TimeZone, Utc};
    use futures::stream::BoxStream;
    use serde_json::json;
    use slatedb::object_store::memory::InMemory;
    use slatedb::object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions,
        PutOptions, PutPayload, PutResult, Result as StoreResult,
    };
    use std::sync::atomic::AtomicUsize;
    use tracelake_compact::Compactor;
    use tracelake_core::{Span, SpanStatus, SpanType};

    const BASE_PATH: &str = "tracelake/segments";

    #[derive(Debug)]
    struct CountingStore {
        inner: Arc<dyn ObjectStore>,
        bloom_reads: AtomicUsize,
        pack_heads: AtomicUsize,
    }

    impl CountingStore {
        fn new(inner: Arc<dyn ObjectStore>) -> Self {
            Self {
                inner,
                bloom_reads: AtomicUsize::new(0),
                pack_heads: AtomicUsize::new(0),
            }
        }
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "CountingStore({})", self.inner)
        }
    }

    #[async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> StoreResult<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> StoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
            if location.as_ref().ends_with(".bloom") {
                self.bloom_reads.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.get_opts(location, options).await
        }

        async fn head(&self, location: &Path) -> StoreResult<ObjectMeta> {
            if location.as_ref().ends_with(".tracepack") {
                self.pack_heads.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.head(location).await
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn delete(&self, location: &Path) -> StoreResult<()> {
            self.inner.delete(location).await
        }

        async fn copy(&self, from: &Path, to: &Path) -> StoreResult<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> StoreResult<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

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

    /// Compacts `spans` through a fresh hot store onto `store`, simulating a
    /// compactor run whose hot store is afterwards dropped.
    async fn compact_spans(store: &Arc<dyn ObjectStore>, spans: &[Span]) {
        let db = TraceLakeDb::open_in_memory("/compact-source")
            .await
            .expect("compaction source db should open");
        db.put_spans(spans).await.expect("spans should write");
        Compactor::new(Arc::clone(store), BASE_PATH)
            .compact(&db)
            .await
            .expect("compaction should succeed");
    }

    /// Compacts one trace and returns a reader over an instrumented store.
    async fn counting_reader(name: &str) -> (Arc<CountingStore>, TraceLakeReader) {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let span = make_span("tenantid-1", "default", "trace-1", "span-a", 1);
        compact_spans(&inner, std::slice::from_ref(&span)).await;
        let store = Arc::new(CountingStore::new(inner));
        let db = TraceLakeDb::open_in_memory(name)
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, store.clone(), BASE_PATH);
        (store, reader)
    }

    #[tokio::test]
    async fn repeated_reads_share_decoded_blooms_and_pack_metadata() {
        let (store, reader) = counting_reader("/repeated-metadata").await;
        reader
            .get_trace("tenantid-1", "default", "trace-1")
            .await
            .expect("first read should succeed")
            .expect("trace should exist");
        let ids = vec!["trace-1".to_string()];
        reader
            .clone()
            .get_traces("tenantid-1", "default", &ids)
            .await
            .expect("read through a clone should succeed");

        assert_eq!(store.bloom_reads.load(Ordering::SeqCst), 1);
        assert_eq!(store.pack_heads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_zero_bloom_budget_fetches_each_time() {
        let (store, mut reader) = counting_reader("/disabled-bloom-cache").await;
        reader.blooms = Arc::new(ByteLru::new(0));
        for _ in 0..2 {
            reader
                .get_trace("tenantid-1", "default", "trace-1")
                .await
                .expect("read should succeed")
                .expect("trace should exist");
        }
        assert_eq!(store.bloom_reads.load(Ordering::SeqCst), 2);
        assert!(reader.blooms.is_empty());
    }

    #[tokio::test]
    async fn a_bloom_decode_error_is_not_cached() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        inner
            .put(&Path::from("bad.bloom"), b"not a bloom".as_slice().into())
            .await
            .expect("invalid bloom should write");
        let store = Arc::new(CountingStore::new(inner));
        let db = TraceLakeDb::open_in_memory("/invalid-bloom-cache")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, store.clone(), BASE_PATH);
        for _ in 0..2 {
            assert!(reader.bloom_for_file("bad.bloom").await.is_err());
        }
        assert_eq!(store.bloom_reads.load(Ordering::SeqCst), 2);
        assert!(reader.blooms.is_empty());
    }

    #[test]
    fn a_missing_object_is_recognised() {
        let missing = || slatedb::object_store::Error::NotFound {
            path: "segment-000001.bloom".to_string(),
            source: "gone".into(),
        };
        assert!(QueryError::ObjectStore(missing()).is_missing_object());
        assert!(
            QueryError::Segment(tracelake_compact::CompactError::ObjectStore(missing()))
                .is_missing_object()
        );
        let other = QueryError::InvalidQuery {
            reason: "x".to_string(),
        };
        assert!(!other.is_missing_object());
    }

    /// A reader over empty stores, for tests of the read protocol itself.
    async fn bare_reader(name: &str) -> TraceLakeReader {
        let db = TraceLakeDb::open_in_memory(name)
            .await
            .expect("db should open");
        db.hot_loaded().await.expect("hot store should load");
        TraceLakeReader::new(db, Arc::new(InMemory::new()), BASE_PATH)
    }

    /// What a reader can tell of a compaction pass at work: keys leave the
    /// hot store, which moves its compaction epoch.
    async fn compaction_takes_keys_out(reader: &TraceLakeReader) {
        let key = tracelake_core::encode_trace_tombstone_key("tenantid-1", "default", "trace-x")
            .expect("key should encode");
        reader
            .db
            .delete_keys(&[key])
            .await
            .expect("keys should delete");
    }

    fn gone(path: &str) -> QueryError {
        QueryError::ObjectStore(slatedb::object_store::Error::NotFound {
            path: path.to_string(),
            source: "gone".into(),
        })
    }

    /// Counts the calls of one part of a read.
    fn count(calls: &std::sync::atomic::AtomicUsize) -> usize {
        calls.fetch_add(1, Ordering::SeqCst) + 1
    }

    #[tokio::test]
    async fn a_take_that_compaction_overtook_is_taken_again() {
        let reader = bare_reader("/protocol-retake").await;
        let takes = std::sync::atomic::AtomicUsize::new(0);
        let (reader_ref, takes_ref) = (&reader, &takes);
        let answer = reader
            .read_beside_compaction(
                || async move {
                    let take = count(takes_ref);
                    // A pass takes keys out of the hot store while the
                    // first and the second take run.
                    if take <= 2 {
                        compaction_takes_keys_out(reader_ref).await;
                    }
                    Ok(take)
                },
                |taken| async move { Ok(taken) },
            )
            .await
            .expect("the read should succeed");
        assert_eq!(answer, 3, "the read gets the take that nothing overtook");
        assert_eq!(takes.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_take_that_is_overtaken_every_time_is_not_repeated_for_ever() {
        let reader = bare_reader("/protocol-retake-bound").await;
        let takes = std::sync::atomic::AtomicUsize::new(0);
        let (reader_ref, takes_ref) = (&reader, &takes);
        let answer = reader
            .read_beside_compaction(
                || async move {
                    let take = count(takes_ref);
                    assert!(take <= MAX_READ_ATTEMPTS, "take number {take}");
                    compaction_takes_keys_out(reader_ref).await;
                    Ok(take)
                },
                |taken| async move { Ok(taken) },
            )
            .await
            .expect_err("an unstable read must fail instead of accepting its last take");
        assert!(matches!(
            answer,
            QueryError::Overtaken {
                attempts: MAX_READ_ATTEMPTS
            }
        ));
        assert_eq!(takes.load(Ordering::SeqCst), MAX_READ_ATTEMPTS);
    }

    #[tokio::test]
    async fn a_read_that_finds_a_file_gone_starts_over_with_a_new_take() {
        let reader = bare_reader("/protocol-restart").await;
        let takes = std::sync::atomic::AtomicUsize::new(0);
        let reads = std::sync::atomic::AtomicUsize::new(0);
        let (takes_ref, reads_ref) = (&takes, &reads);
        let answer = reader
            .read_beside_compaction(
                || async move { Ok(count(takes_ref)) },
                |taken| async move {
                    match count(reads_ref) {
                        1 => Err(gone("segment-000001.bloom")),
                        _ => Ok(taken),
                    }
                },
            )
            .await
            .expect("the second attempt should succeed");
        assert_eq!(
            answer, 2,
            "the second attempt reads what the second take took"
        );
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn the_same_file_gone_twice_is_the_error_of_the_read() {
        let reader = bare_reader("/protocol-same-file").await;
        let reads = std::sync::atomic::AtomicUsize::new(0);
        let reads_ref = &reads;
        let answer: Result<(), QueryError> = reader
            .read_beside_compaction(
                || async move { Ok(()) },
                |()| async move {
                    count(reads_ref);
                    Err(gone("segment-000001.bloom"))
                },
            )
            .await;
        let error = answer.expect_err("a manifest that names a missing file is an error");
        assert_eq!(error.missing_object(), Some("segment-000001.bloom"));
        assert_eq!(reads.load(Ordering::SeqCst), 2, "one retry, then the error");
    }

    #[tokio::test]
    async fn a_read_that_finds_another_file_gone_every_time_gives_up_as_overtaken() {
        let reader = bare_reader("/protocol-overtaken").await;
        let takes = std::sync::atomic::AtomicUsize::new(0);
        let reads = std::sync::atomic::AtomicUsize::new(0);
        let (takes_ref, reads_ref) = (&takes, &reads);
        let answer: Result<(), QueryError> = reader
            .read_beside_compaction(
                || async move {
                    count(takes_ref);
                    Ok(())
                },
                |()| async move {
                    let read = count(reads_ref);
                    assert!(read <= MAX_READ_ATTEMPTS, "read number {read}");
                    Err(gone(&format!("segment-{read:06}.bloom")))
                },
            )
            .await;
        assert!(
            matches!(
                answer,
                Err(QueryError::Overtaken { attempts }) if attempts == MAX_READ_ATTEMPTS
            ),
            "{answer:?}"
        );
        assert_eq!(reads.load(Ordering::SeqCst), MAX_READ_ATTEMPTS);
        assert_eq!(takes.load(Ordering::SeqCst), MAX_READ_ATTEMPTS);
    }

    #[tokio::test]
    async fn an_error_that_is_no_missing_file_ends_the_read_at_once() {
        let reader = bare_reader("/protocol-other-error").await;
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let calls_ref = &calls;
        let invalid = || QueryError::InvalidQuery {
            reason: "x".to_string(),
        };
        let from_read: Result<(), QueryError> = reader
            .read_beside_compaction(
                || async move { Ok(()) },
                |()| async move {
                    count(calls_ref);
                    Err(invalid())
                },
            )
            .await;
        assert!(matches!(from_read, Err(QueryError::InvalidQuery { .. })));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let from_take: Result<(), QueryError> = reader
            .read_beside_compaction(
                || async move {
                    count(calls_ref);
                    Err::<(), _>(invalid())
                },
                |()| async move { Ok(()) },
            )
            .await;
        assert!(matches!(from_take, Err(QueryError::InvalidQuery { .. })));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn get_trace_returns_none_when_no_source_holds_the_trace() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-absent")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let fetched = reader
            .get_trace("tenantid-1", "default", "trace-absent")
            .await
            .expect("absent trace should not error");

        assert_eq!(fetched, None);
    }

    #[tokio::test]
    async fn get_trace_reads_hot_spans_before_compaction() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-hot")
            .await
            .expect("db should open");

        let later = make_span("tenantid-1", "default", "trace-1", "span-b", 2);
        let earlier = make_span("tenantid-1", "default", "trace-1", "span-a", 1);
        let other_trace = make_span("tenantid-1", "default", "trace-2", "span-x", 1);

        db.put_spans(&[later, earlier, other_trace])
            .await
            .expect("spans should write");

        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);
        let fetched = reader
            .get_trace("tenantid-1", "default", "trace-1")
            .await
            .expect("hot trace should fetch")
            .expect("trace should exist");

        assert_eq!(fetched.trace_id, "trace-1");
        assert_eq!(
            fetched
                .spans
                .iter()
                .map(|span| span.span_id.as_str())
                .collect::<Vec<_>>(),
            vec!["span-a", "span-b"]
        );
    }

    #[tokio::test]
    async fn get_trace_reads_compacted_segment_when_hot_store_is_empty() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let spans = vec![
            make_span("tenantid-1", "default", "trace-1", "span-a", 1),
            make_span("tenantid-1", "default", "trace-1", "span-b", 2),
        ];
        compact_spans(&store, &spans).await;

        // A hot store that no longer holds the compacted spans, as after
        // SlateDB drops the compacted SSTs.
        let db = TraceLakeDb::open_in_memory("/test-cold")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let fetched = reader
            .get_trace("tenantid-1", "default", "trace-1")
            .await
            .expect("cold trace should fetch")
            .expect("trace should exist");

        assert_eq!(fetched.spans, spans);
    }

    #[tokio::test]
    async fn get_trace_merges_compacted_and_hot_spans() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let compacted = vec![
            make_span("tenantid-1", "default", "trace-1", "span-a", 1),
            make_span("tenantid-1", "default", "trace-1", "span-b", 2),
        ];
        compact_spans(&store, &compacted).await;

        // Span written after the compaction, still only in the hot store.
        let hot = make_span("tenantid-1", "default", "trace-1", "span-c", 3);
        let db = TraceLakeDb::open_in_memory("/test-merge")
            .await
            .expect("db should open");
        db.put_spans(std::slice::from_ref(&hot))
            .await
            .expect("hot span should write");

        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);
        let fetched = reader
            .get_trace("tenantid-1", "default", "trace-1")
            .await
            .expect("merged trace should fetch")
            .expect("trace should exist");

        let mut expected = compacted;
        expected.push(hot);
        assert_eq!(fetched.spans, expected);
    }

    #[tokio::test]
    async fn get_trace_prefers_hot_span_on_span_id_conflict() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let compacted = make_span("tenantid-1", "default", "trace-1", "span-a", 1);
        compact_spans(&store, std::slice::from_ref(&compacted)).await;

        // The same span re-written after compaction with a newer status.
        let mut hot = make_span("tenantid-1", "default", "trace-1", "span-a", 1);
        hot.status = SpanStatus::Error;
        hot.error = Some("retried and failed".to_string());

        let db = TraceLakeDb::open_in_memory("/test-conflict")
            .await
            .expect("db should open");
        db.put_spans(std::slice::from_ref(&hot))
            .await
            .expect("hot span should write");

        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);
        let fetched = reader
            .get_trace("tenantid-1", "default", "trace-1")
            .await
            .expect("conflicting trace should fetch")
            .expect("trace should exist");

        assert_eq!(fetched.spans, vec![hot]);
    }

    #[tokio::test]
    async fn get_traces_answers_as_get_trace_does_for_each_trace() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let compacted = vec![
            make_span("tenantid-1", "default", "trace-cold", "span-a", 1),
            make_span("tenantid-1", "default", "trace-both", "span-b", 1),
            make_span("tenantid-1", "default", "trace-gone", "span-c", 1),
        ];
        compact_spans(&store, &compacted).await;

        let db = TraceLakeDb::open_in_memory("/test-get-traces")
            .await
            .expect("db should open");
        let mut newer = make_span("tenantid-1", "default", "trace-both", "span-b", 1);
        newer.status = SpanStatus::Error;
        db.put_spans(&[
            newer,
            make_span("tenantid-1", "default", "trace-both", "span-d", 2),
            make_span("tenantid-1", "default", "trace-hot", "span-e", 1),
        ])
        .await
        .expect("hot spans should write");
        db.delete_trace("tenantid-1", "default", "trace-gone")
            .await
            .expect("trace should delete");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let ids: Vec<String> = [
            "trace-cold",
            "trace-both",
            "trace-hot",
            "trace-gone",
            "trace-none",
        ]
        .iter()
        .map(|id| id.to_string())
        .collect();
        let traces = reader
            .get_traces("tenantid-1", "default", &ids)
            .await
            .expect("traces should fetch");

        for id in &ids {
            let one = reader
                .get_trace("tenantid-1", "default", id)
                .await
                .expect("trace should fetch")
                .map(|trace| trace.spans);
            assert_eq!(traces.get(id).cloned(), one, "{id}");
        }
        assert_eq!(traces.len(), 3);
    }

    #[tokio::test]
    async fn get_trace_bloom_negative_skips_the_pack_read() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let spans = vec![make_span("tenantid-1", "default", "trace-1", "span-a", 1)];
        compact_spans(&store, &spans).await;

        // Remove the pack: any read of it now fails, so a successful lookup
        // for an absent trace proves the bloom filter pruned the pack read.
        let manifest = read_manifest(&store, BASE_PATH, "tenantid-1", "default")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        let pack_path = manifest.segments[0]
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .expect("pack file should exist")
            .path
            .clone();
        store
            .delete(&Path::from(pack_path.as_str()))
            .await
            .expect("pack should delete");

        let db = TraceLakeDb::open_in_memory("/test-bloom-skip")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let absent = reader
            .get_trace("tenantid-1", "default", "trace-absent")
            .await
            .expect("bloom-negative lookup must not read the pack");
        assert_eq!(absent, None);

        // The compacted trace itself is now unreadable: its pack is gone, and
        // the bloom filter points at it.
        let present = reader.get_trace("tenantid-1", "default", "trace-1").await;
        assert!(present.is_err(), "bloom-positive lookup must read the pack");
    }

    #[tokio::test]
    async fn get_trace_reads_the_same_trace_across_multiple_segments() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let first = vec![make_span("tenantid-1", "default", "trace-1", "span-a", 1)];
        compact_spans(&store, &first).await;

        let second = vec![make_span("tenantid-1", "default", "trace-1", "span-b", 2)];
        compact_spans(&store, &second).await;

        let manifest = read_manifest(&store, BASE_PATH, "tenantid-1", "default")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        assert_eq!(manifest.segments.len(), 2);

        let db = TraceLakeDb::open_in_memory("/test-multi-segment")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let fetched = reader
            .get_trace("tenantid-1", "default", "trace-1")
            .await
            .expect("multi-segment trace should fetch")
            .expect("trace should exist");

        let mut expected = first;
        expected.extend(second);
        assert_eq!(fetched.spans, expected);
    }

    #[tokio::test]
    async fn get_trace_is_isolated_by_namespace() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let wanted = make_span("tenantid-1", "default", "trace-1", "span-a", 1);
        let other_namespace = make_span("tenantid-1", "other", "trace-1", "span-b", 2);
        compact_spans(&store, &[wanted.clone(), other_namespace]).await;

        let db = TraceLakeDb::open_in_memory("/test-namespace-isolation")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let fetched = reader
            .get_trace("tenantid-1", "default", "trace-1")
            .await
            .expect("namespaced trace should fetch")
            .expect("trace should exist");

        assert_eq!(fetched.spans, vec![wanted]);
    }

    #[tokio::test]
    async fn get_trace_rejects_invalid_lookup_arguments() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-invalid-args")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let error = reader
            .get_trace("", "default", "trace-1")
            .await
            .expect_err("empty tenant_id should fail");

        assert!(matches!(
            error,
            QueryError::Key(KeyError::EmptySegment { field: "tenant_id" })
        ));
    }

    #[tokio::test]
    #[ignore = "compacts 10K spans and times fetches; run in release for meaningful numbers"]
    async fn bench_trace_fetch_latency_hot_and_cold() {
        const TRACE_COUNT: usize = 100;
        const SPANS_PER_TRACE: usize = 100;
        const SPAN_COUNT: usize = TRACE_COUNT * SPANS_PER_TRACE;

        fn bench_span(trace_num: usize, span_num: usize) -> Span {
            let mut span = make_span(
                "tenantid-1",
                "default",
                &format!("trace-{trace_num:03}"),
                &format!("span-{span_num:03}"),
                0,
            );
            span.start_time = Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap()
                + chrono::Duration::nanoseconds((trace_num * 1_000 + span_num) as i64);
            span.input = Some(json!({
                "prompt": "The user asks the support agent to explain the refund policy "
                    .repeat(6)
            }));
            span.output = Some(json!({
                "text": "The agent explains that refunds post within five business days "
                    .repeat(6)
            }));
            span
        }

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        // Hot phase: all spans live in SlateDB, no segments exist yet (every
        // fetch reads a manifest that 404s, then scans the hot prefix).
        let spans: Vec<Span> = (0..TRACE_COUNT)
            .flat_map(|trace_num| {
                (0..SPANS_PER_TRACE).map(move |span_num| bench_span(trace_num, span_num))
            })
            .collect();

        let hot_db = TraceLakeDb::open_in_memory("/bench-hot")
            .await
            .expect("hot db should open");
        hot_db.put_spans(&spans).await.expect("spans should write");

        let hot_reader = TraceLakeReader::new(hot_db, Arc::clone(&store), BASE_PATH);
        let hot_started = std::time::Instant::now();
        for trace_num in 0..TRACE_COUNT {
            let fetched = hot_reader
                .get_trace("tenantid-1", "default", &format!("trace-{trace_num:03}"))
                .await
                .expect("hot trace should fetch")
                .expect("trace should exist");
            assert_eq!(fetched.spans.len(), SPANS_PER_TRACE);
        }
        let hot_elapsed = hot_started.elapsed();
        let hot_avg_us = hot_elapsed.as_micros() as f64 / TRACE_COUNT as f64;

        // Cold phase: compact a fresh copy, then read through a hot store that
        // no longer holds the spans (compacted SSTs dropped).
        compact_spans(&store, &spans).await;

        let cold_db = TraceLakeDb::open_in_memory("/bench-cold")
            .await
            .expect("cold db should open");
        let cold_reader = TraceLakeReader::new(cold_db, Arc::clone(&store), BASE_PATH);

        let cold_first_started = std::time::Instant::now();
        let first = cold_reader
            .get_trace("tenantid-1", "default", "trace-042")
            .await
            .expect("cold trace should fetch")
            .expect("trace should exist");
        let cold_first_elapsed = cold_first_started.elapsed();
        assert_eq!(first.spans.len(), SPANS_PER_TRACE);

        let cold_repeat_started = std::time::Instant::now();
        for trace_num in 0..TRACE_COUNT {
            let fetched = cold_reader
                .get_trace("tenantid-1", "default", &format!("trace-{trace_num:03}"))
                .await
                .expect("cold trace should fetch")
                .expect("trace should exist");
            assert_eq!(fetched.spans.len(), SPANS_PER_TRACE);
        }
        let cold_repeat_elapsed = cold_repeat_started.elapsed();
        let cold_repeat_avg_us = cold_repeat_elapsed.as_micros() as f64 / TRACE_COUNT as f64;

        // Bloom-negative probe: manifest GET + bloom GET, no pack read.
        let probe_started = std::time::Instant::now();
        for probe in 0..TRACE_COUNT {
            let absent = cold_reader
                .get_trace("tenantid-1", "default", &format!("absent-{probe:03}"))
                .await
                .expect("absent trace should not error");
            assert_eq!(absent, None);
        }
        let probe_elapsed = probe_started.elapsed();
        let probe_avg_us = probe_elapsed.as_micros() as f64 / TRACE_COUNT as f64;

        println!(
            "trace fetch bench: {TRACE_COUNT} traces x {SPANS_PER_TRACE} spans \
             (~{} B/span), in-memory object store, single thread",
            spans
                .iter()
                .map(|span| serde_json::to_vec(span).unwrap().len())
                .sum::<usize>()
                / SPAN_COUNT
        );
        println!(
            "hot={hot_avg_us:.0}us/trace (memtable scan) \
             cold_first={cold_first_elapsed:?} \
             cold_repeat={cold_repeat_avg_us:.0}us/trace (manifest+bloom+pack GET) \
             bloom_negative={probe_avg_us:.0}us/trace (no pack read)"
        );
    }
}

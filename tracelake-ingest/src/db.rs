use chrono::{DateTime, Utc};
use slatedb::bytes::Bytes;
use slatedb::config::{ScanOptions, WriteOptions};
use slatedb::db_cache::foyer::{FoyerCache, FoyerCacheOptions};
use slatedb::db_cache::{DbCache, SplitCache};
use slatedb::object_store::{ObjectStore, memory::InMemory};
use slatedb::{Db, DbIterator, DbReader, MergeOperator, MergeOperatorError, WriteBatch};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tracelake_core::trace_summary::SpanRow;
use tracelake_core::{
    KeyError, NamespaceStats, NamespaceStatsError, Record, Span, TableSchema, Tombstone,
    TombstoneKey, decode_key_namespace, decode_namespace_stats_key, decode_record_key,
    decode_span_key, decode_tombstone_key, encode_namespace_stats_key, encode_record_key,
    encode_record_tombstone_key, encode_span_storage_key, encode_trace_tombstone_key,
    namespace_prefix, namespace_stats_marker_key, namespace_stats_prefix, namespaced_key_prefixes,
    record_prefix, record_tombstone_prefix, span_root_prefix, tombstone_root_prefix, trace_prefix,
    trace_tombstone_prefix,
};

use std::sync::Arc;

use crate::hot_mirror::{
    HotMirror, HotNamespace, KeyedRaw, MirrorChange, PendingTrace, RawSpan, TraceOwner,
    decode_span, snapshot_from_scan, stored_span,
};
use crate::ingest::IngestError;
use crate::quarantine::{QUARANTINE_ROOT, QuarantinedEntry, quarantine_key, quarantined_entry};

/// What the segment store holds of one namespace's traces, as retention
/// needs it. `tracelake_compact::compacted_traces` builds it from the
/// manifest and the segments.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactedTraces {
    /// [`TraceLakeDb::compaction_epoch`] as it was before the manifest was
    /// read.
    pub epoch: u64,
    /// For every trace with a span in a segment, the latest start time over
    /// all its compacted span copies, in nanoseconds since the UNIX epoch.
    pub latest_start_ns: HashMap<String, i64>,
    /// Trace ids the manifest lists as deleted.
    pub deleted: HashSet<String>,
}

/// One hot record plus the table coordinates decoded from its key.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredRecord {
    /// Full storage key, used as the compaction watermark.
    pub key: String,
    pub tenant_id: String,
    pub namespace: String,
    pub table: String,
    pub record: Record,
}

/// Thin SlateDB wrapper for writing and reading hot trace spans.
/// Cloning shares the same underlying SlateDB handle.
enum HotHandle {
    Writer(Db),
    Reader(Box<DbReader>),
}

#[derive(Clone)]
pub struct TraceLakeDb {
    handle: Arc<HotHandle>,
    writes: Arc<AtomicU64>,
    /// Value of `writes` at the last hot span recount.
    recounted: Arc<AtomicU64>,
    /// Held for the length of a recount: two recounts working from the same
    /// snapshot would apply the same correction twice.
    recount_gate: Arc<tokio::sync::Mutex<()>>,
    /// Mirror of the hot spans and trace tombstones. Only a writer keeps it;
    /// a read-only handle scans SlateDB instead.
    hot: Arc<HotState>,
    /// Keys of unreadable entries a scan has already reported, so that a
    /// scan repeated for every query logs each of them once. It holds at
    /// most [`MAX_REPORTED_KEYS`] keys.
    reported: Arc<std::sync::Mutex<HashSet<Vec<u8>>>>,
}

/// A writer's hot mirror and the gate that orders writes against it.
struct HotState {
    /// Held from preparing a write that changes span or trace tombstone keys
    /// until the mirror shows it, so SlateDB and the mirror apply such writes
    /// in the same order. It is shared so that the task that finishes a
    /// write can hold it (see [`TraceLakeDb::write_mirrored`]).
    gate: Arc<tokio::sync::Mutex<()>>,
    mirror: std::sync::Mutex<HotMirror>,
    /// Whether the start-up load of the mirror has finished.
    loaded: tokio::sync::watch::Sender<LoadState>,
    /// Counts the writes by which compaction took keys out of the hot store
    /// because the segment store holds their content now. It changes under
    /// the hot gate, before the write. See [`TraceLakeDb::compaction_epoch`].
    compactions: AtomicU64,
}

/// Progress of the mirror's start-up load.
#[derive(Debug, Clone, PartialEq)]
enum LoadState {
    Loading,
    Ready,
    Failed(String),
}

/// Bytes a long scan of span keys reads ahead per fetch.
const BULK_READ_AHEAD_BYTES: usize = 4 * 1024 * 1024;

/// Block fetches a long scan of span keys keeps in flight.
const BULK_FETCH_TASKS: usize = 4;

/// The value [`TraceLakeDb::put_unreadable_span_for_test`] stores.
#[cfg(feature = "failpoints")]
pub const UNREADABLE_SPAN_FOR_TEST: &[u8] = b"not a span: written by put_unreadable_span_for_test";

/// How many unreadable entries a handle names in the log, one line each,
/// when its load moves them to quarantine and when its scans pass over
/// them. A store can hold many; [`TraceLakeDb::quarantined`] lists them all.
const MAX_REPORTED_KEYS: usize = 20;

/// How long a call that needs the hot mirror waits for the start-up load
/// before it fails with [`IngestError::Starting`]. Shorter than the server's
/// request timeout, so a client gets a clear "still loading" answer.
const HOT_LOAD_WAIT: Duration = Duration::from_secs(10);

impl HotState {
    fn new(state: LoadState) -> Self {
        Self {
            gate: Arc::new(tokio::sync::Mutex::new(())),
            mirror: std::sync::Mutex::new(HotMirror::default()),
            loaded: tokio::sync::watch::Sender::new(state),
            compactions: AtomicU64::new(0),
        }
    }

    /// The mirror, locked. Never held across an await.
    fn mirror(&self) -> MutexGuard<'_, HotMirror> {
        self.mirror.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A write prepared under the hot gate: the SlateDB batch, the same change
/// for the mirror, and what the caller returns.
struct MirroredWrite<T> {
    batch: WriteBatch,
    changes: Vec<MirrorChange>,
    result: T,
}

/// SlateDB block cache of a writer. Hot spans are read from the mirror, so
/// SlateDB serves only point reads, tombstone and statistics scans, and its
/// own compaction; its default of 512 MB filled up with blocks that were
/// read once.
const WRITER_BLOCK_CACHE_BYTES: u64 = 64 * 1024 * 1024;

/// SlateDB index and filter cache of a writer, down from a default of 128 MB.
const WRITER_META_CACHE_BYTES: u64 = 32 * 1024 * 1024;

/// The block and metadata cache a writer opens SlateDB with.
fn writer_cache() -> Arc<dyn DbCache> {
    let cache = |max_capacity| -> Option<Arc<dyn DbCache>> {
        Some(Arc::new(FoyerCache::new_with_opts(FoyerCacheOptions {
            max_capacity,
            ..FoyerCacheOptions::default()
        })))
    };
    Arc::new(
        SplitCache::new()
            .with_block_cache(cache(WRITER_BLOCK_CACHE_BYTES))
            .with_meta_cache(cache(WRITER_META_CACHE_BYTES)),
    )
}

/// Write options for a mirrored write: it returns once SlateDB has applied
/// the batch, and durability is awaited after the gate is released, so
/// concurrent writers still share one WAL flush.
fn applied_write_options() -> WriteOptions {
    WriteOptions {
        await_durable: false,
        ..WriteOptions::default()
    }
}

/// Waits until SlateDB reports the write with sequence number `seq` durable,
/// or fails if the store closes first.
async fn wait_durable(db: &Db, seq: u64) -> Result<(), IngestError> {
    let mut status = db.subscribe();
    loop {
        {
            let current = status.borrow_and_update();
            if current.durable_seq >= seq {
                return Ok(());
            }
            if let Some(reason) = current.close_reason {
                return Err(IngestError::NotDurable {
                    seq,
                    reason: format!("{reason:?}"),
                });
            }
        }
        if status.changed().await.is_err() {
            return Err(IngestError::NotDurable {
                seq,
                reason: "status channel closed".to_string(),
            });
        }
    }
}

/// `recounted` before the first recount. The write counter starts at zero
/// and only grows, so it never equals this.
const NEVER_RECOUNTED: u64 = u64::MAX;

/// Value stored under the namespace statistics marker key: the version of
/// the statistics. Version 2 added the hot span ceiling; a store marked with
/// an earlier version is recounted like one without statistics.
const STATS_MARKER_VALUE: &[u8] = b"2";

/// Folds namespace statistics operands into one stored value with
/// [`NamespaceStats::merge`]. Only statistics keys are written as merges.
struct NamespaceStatsMerge;

impl MergeOperator for NamespaceStatsMerge {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        value: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        let operand = decode_stats_or_unknown(&value);
        let merged = match existing_value {
            Some(existing) => decode_stats_or_unknown(&existing).merge(operand),
            None => operand,
        };
        merged
            .encode()
            .map(Bytes::from)
            .map_err(|error| merge_error(&error))
    }
}

/// Ceiling given to statistics that cannot be read: far above any real
/// count, so every reader scans the hot store, and small enough that adding
/// it up many times over cannot wrap around to zero.
const UNREADABLE_STATS_CEILING: i64 = 1 << 40;

/// Reads a stored statistics value. One that does not decode is reported and
/// read as "nothing known": no count, no write time, and a ceiling that
/// keeps searches scanning. A damaged value must cost speed, never answers,
/// and must not fail the merge, which would fail every read of the key. The
/// merge operator and the readers share this reading, so the correction a
/// recount computes lands on the value it saw.
fn decode_stats_or_unknown(bytes: &[u8]) -> NamespaceStats {
    NamespaceStats::decode(bytes).unwrap_or_else(|error| {
        eprintln!(
            "namespace statistics are unreadable, treating the hot store as unknown: {error}"
        );
        NamespaceStats {
            hot_spans: 0,
            last_write_ms: None,
            hot_span_ceiling: UNREADABLE_STATS_CEILING,
        }
    })
}

fn merge_error(error: &NamespaceStatsError) -> MergeOperatorError {
    MergeOperatorError::Callback {
        message: error.to_string(),
    }
}

impl TraceLakeDb {
    /// Opens a hot store on any SlateDB object store. The path names a
    /// directory inside that store. A store without complete namespace
    /// statistics, a new one or one written before they existed, has its
    /// span keys counted once before the handle is returned. The handle is
    /// otherwise returned as soon as SlateDB is open; every hot span and trace
    /// tombstone is then read into the in-memory hot mirror in the
    /// background. Until that is done, calls that need the mirror wait for
    /// it (see [`Self::hot_loaded`]). A span or tombstone the load cannot
    /// read does not fail it: the entry is moved to quarantine (see
    /// [`Self::quarantined`]) and the store serves everything else.
    pub async fn open(object_store: Arc<dyn ObjectStore>, path: &str) -> Result<Self, IngestError> {
        let db = Db::builder(path, object_store)
            .with_merge_operator(Arc::new(NamespaceStatsMerge))
            .with_db_cache(writer_cache())
            .build()
            .await?;

        let opened = Self {
            handle: Arc::new(HotHandle::Writer(db)),
            writes: Arc::new(AtomicU64::new(0)),
            recounted: Arc::new(AtomicU64::new(NEVER_RECOUNTED)),
            recount_gate: Arc::new(tokio::sync::Mutex::new(())),
            hot: Arc::new(HotState::new(LoadState::Loading)),
            reported: Arc::default(),
        };
        if !opened.namespace_stats_complete().await? {
            opened.recount_at_open().await?;
        }
        let loader = opened.clone();
        tokio::spawn(async move { loader.load_in_background().await });

        Ok(opened)
    }

    /// Opens a read-only hot store. A write returns [`IngestError::ReadOnly`].
    /// A read-only handle cannot move an entry it cannot read to quarantine;
    /// its scans pass over such an entry and report it on stderr.
    pub async fn open_read_only(
        object_store: Arc<dyn ObjectStore>,
        path: &str,
    ) -> Result<Self, IngestError> {
        let reader = DbReader::builder(path, object_store)
            .with_merge_operator(Arc::new(NamespaceStatsMerge))
            .build()
            .await?;

        Ok(Self {
            handle: Arc::new(HotHandle::Reader(Box::new(reader))),
            writes: Arc::new(AtomicU64::new(0)),
            recounted: Arc::new(AtomicU64::new(NEVER_RECOUNTED)),
            recount_gate: Arc::new(tokio::sync::Mutex::new(())),
            hot: Arc::new(HotState::new(LoadState::Ready)),
            reported: Arc::default(),
        })
    }

    /// Loads the mirror and marks it loaded, or failed with the reason.
    async fn load_in_background(&self) {
        let state = match self.load_mirror().await {
            Ok(()) => LoadState::Ready,
            Err(error) => {
                eprintln!("hot store failed to load: {error}");
                LoadState::Failed(error.to_string())
            }
        };
        self.hot.loaded.send_replace(state);
    }

    /// Counts the span keys of a store whose statistics are not complete, a
    /// new store or one written before they existed, by scanning them, and
    /// corrects the statistics. Runs in [`Self::open`] before any write can.
    async fn recount_at_open(&self) -> Result<(), IngestError> {
        let HotHandle::Writer(db) = &*self.handle else {
            return Err(IngestError::ReadOnly);
        };
        let counted =
            count_span_keys(self.scan_prefix_bulk(span_root_prefix().to_vec()).await?).await?;
        let written = self
            .write_corrections(db, &counted, WriteBatch::new())
            .await?;
        if let Some((seq, true)) = written {
            wait_durable(db, seq).await?;
        }
        Ok(())
    }

    /// Waits until the start-up load of the hot mirror has finished, without
    /// a bound. A read-only handle has no mirror and is always loaded.
    pub async fn hot_loaded(&self) -> Result<(), IngestError> {
        let mut loaded = self.hot.loaded.subscribe();
        let state = loaded
            .wait_for(|state| *state != LoadState::Loading)
            .await
            .map_err(|_| IngestError::LoadFailed("the loader stopped".to_string()))?;
        match &*state {
            LoadState::Failed(reason) => Err(IngestError::LoadFailed(reason.clone())),
            _ => Ok(()),
        }
    }

    /// Whether the hot mirror has finished loading.
    pub fn hot_ready(&self) -> bool {
        *self.hot.loaded.borrow() == LoadState::Ready
    }

    /// Why the start-up load of the hot mirror failed, if it did: SlateDB
    /// could not be read, or the entries the load could not read could not
    /// be moved to quarantine. Writes and hot reads fail until the store is
    /// opened again.
    pub fn hot_load_failure(&self) -> Option<String> {
        match &*self.hot.loaded.borrow() {
            LoadState::Failed(reason) => Some(reason.clone()),
            _ => None,
        }
    }

    /// Waits for the hot mirror for at most [`HOT_LOAD_WAIT`].
    async fn wait_ready(&self) -> Result<(), IngestError> {
        tokio::time::timeout(HOT_LOAD_WAIT, self.hot_loaded())
            .await
            .unwrap_or(Err(IngestError::Starting))
    }

    /// Every (tenant, namespace) with a hot span or hot trace tombstone,
    /// sorted. A read-only handle lists the namespaces of the hot store.
    pub async fn hot_namespaces(&self) -> Result<Vec<(String, String)>, IngestError> {
        if self.is_read_only() {
            return Ok(self.list_namespaces(None).await?.into_iter().collect());
        }
        self.wait_ready().await?;
        Ok(self.hot.mirror().namespace_names())
    }

    /// Fills the hot mirror from one scan of the span and tombstone keys,
    /// holding the hot gate. Each span is decoded once to build its search
    /// row, on blocking threads in parallel. Entries that cannot be read are
    /// moved to quarantine before the gate is released, so no write ever
    /// runs against a key space that holds one.
    async fn load_mirror(&self) -> Result<(), IngestError> {
        let HotHandle::Writer(db) = &*self.handle else {
            return Err(IngestError::ReadOnly);
        };
        let _gate = self.hot.gate.lock().await;
        let started = Instant::now();
        let spans = self.scan_raw(span_root_prefix().to_vec()).await?;
        let (tombstones, unreadable_tombstones) = self
            .scan_tombstone_entries(tombstone_root_prefix().to_vec())
            .await?;
        let scanned = started.elapsed();
        let loaded = tokio::task::spawn_blocking(move || loaded_changes(&spans, tombstones))
            .await
            .map_err(|error| IngestError::LoadFailed(error.to_string()))??;
        let built = started.elapsed();
        let span_count = loaded.spans;
        let mut unreadable = loaded.unreadable;
        unreadable.extend(unreadable_tombstones);
        self.hot.mirror().apply(loaded.changes);
        if !unreadable.is_empty() {
            self.quarantine(db, &unreadable).await?;
        }
        eprintln!(
            "hot mirror loaded: {span_count} spans; SlateDB scan {:.1} s, search rows {:.1} s, total {:.1} s",
            scanned.as_secs_f64(),
            (built - scanned).as_secs_f64(),
            started.elapsed().as_secs_f64()
        );
        let quarantined = self.count_quarantined().await?;
        if quarantined > 0 {
            eprintln!(
                "hot store: unreadable entries kept in quarantine under the key prefix {}, not served: {quarantined}",
                String::from_utf8_lossy(QUARANTINE_ROOT)
            );
        }
        Ok(())
    }

    /// Moves entries the load could not read out of the span and tombstone
    /// key spaces, each to its [`quarantine_key`] with its value unchanged,
    /// and corrects the namespace statistics to the spans that were read,
    /// all in one batch. A crash therefore leaves either every entry where
    /// it was, for the next load to move, or every entry in quarantine with
    /// exact counts; no entry is ever in both places or in neither. The
    /// caller holds the hot gate and has put the readable spans into the
    /// mirror, which is what the counts are taken from.
    async fn quarantine(&self, db: &Db, unreadable: &[Unreadable]) -> Result<(), IngestError> {
        let moved_at_ms = Utc::now().timestamp_millis();
        let mut batch = WriteBatch::new();
        for entry in unreadable {
            batch.put(quarantine_key(moved_at_ms, &entry.key), &entry.value);
            batch.delete(&entry.key);
        }
        let counted = self.hot.mirror().span_counts();
        if let Some((seq, _)) = self.write_corrections(db, &counted, batch).await? {
            wait_durable(db, seq).await?;
        }
        for entry in unreadable.iter().take(MAX_REPORTED_KEYS) {
            eprintln!(
                "hot store: moved unreadable entry {} to quarantine: {}",
                String::from_utf8_lossy(&entry.key),
                entry.reason
            );
        }
        eprintln!(
            "hot store: unreadable entries moved to quarantine: {}",
            unreadable.len()
        );
        Ok(())
    }

    /// Every entry in quarantine, in the order they were moved there and,
    /// within one load, in key order. The start-up load of a writer moves an
    /// entry there when it cannot read it: a span value that does not
    /// decode, is stored under another span's key or has no search row, or
    /// a key under the span or tombstone root that is no such key. Nothing
    /// reads quarantined entries back; they are kept so that an operator can
    /// inspect and recover them.
    pub async fn quarantined(&self) -> Result<Vec<QuarantinedEntry>, IngestError> {
        let mut iter = self.scan_prefix(QUARANTINE_ROOT.to_vec()).await?;
        let mut entries = Vec::new();

        while let Some(kv) = iter.next().await? {
            entries.push(quarantined_entry(&kv.key, &kv.value));
        }

        Ok(entries)
    }

    /// Number of entries in quarantine, without keeping their values.
    async fn count_quarantined(&self) -> Result<usize, IngestError> {
        let mut iter = self.scan_prefix(QUARANTINE_ROOT.to_vec()).await?;
        let mut count = 0;

        while iter.next().await?.is_some() {
            count += 1;
        }

        Ok(count)
    }

    /// Says on stderr that a scan is passing over an entry it cannot read,
    /// once per key and handle. A read-only handle cannot move such an entry
    /// away, and a writer meets one only in a scan that runs before its load
    /// has moved it.
    fn report_unreadable(&self, key: &[u8], reason: &str) {
        let mut reported = self.reported.lock().unwrap_or_else(PoisonError::into_inner);
        if reported.len() < MAX_REPORTED_KEYS && reported.insert(key.to_vec()) {
            eprintln!(
                "hot store: passing over unreadable entry {}: {reason}",
                String::from_utf8_lossy(key)
            );
        }
    }

    /// Opens a TraceLake database backed by SlateDB's in-memory object store.
    pub async fn open_in_memory(path: &str) -> Result<Self, IngestError> {
        Self::open(Arc::new(InMemory::new()), path).await
    }

    /// Whether this process opened the hot store for reads only.
    pub fn is_read_only(&self) -> bool {
        matches!(&*self.handle, HotHandle::Reader(_))
    }

    /// Returns once SlateDB has closed this writer because another process
    /// opened the same hot store as a writer. SlateDB allows one writer: it
    /// fences the older one, whose writes fail from then on. A fenced writer
    /// learns of it at its next write or when SlateDB next reads its own
    /// manifest, so this can return some time after the other process
    /// started. It never returns for a read-only handle, or for a writer
    /// that is closed for another reason.
    pub async fn fenced(&self) {
        let HotHandle::Writer(db) = &*self.handle else {
            return std::future::pending().await;
        };
        let mut status = db.subscribe();
        loop {
            let close_reason = status.borrow_and_update().close_reason;
            match close_reason {
                Some(slatedb::CloseReason::Fenced) => return,
                Some(_) => return std::future::pending().await,
                None => {}
            }
            if status.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }

    /// Closes the store: a writer flushes what it holds, and SlateDB's
    /// background work stops. Dropping a handle does neither, so a process
    /// that opens a store and goes on running (a tool, a test) closes it
    /// before another process opens the same store as a writer.
    pub async fn close(&self) -> Result<(), IngestError> {
        match &*self.handle {
            HotHandle::Writer(db) => db.close().await?,
            HotHandle::Reader(reader) => reader.close().await?,
        }
        Ok(())
    }

    /// Stores, under a valid span key of the given trace, a value that does
    /// not decode as a span, the way damage would leave one: a plain SlateDB
    /// write that neither the hot mirror nor the statistics of this handle
    /// know of. It first waits for this handle's own start-up load, so that
    /// the entry is found by the load of the next writer to open the store
    /// and not by this one. Returns once the write is durable. For the chaos
    /// tests only.
    #[cfg(feature = "failpoints")]
    pub async fn put_unreadable_span_for_test(
        &self,
        tenant_id: &str,
        namespace: &str,
        trace_id: &str,
        span_id: &str,
    ) -> Result<(), IngestError> {
        let HotHandle::Writer(db) = &*self.handle else {
            return Err(IngestError::ReadOnly);
        };
        let key = tracelake_core::encode_span_key(tenant_id, namespace, trace_id, 0, span_id)?;
        self.hot_loaded().await?;
        db.put(key, UNREADABLE_SPAN_FOR_TEST).await?;
        Ok(())
    }

    /// Flushes the writer's memtable and WAL. Read-only handles reject it.
    pub async fn flush(&self) -> Result<(), IngestError> {
        match &*self.handle {
            HotHandle::Writer(db) => {
                db.flush().await?;
                Ok(())
            }
            HotHandle::Reader(_) => Err(IngestError::ReadOnly),
        }
    }

    async fn get_key(&self, key: Vec<u8>) -> Result<Option<Vec<u8>>, IngestError> {
        let value = match &*self.handle {
            HotHandle::Writer(db) => db.get(key).await?,
            HotHandle::Reader(reader) => reader.get(key).await?,
        };
        Ok(value.map(|bytes| bytes.to_vec()))
    }

    async fn scan_prefix(&self, prefix: Vec<u8>) -> Result<DbIterator, IngestError> {
        Ok(match &*self.handle {
            HotHandle::Writer(db) => db.scan_prefix(prefix).await?,
            HotHandle::Reader(reader) => reader.scan_prefix(prefix).await?,
        })
    }

    async fn write_batch(&self, batch: WriteBatch) -> Result<(), IngestError> {
        match &*self.handle {
            HotHandle::Writer(db) => {
                db.write(batch).await?;
                self.record_write();
                Ok(())
            }
            HotHandle::Reader(_) => Err(IngestError::ReadOnly),
        }
    }

    /// Prepares a write under the hot gate, applies it to SlateDB and then
    /// to the mirror, and returns once SlateDB reports it durable. A reader
    /// that runs after this returns finds the change in the mirror.
    ///
    /// The caller can go away at any await: the server drops a request when
    /// its client disconnects. SlateDB applies a batch it has accepted
    /// whether or not anyone still waits for the answer, so the change to
    /// the mirror must not depend on the caller either, or the mirror would
    /// differ from the store until the next start. Once a write is prepared,
    /// the rest of the gate section therefore runs in a task of its own,
    /// which this call only waits for.
    async fn write_mirrored<T: Send + 'static>(
        &self,
        prepare: impl FnOnce(&HotMirror) -> Result<MirroredWrite<T>, IngestError>,
    ) -> Result<T, IngestError> {
        let HotHandle::Writer(db) = &*self.handle else {
            return Err(IngestError::ReadOnly);
        };
        self.wait_ready().await?;
        let gate = Arc::clone(&self.hot.gate).lock_owned().await;
        let write = prepare(&self.hot.mirror())?;
        if write.batch.is_empty() {
            return Ok(write.result);
        }
        let applied = tokio::spawn(self.clone().apply_mirrored(write, gate));
        let (result, seq) = applied
            .await
            .map_err(|error| IngestError::WriteAborted(error.to_string()))??;
        wait_durable(db, seq).await?;
        Ok(result)
    }

    /// The gate section of a mirrored write after its preparation: the
    /// batch goes to SlateDB, then the change goes to the mirror, then the
    /// gate is released. Returns what the write prepared as its result, and
    /// the sequence number SlateDB gave the batch.
    async fn apply_mirrored<T>(
        self,
        write: MirroredWrite<T>,
        gate: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<(T, u64), IngestError> {
        let _gate = gate;
        let HotHandle::Writer(db) = &*self.handle else {
            return Err(IngestError::ReadOnly);
        };
        let handle = db
            .write_with_options(write.batch, &applied_write_options())
            .await?;
        self.hot.mirror().apply(write.changes);
        // After the mirror: a reader that sees the new version also sees
        // the change.
        self.record_write();
        Ok((write.result, handle.seqnum()))
    }

    /// Monotonic counter of writes to this hot store. Readers use it to know
    /// when a cached hot-text index is stale.
    pub fn write_version(&self) -> u64 {
        self.writes.load(Ordering::Acquire)
    }

    fn record_write(&self) {
        self.writes.fetch_add(1, Ordering::Release);
    }

    /// Writes one span under its canonical TraceLake storage key.
    pub async fn put_span(&self, span: &Span) -> Result<(), IngestError> {
        self.put_spans(std::slice::from_ref(span)).await
    }

    /// Writes multiple spans in one SlateDB batch, together with one
    /// statistics operand per namespace: the distinct span keys of the batch
    /// and the time of the write. A key that was already hot is counted again
    /// until the next [`Self::recount_hot_spans`].
    pub async fn put_spans(&self, spans: &[Span]) -> Result<(), IngestError> {
        self.put_spans_counted(spans, false).await
    }

    /// Writes spans as [`Self::put_spans`] does, except that a span whose key
    /// is already hot replaces that copy without being counted again, so the
    /// namespace's hot span count stays exact. The check runs under the hot
    /// gate: two writes of the same new key count it once.
    pub async fn put_spans_replacing(&self, spans: &[Span]) -> Result<(), IngestError> {
        self.put_spans_counted(spans, true).await
    }

    async fn put_spans_counted(
        &self,
        spans: &[Span],
        skip_hot_keys: bool,
    ) -> Result<(), IngestError> {
        let mut batch = WriteBatch::new();
        let mut changes = Vec::with_capacity(spans.len());
        let mut keys = Vec::with_capacity(spans.len());

        for span in spans {
            let key = encode_span_storage_key(span)?;
            let value = serde_json::to_vec(span)?;
            batch.put(&key, &value);
            keys.push(key.clone());
            changes.push(MirrorChange::PutSpan {
                key,
                owner: TraceOwner::of(span),
                raw: RawSpan::from(value),
                row: Arc::new(SpanRow::from_span(span, true)?),
            });
        }

        self.write_mirrored(|mirror| {
            let hot = skip_hot_keys.then_some(mirror);
            for ((tenant_id, namespace), hot_spans) in new_keys_per_namespace(spans, &keys, hot) {
                merge_stats(
                    &mut batch,
                    tenant_id,
                    namespace,
                    spans_written_now(hot_spans),
                )?;
            }
            Ok(MirroredWrite {
                batch,
                changes,
                result: (),
            })
        })
        .await
    }

    /// Reads all spans for one trace from the hot SlateDB store in key order.
    pub async fn get_trace_spans(
        &self,
        tenant_id: &str,
        namespace: &str,
        trace_id: &str,
    ) -> Result<Vec<Span>, IngestError> {
        let prefix = trace_prefix(tenant_id, namespace, trace_id)?;
        if self.is_read_only() {
            return Self::scan_spans(self, prefix).await;
        }
        self.wait_ready().await?;
        let owner = trace_owner(tenant_id, namespace, trace_id);
        let spans = self.hot.mirror().trace_spans(&owner);
        decode_all(spans)
    }

    /// Deletes every hot span of one trace and writes a tombstone that masks
    /// copies already published in segments. Returns the hot span count.
    pub async fn delete_trace(
        &self,
        tenant_id: &str,
        namespace: &str,
        trace_id: &str,
    ) -> Result<usize, IngestError> {
        trace_prefix(tenant_id, namespace, trace_id)?;
        let tombstone_key = encode_trace_tombstone_key(tenant_id, namespace, trace_id)?;
        let owner = trace_owner(tenant_id, namespace, trace_id);

        self.write_mirrored(|mirror| {
            let mut write = MirroredWrite {
                batch: WriteBatch::new(),
                changes: Vec::new(),
                result: 0,
            };
            for (key, _) in mirror.trace_spans(&owner) {
                write.batch.delete(&key);
                write.changes.push(MirrorChange::DeleteSpan {
                    key,
                    owner: owner.clone(),
                });
                write.result += 1;
            }
            add_trace_tombstone(&mut write, tombstone_key, owner);
            let removed = i64::try_from(write.result).unwrap_or(i64::MAX);
            merge_stats(
                &mut write.batch,
                tenant_id,
                namespace,
                spans_removed_now(removed),
            )?;
            Ok(write)
        })
        .await
    }

    /// Deletes one hot record and writes a tombstone. Returns whether a hot
    /// copy existed; the tombstone is written either way so a compacted copy
    /// is masked too.
    pub async fn delete_record(
        &self,
        tenant_id: &str,
        namespace: &str,
        schema: &TableSchema,
        record_id: &str,
    ) -> Result<bool, IngestError> {
        let key = encode_record_key(tenant_id, namespace, &schema.table, record_id)?;
        let existed = self.get_key(key.clone()).await?.is_some();

        let mut batch = WriteBatch::new();
        batch.delete(key);
        batch.put(
            encode_record_tombstone_key(tenant_id, namespace, &schema.table, record_id)?,
            deleted_at_bytes(),
        );
        merge_stats(&mut batch, tenant_id, namespace, spans_removed_now(0))?;
        self.write_batch(batch).await?;

        Ok(existed)
    }

    /// Tombstones for one namespace, with their storage keys.
    pub async fn scan_trace_tombstones(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<Vec<(Vec<u8>, Tombstone)>, IngestError> {
        self.scan_tombstones(trace_tombstone_prefix(tenant_id, namespace)?)
            .await
    }

    /// Tombstones for one table, with their storage keys.
    pub async fn scan_record_tombstones(
        &self,
        tenant_id: &str,
        namespace: &str,
        table: &str,
    ) -> Result<Vec<(Vec<u8>, Tombstone)>, IngestError> {
        self.scan_tombstones(record_tombstone_prefix(tenant_id, namespace, table)?)
            .await
    }

    /// Every tombstone in the hot store, with its storage key.
    pub async fn scan_all_tombstones(&self) -> Result<Vec<(Vec<u8>, Tombstone)>, IngestError> {
        self.scan_tombstones(tombstone_root_prefix().to_vec()).await
    }

    /// The tombstones under a prefix. A key that is no tombstone key is
    /// passed over and reported; the start-up load of a writer moves it to
    /// quarantine.
    async fn scan_tombstones(
        &self,
        prefix: Vec<u8>,
    ) -> Result<Vec<(Vec<u8>, Tombstone)>, IngestError> {
        let (tombstones, unreadable) = self.scan_tombstone_entries(prefix).await?;
        for entry in &unreadable {
            self.report_unreadable(&entry.key, &entry.reason);
        }
        Ok(tombstones)
    }

    /// The tombstones under a prefix, and apart from them the entries whose
    /// key is no tombstone key. A tombstone's value is read leniently (see
    /// [`read_deleted_at`]), so only a key can make one unreadable.
    async fn scan_tombstone_entries(
        &self,
        prefix: Vec<u8>,
    ) -> Result<(Vec<(Vec<u8>, Tombstone)>, Vec<Unreadable>), IngestError> {
        let mut iter = self.scan_prefix(prefix).await?;
        let mut tombstones = Vec::new();
        let mut unreadable = Vec::new();

        while let Some(kv) = iter.next().await? {
            let id = match decode_tombstone_key(&kv.key) {
                Ok(TombstoneKey::Trace { trace_id, .. }) => trace_id,
                Ok(TombstoneKey::Record { record_id, .. }) => record_id,
                Err(error) => {
                    unreadable.push(Unreadable {
                        key: kv.key.to_vec(),
                        value: kv.value.to_vec(),
                        reason: format!("the key is not a tombstone key: {error}"),
                    });
                    continue;
                }
            };
            tombstones.push((
                kv.key.to_vec(),
                Tombstone {
                    id,
                    deleted_at_ns: read_deleted_at(&kv.value),
                },
            ));
        }

        Ok((tombstones, unreadable))
    }

    /// A number that changes whenever compaction takes keys out of the hot
    /// store because the segment store holds their content now: spans
    /// published in a segment, tombstones moved into a manifest. Someone who
    /// reads this number, then the segment store, and later finds the number
    /// unchanged while holding the hot gate has seen every span and
    /// tombstone at least once, in the segments or in the hot store.
    /// [`Self::delete_traces_before`] relies on it.
    pub fn compaction_epoch(&self) -> u64 {
        self.hot.compactions.load(Ordering::Acquire)
    }

    /// Deletes every trace of a namespace whose latest span starts before
    /// `cutoff`, looking at its hot spans and at the compacted copies that
    /// `compacted` describes together. For each such trace the hot spans are
    /// removed and a tombstone is written, which masks the compacted copies
    /// in every read until compaction has rewritten their segments; that is
    /// what [`Self::delete_trace`] does for one trace. A trace that already
    /// has a tombstone, hot or in the manifest, is left alone and not
    /// counted. Returns the number of traces deleted.
    ///
    /// Everything goes into one batch: after a crash either every expired
    /// trace is deleted or none is. The batch holds one tombstone per expired
    /// trace (about 100 bytes each) and one delete per hot span of those
    /// traces.
    ///
    /// `compacted` must still be true when the batch is written. If
    /// compaction has moved hot spans into a segment since it was read, a
    /// trace can look expired only because its newest span is no longer hot
    /// and not yet in `compacted`. The call then deletes nothing and returns
    /// [`IngestError::SegmentsChanged`]; read the segments again and retry.
    pub async fn delete_traces_before(
        &self,
        tenant_id: &str,
        namespace: &str,
        cutoff: DateTime<Utc>,
        compacted: &CompactedTraces,
    ) -> Result<usize, IngestError> {
        namespace_prefix(tenant_id, namespace)?;
        let cutoff_ns = cutoff
            .timestamp_nanos_opt()
            .ok_or(KeyError::TimestampOutOfRange)?;
        self.write_mirrored(|mirror| {
            // Under the hot gate: no compaction delete can run between this
            // check and the write.
            if self.compaction_epoch() != compacted.epoch {
                return Err(IngestError::SegmentsChanged);
            }
            let expired = traces_latest_before(
                mirror.namespace_spans(tenant_id, namespace),
                &compacted.latest_start_ns,
                cutoff_ns,
            )?;
            let mut write = MirroredWrite {
                batch: WriteBatch::new(),
                changes: Vec::new(),
                result: 0,
            };
            let mut removed = 0i64;
            for (trace_id, keys) in expired {
                let owner = trace_owner(tenant_id, namespace, &trace_id);
                if compacted.deleted.contains(&trace_id) || mirror.has_tombstone(&owner) {
                    continue;
                }
                for key in keys {
                    write.batch.delete(&key);
                    write.changes.push(MirrorChange::DeleteSpan {
                        key,
                        owner: owner.clone(),
                    });
                    removed += 1;
                }
                let tombstone_key = encode_trace_tombstone_key(tenant_id, namespace, &trace_id)?;
                add_trace_tombstone(&mut write, tombstone_key, owner);
                write.result += 1;
            }

            if write.result > 0 {
                let change = spans_removed_now(removed);
                merge_stats(&mut write.batch, tenant_id, namespace, change)?;
            }
            Ok(write)
        })
        .await
    }

    /// Deletes keys after their contents are published in a segment, without
    /// checking their values: record compaction uses it for records, and both
    /// compactors for tombstones. Span compaction uses
    /// [`Self::delete_compacted_spans`], which keeps a span re-sent meanwhile.
    /// Span keys leave their namespace's hot span count in the same batch;
    /// the write time is untouched because moving data is not a write to the
    /// namespace. Span and trace tombstone keys leave the hot mirror too.
    pub async fn delete_keys(&self, keys: &[Vec<u8>]) -> Result<(), IngestError> {
        if keys.is_empty() {
            return Ok(());
        }

        let mut batch = WriteBatch::new();
        let mut changes = Vec::new();
        let mut removed: BTreeMap<(String, String), i64> = BTreeMap::new();
        for key in keys {
            if key.starts_with(span_root_prefix()) {
                let owner = decode_key_namespace(key)?;
                *removed
                    .entry((owner.tenant_id, owner.namespace))
                    .or_default() += 1;
            }
            if let Some(change) = deleted_key_change(key)? {
                changes.push(change);
            }
            batch.delete(key.clone());
        }

        merge_moved_stats(&mut batch, removed)?;
        self.write_mirrored(|_| {
            self.hot.compactions.fetch_add(1, Ordering::Release);
            Ok(MirroredWrite {
                batch,
                changes,
                result: (),
            })
        })
        .await
    }

    /// Deletes the hot copies of spans that compaction has published in a
    /// segment. A key is deleted only while it still holds exactly the span
    /// given: a span sent again with other content since then stays hot for
    /// the next compaction, and one that is already gone is skipped. Like
    /// [`Self::delete_keys`], it lowers the hot span count and leaves the
    /// write time alone. Returns the number of keys deleted.
    pub async fn delete_compacted_spans<'a>(
        &self,
        spans: impl IntoIterator<Item = &'a Span>,
    ) -> Result<usize, IngestError> {
        let keyed = spans
            .into_iter()
            .map(|span| Ok((encode_span_storage_key(span)?, span)))
            .collect::<Result<Vec<_>, KeyError>>()?;

        self.write_mirrored(|mirror| {
            let mut batch = WriteBatch::new();
            let mut changes = Vec::new();
            let mut removed: BTreeMap<(String, String), i64> = BTreeMap::new();
            for (key, span) in keyed {
                let owner = TraceOwner::of(span);
                let unchanged = mirror
                    .span(&owner, &key)
                    .is_some_and(|hot| decode_span(hot).is_ok_and(|hot| hot == *span));
                if !unchanged {
                    continue;
                }
                *removed
                    .entry((span.tenant_id.clone(), span.namespace.clone()))
                    .or_default() += 1;
                batch.delete(&key);
                changes.push(MirrorChange::DeleteSpan { key, owner });
            }
            merge_moved_stats(&mut batch, removed)?;
            self.hot.compactions.fetch_add(1, Ordering::Release);
            let result = changes.len();
            Ok(MirroredWrite {
                batch,
                changes,
                result,
            })
        })
        .await
    }

    /// Deletes the hot copies of records that compaction has published in a
    /// segment. A key is deleted only while it still holds exactly the record
    /// given: a record written again since then stays hot for the next
    /// compaction, and one that is already gone is skipped. The hot write gate
    /// is held across the check and the delete so a concurrent record write
    /// cannot slip between them. Returns the number of keys deleted.
    pub async fn delete_compacted_records(
        &self,
        records: &[(Vec<u8>, Record)],
    ) -> Result<usize, IngestError> {
        if records.is_empty() {
            return Ok(0);
        }
        let HotHandle::Writer(db) = &*self.handle else {
            return Err(IngestError::ReadOnly);
        };
        self.wait_ready().await?;
        let gate = Arc::clone(&self.hot.gate).lock_owned().await;
        let mut batch = WriteBatch::new();
        let mut deleted = 0usize;
        for (key, record) in records {
            let Some(bytes) = db.get(key.clone()).await? else {
                continue;
            };
            let unchanged =
                serde_json::from_slice::<Record>(&bytes).is_ok_and(|current| current == *record);
            if !unchanged {
                continue;
            }
            batch.delete(key);
            deleted += 1;
        }
        if deleted == 0 {
            drop(gate);
            return Ok(0);
        }
        self.hot.compactions.fetch_add(1, Ordering::Release);
        let handle = db
            .write_with_options(batch, &applied_write_options())
            .await?;
        self.record_write();
        drop(gate);
        wait_durable(db, handle.seqnum()).await?;
        Ok(deleted)
    }

    /// Reads every hot span of one (tenant, namespace) in key order. A
    /// writer reads its hot mirror; a read-only handle scans SlateDB.
    pub async fn get_namespace_spans(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<Vec<Span>, IngestError> {
        let prefix = namespace_prefix(tenant_id, namespace)?;
        if self.is_read_only() {
            return Self::scan_spans(self, prefix).await;
        }
        self.wait_ready().await?;
        let spans = self.hot.mirror().namespace_spans(tenant_id, namespace);
        decode_all(spans)
    }

    /// The hot spans and hot trace tombstones of one namespace, with a
    /// version that changes whenever either changes. A writer answers from
    /// its hot mirror without touching SlateDB, sharing every trace that did
    /// not change since the last call. A read-only handle has no mirror: it
    /// scans SlateDB on every call and gives each result a new version.
    pub async fn hot_namespace(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<Arc<HotNamespace>, IngestError> {
        namespace_prefix(tenant_id, namespace)?;
        if !self.is_read_only() {
            self.wait_ready().await?;
            return Ok(self.hot.mirror().snapshot(tenant_id, namespace));
        }
        Ok(Arc::new(
            self.scan_hot_namespace(tenant_id, namespace).await?,
        ))
    }

    /// Reads one namespace's hot spans and trace tombstones straight from
    /// SlateDB, bypassing the mirror, with a new version. As slow as a scan
    /// of the namespace's keys; [`Self::hot_namespace`] uses it on a
    /// read-only handle, and tests use it to check the mirror. A span that
    /// cannot be read is passed over and reported.
    pub async fn scan_hot_namespace(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<HotNamespace, IngestError> {
        let prefix = namespace_prefix(tenant_id, namespace)?;
        let spans = self.scan_raw(prefix).await?;
        let tombstones = self.scan_trace_tombstones(tenant_id, namespace).await?;
        let (snapshot, unreadable) = snapshot_from_scan(
            spans,
            tombstones
                .into_iter()
                .map(|(_, tombstone)| tombstone)
                .collect(),
        );
        for (key, reason) in &unreadable {
            self.report_unreadable(key, reason);
        }
        Ok(snapshot)
    }

    /// Scans every span in the hot store in key order: tenant, namespace,
    /// trace_id, then start time, then span_id.
    pub async fn scan_all_spans(&self) -> Result<Vec<Span>, IngestError> {
        Ok(self
            .scan_all_spans_with_keys()
            .await?
            .into_iter()
            .map(|(_, span)| span)
            .collect())
    }

    /// Every hot span with its storage key, in key order. A writer reads its
    /// hot mirror; a read-only handle scans SlateDB, passing over and
    /// reporting a span it cannot read.
    pub async fn scan_all_spans_with_keys(&self) -> Result<Vec<(String, Span)>, IngestError> {
        if !self.is_read_only() {
            self.wait_ready().await?;
            let spans = self.hot.mirror().all_spans();
            return spans
                .into_iter()
                .map(|(key, raw)| {
                    let key = String::from_utf8(key).map_err(|_| KeyError::InvalidUtf8)?;
                    Ok((key, decode_span(&raw)?))
                })
                .collect();
        }

        let mut spans = Vec::new();
        for (key, raw) in self.scan_raw(span_root_prefix().to_vec()).await? {
            match stored_span(&key, &raw, false) {
                Ok((span, _)) => {
                    let key = String::from_utf8(key).map_err(|_| KeyError::InvalidUtf8)?;
                    spans.push((key, span));
                }
                Err(reason) => self.report_unreadable(&key, &reason),
            }
        }
        Ok(spans)
    }

    /// Hot traces for one compaction pass, read from the mirror and still
    /// encoded, so a pass decodes one segment at a time: whole traces,
    /// namespace by namespace in (tenant, namespace) order and trace by trace
    /// in trace id order, until the next trace would pass `max_spans`; the
    /// first trace is always taken, so a pass makes progress. Traces for
    /// which `skip(tenant, namespace, trace_id)` is true are passed over and
    /// do not count. Spans of one trace come in key order. Only a writer
    /// compacts, so a read-only handle returns [`IngestError::ReadOnly`].
    pub async fn hot_traces_for_compaction(
        &self,
        max_spans: usize,
        skip: impl Fn(&str, &str, &str) -> bool,
    ) -> Result<Vec<PendingTrace>, IngestError> {
        if self.is_read_only() {
            return Err(IngestError::ReadOnly);
        }
        self.wait_ready().await?;
        Ok(self.hot.mirror().take_traces(max_spans, skip))
    }

    /// An iterator for a long scan of span keys: larger reads and several
    /// block fetches in flight. With SlateDB's default of one block per
    /// fetch, the start-up load of 90,000 hot spans spent 40 s of 43 s in
    /// the scan (debug build); with these options 1.8 to 2.4 s.
    async fn scan_prefix_bulk(&self, prefix: Vec<u8>) -> Result<DbIterator, IngestError> {
        let options = ScanOptions {
            read_ahead_bytes: BULK_READ_AHEAD_BYTES,
            max_fetch_tasks: BULK_FETCH_TASKS,
            ..ScanOptions::default()
        };
        Ok(match &*self.handle {
            HotHandle::Writer(db) => db.scan_prefix_with_options(prefix, &options).await?,
            HotHandle::Reader(reader) => reader.scan_prefix_with_options(prefix, &options).await?,
        })
    }

    /// Scans the stored spans under a key prefix with their storage keys,
    /// without decoding them. Values are copied out of SlateDB's blocks.
    async fn scan_raw(&self, prefix: Vec<u8>) -> Result<Vec<KeyedRaw>, IngestError> {
        let mut iter = self.scan_prefix_bulk(prefix).await?;
        let mut spans = Vec::new();

        while let Some(kv) = iter.next().await? {
            spans.push((kv.key.to_vec(), RawSpan::from(kv.value.as_ref())));
        }

        Ok(spans)
    }

    /// Lists every (tenant, namespace) that has a span, record, or tombstone
    /// key in the hot store, limited to one tenant when given. Reads one key
    /// per namespace and seeks past the rest, so span values are not parsed.
    /// A key that names no namespace is passed over.
    pub async fn list_namespaces(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<BTreeSet<(String, String)>, IngestError> {
        let mut namespaces = BTreeSet::new();

        for prefix in namespaced_key_prefixes(tenant_id)? {
            let mut iter = self.scan_prefix(prefix).await?;
            while let Some(kv) = iter.next().await? {
                let Ok(owner) = decode_key_namespace(&kv.key) else {
                    continue;
                };
                namespaces.insert((owner.tenant_id, owner.namespace));
                iter.seek(owner.next_namespace_key).await?;
            }
        }

        Ok(namespaces)
    }

    /// Write statistics of every namespace that has them, limited to one
    /// tenant when given. Reads one small key per namespace.
    pub async fn namespace_stats(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<BTreeMap<(String, String), NamespaceStats>, IngestError> {
        let iter = self.scan_prefix(namespace_stats_prefix(tenant_id)?).await?;
        read_namespace_stats(iter).await
    }

    /// Whether the statistics cover every namespace of the hot store. True
    /// once a writer has opened the store with [`Self::open`]; false for a
    /// store that only older versions have written, where a namespace can
    /// hold keys without statistics.
    pub async fn namespace_stats_complete(&self) -> Result<bool, IngestError> {
        let marker = self.get_key(namespace_stats_marker_key().to_vec()).await?;
        Ok(marker.as_deref() == Some(STATS_MARKER_VALUE))
    }

    /// Whether the hot store can hold a span of this namespace. `false` only
    /// when the statistics are complete and the namespace's hot span ceiling
    /// is zero, which proves it holds none; a reader can then skip scanning
    /// the namespace's span keys. Statistics that cannot be read prove
    /// nothing, so the answer is `true`. Two point reads, no scan.
    pub async fn may_hold_hot_spans(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<bool, IngestError> {
        if !self.namespace_stats_complete().await? {
            return Ok(true);
        }

        let key = encode_namespace_stats_key(tenant_id, namespace)?;
        match self.get_key(key).await? {
            Some(bytes) => Ok(decode_stats_or_unknown(&bytes).hot_span_ceiling != 0),
            None => Ok(false),
        }
    }

    /// Counts one namespace's hot spans by scanning them. Exact, and as
    /// slow as the namespace is large; meant for stores without statistics.
    /// A span that cannot be read is not counted, as it is not served.
    pub async fn count_namespace_spans(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<u64, IngestError> {
        let mut iter = self
            .scan_prefix_bulk(namespace_prefix(tenant_id, namespace)?)
            .await?;
        let mut count = 0;

        while let Some(kv) = iter.next().await? {
            match stored_span(&kv.key, &kv.value, false) {
                Ok(_) => count += 1,
                Err(reason) => self.report_unreadable(&kv.key, &reason),
            }
        }

        Ok(count)
    }

    /// Recounts the hot span keys of every namespace and corrects the
    /// statistics to match, then marks them complete. The count comes from
    /// the hot mirror and the statistics from a snapshot, both read while no
    /// span key can change, and the difference is written as an operand, so
    /// writes that land meanwhile are kept. Recounts run one at a time, and
    /// one does nothing when no write went through this handle since the
    /// last.
    pub async fn recount_hot_spans(&self) -> Result<(), IngestError> {
        if self.is_read_only() {
            return Err(IngestError::ReadOnly);
        }
        self.wait_ready().await?;
        self.recount_loaded().await
    }

    /// [`Self::recount_hot_spans`] on a loaded mirror.
    async fn recount_loaded(&self) -> Result<(), IngestError> {
        let HotHandle::Writer(db) = &*self.handle else {
            return Err(IngestError::ReadOnly);
        };
        let _gate = self.recount_gate.lock().await;
        let version = self.write_version();
        if self.recounted.load(Ordering::Acquire) == version {
            return Ok(());
        }

        let written = {
            // Span keys change only under the hot gate, so while it is held
            // the mirror's counts and the statistics describe the same
            // moment. Counting the mirror replaces a scan of every span key,
            // which after a compaction steps over every deleted copy.
            let _hot = self.hot.gate.lock().await;
            let counted = self.hot.mirror().span_counts();
            self.write_corrections(db, &counted, WriteBatch::new())
                .await?
        };
        // A correction must survive a crash as the deletes it follows do, or
        // a restart would show the stale count until the next recount. A
        // batch that only marks a new store has nothing to lose.
        if let Some((seq, true)) = written {
            wait_durable(db, seq).await?;
        }
        self.recounted.store(version, Ordering::Release);

        Ok(())
    }

    /// Corrects the statistics to `counted`, the exact hot span keys per
    /// namespace at this moment: the caller holds the hot gate, or no write
    /// can run yet. The corrections are added to `batch`, which may hold
    /// the key changes that make `counted` true, so that both are written
    /// together. Returns the write's sequence number and whether it
    /// corrected a count, or nothing when there was nothing to write.
    async fn write_corrections(
        &self,
        db: &Db,
        counted: &BTreeMap<(String, String), i64>,
        mut batch: WriteBatch,
    ) -> Result<Option<(u64, bool)>, IngestError> {
        let snapshot = db.snapshot().await?;
        let recorded =
            read_namespace_stats(snapshot.scan_prefix(namespace_stats_prefix(None)?).await?)
                .await?;
        let marker = snapshot.get(namespace_stats_marker_key()).await?;
        let complete = marker.as_deref() == Some(STATS_MARKER_VALUE);
        // Before the first recount a namespace may hold only records or
        // tombstones and have no statistics; give it an entry so it is listed.
        let unrecorded = if complete {
            BTreeSet::new()
        } else {
            self.list_namespaces(None).await?
        };

        let corrections = stats_corrections(counted, &recorded, &unrecorded);
        add_corrections(&mut batch, &corrections, complete)?;
        if batch.is_empty() {
            return Ok(None);
        }
        let handle = db
            .write_with_options(batch, &applied_write_options())
            .await?;
        Ok(Some((handle.seqnum(), !corrections.is_empty())))
    }

    /// Validates each record against `schema` and writes them in one batch.
    pub async fn put_records(
        &self,
        tenant_id: &str,
        namespace: &str,
        schema: &TableSchema,
        records: &[Record],
    ) -> Result<(), IngestError> {
        if records.is_empty() {
            return Ok(());
        }
        let mut batch = WriteBatch::new();

        for record in records {
            schema.validate(record)?;

            let record_id = schema.record_id(record)?;
            let key = encode_record_key(tenant_id, namespace, &schema.table, &record_id)?;
            batch.put(key, serde_json::to_vec(record)?);
        }

        merge_stats(&mut batch, tenant_id, namespace, spans_removed_now(0))?;
        self.write_mirrored(|_| {
            Ok(MirroredWrite {
                batch,
                changes: Vec::new(),
                result: (),
            })
        })
        .await
    }

    /// Reads one record by primary key.
    pub async fn get_record(
        &self,
        tenant_id: &str,
        namespace: &str,
        schema: &TableSchema,
        record_id: &str,
    ) -> Result<Option<Record>, IngestError> {
        let key = encode_record_key(tenant_id, namespace, &schema.table, record_id)?;

        match self.get_key(key).await? {
            Some(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Reads every record of one table in key order.
    pub async fn get_table_records(
        &self,
        tenant_id: &str,
        namespace: &str,
        table: &str,
    ) -> Result<Vec<Record>, IngestError> {
        let prefix = record_prefix(tenant_id, namespace, table)?;
        let mut iter = self.scan_prefix(prefix).await?;
        let mut records = Vec::new();

        while let Some(kv) = iter.next().await? {
            records.push(serde_json::from_slice(&kv.value)?);
        }

        Ok(records)
    }

    /// Reads every record in the hot store with the tenant, namespace, and
    /// table it was written under.
    pub async fn scan_all_records(&self) -> Result<Vec<StoredRecord>, IngestError> {
        let mut iter = self
            .scan_prefix(tracelake_core::record_root_prefix().to_vec())
            .await?;
        let mut records = Vec::new();

        while let Some(kv) = iter.next().await? {
            let key = decode_record_key(&kv.key)?;
            records.push(StoredRecord {
                key: String::from_utf8(kv.key.to_vec()).map_err(|_| KeyError::InvalidUtf8)?,
                tenant_id: key.tenant_id,
                namespace: key.namespace,
                table: key.table,
                record: serde_json::from_slice(&kv.value)?,
            });
        }

        Ok(records)
    }

    /// Scans one key prefix and deserializes every value into a span. A
    /// span that cannot be read is passed over and reported.
    async fn scan_spans(db: &TraceLakeDb, prefix: Vec<u8>) -> Result<Vec<Span>, IngestError> {
        let mut iter = db.scan_prefix_bulk(prefix).await?;

        let mut spans = Vec::new();

        while let Some(kv) = iter.next().await? {
            match stored_span(&kv.key, &kv.value, false) {
                Ok((span, _)) => spans.push(span),
                Err(reason) => db.report_unreadable(&kv.key, &reason),
            }
        }

        Ok(spans)
    }
}

/// A stored entry that cannot be read, and why.
struct Unreadable {
    key: Vec<u8>,
    value: Vec<u8>,
    reason: String,
}

/// What the start-up scan found.
struct Loaded {
    /// The mirror changes that load the readable spans and the trace
    /// tombstones.
    changes: Vec<MirrorChange>,
    /// Number of readable spans.
    spans: usize,
    /// The spans that cannot be read, in key order.
    unreadable: Vec<Unreadable>,
}

/// The mirror changes that load stored spans and trace tombstones, and the
/// spans that cannot be read. Span rows are built on one thread per core.
fn loaded_changes(
    spans: &[KeyedRaw],
    tombstones: Vec<(Vec<u8>, Tombstone)>,
) -> Result<Loaded, IngestError> {
    let threads = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
    let chunk = spans.len().div_ceil(threads).max(1);
    let parts: Vec<Result<LoadedSpans, IngestError>> = std::thread::scope(|scope| {
        let workers: Vec<_> = spans
            .chunks(chunk)
            .map(|part| scope.spawn(move || loaded_span_changes(part)))
            .collect();
        workers
            .into_iter()
            .map(|worker| {
                worker
                    .join()
                    .map_err(|_| IngestError::LoadFailed("a loader thread panicked".to_string()))
            })
            .collect()
    });

    let mut changes = Vec::with_capacity(spans.len() + tombstones.len());
    let mut unreadable = Vec::new();
    for part in parts {
        let (part_changes, part_unreadable) = part?;
        changes.extend(part_changes);
        unreadable.extend(part_unreadable);
    }
    let spans = changes.len();
    for (key, tombstone) in tombstones {
        if let TombstoneKey::Trace {
            tenant_id,
            namespace,
            trace_id,
        } = decode_tombstone_key(&key)?
        {
            changes.push(MirrorChange::PutTombstone {
                owner: trace_owner(&tenant_id, &namespace, &trace_id),
                deleted_at_ns: tombstone.deleted_at_ns,
            });
        }
    }
    Ok(Loaded {
        changes,
        spans,
        unreadable,
    })
}

/// The mirror changes that load some stored spans, and the spans among them
/// that cannot be read.
type LoadedSpans = (Vec<MirrorChange>, Vec<Unreadable>);

/// The mirror changes that load some stored spans, with their rows. A span
/// that cannot be read (see [`stored_span`]) is set apart.
fn loaded_span_changes(spans: &[KeyedRaw]) -> LoadedSpans {
    let mut changes = Vec::with_capacity(spans.len());
    let mut unreadable = Vec::new();
    for (key, raw) in spans {
        match stored_span(key, raw, true) {
            Ok((span, row)) => changes.push(MirrorChange::PutSpan {
                key: key.clone(),
                owner: TraceOwner::of(&span),
                raw: Arc::clone(raw),
                row: Arc::new(row),
            }),
            Err(reason) => unreadable.push(Unreadable {
                key: key.clone(),
                value: raw.to_vec(),
                reason,
            }),
        }
    }
    (changes, unreadable)
}

/// Spans out of the mirror, cloned so the caller owns them.
fn decode_all(spans: Vec<KeyedRaw>) -> Result<Vec<Span>, IngestError> {
    spans.iter().map(|(_, raw)| decode_span(raw)).collect()
}

fn trace_owner(tenant_id: &str, namespace: &str, trace_id: &str) -> TraceOwner {
    TraceOwner {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        trace_id: trace_id.to_string(),
    }
}

/// Adds a trace tombstone written now to a prepared write.
fn add_trace_tombstone(write: &mut MirroredWrite<usize>, key: Vec<u8>, owner: TraceOwner) {
    let deleted_at_ns = deleted_at_now_ns();
    write.batch.put(key, deleted_at_ns.to_le_bytes());
    write.changes.push(MirrorChange::PutTombstone {
        owner,
        deleted_at_ns,
    });
}

/// The mirror change for deleting one key: a span or a trace tombstone.
/// Other keys are not mirrored.
fn deleted_key_change(key: &[u8]) -> Result<Option<MirrorChange>, IngestError> {
    if key.starts_with(span_root_prefix()) {
        let span_key = decode_span_key(key)?;
        return Ok(Some(MirrorChange::DeleteSpan {
            key: key.to_vec(),
            owner: trace_owner(&span_key.tenant_id, &span_key.namespace, &span_key.trace_id),
        }));
    }
    if key.starts_with(tombstone_root_prefix())
        && let TombstoneKey::Trace {
            tenant_id,
            namespace,
            trace_id,
        } = decode_tombstone_key(key)?
    {
        return Ok(Some(MirrorChange::DeleteTombstone {
            owner: trace_owner(&tenant_id, &namespace, &trace_id),
        }));
    }
    Ok(None)
}

/// Adds the statistics operands for span keys that moved out of the hot
/// store: the count drops, the write time stays.
fn merge_moved_stats(
    batch: &mut WriteBatch,
    removed: BTreeMap<(String, String), i64>,
) -> Result<(), IngestError> {
    for ((tenant_id, namespace), hot_spans) in removed {
        let moved = NamespaceStats {
            hot_spans: -hot_spans,
            last_write_ms: None,
            hot_span_ceiling: 0,
        };
        merge_stats(batch, &tenant_id, &namespace, moved)?;
    }
    Ok(())
}

/// A trace id with the storage keys of its hot spans.
type TraceKeys = (String, Vec<Vec<u8>>);

/// Every trace of a namespace whose latest span starts before `cutoff_ns`,
/// with the storage keys of its hot spans (none for a trace that is only in
/// segments). `spans` are the namespace's hot spans and `compacted` gives
/// the latest start of each trace's compacted copies; a trace's latest span
/// is the later of the two, so one late span, hot or compacted, keeps the
/// whole trace. Hot start times come from the storage keys, so no span is
/// decoded.
fn traces_latest_before(
    spans: Vec<KeyedRaw>,
    compacted: &HashMap<String, i64>,
    cutoff_ns: i64,
) -> Result<Vec<TraceKeys>, IngestError> {
    let mut by_trace: HashMap<String, TracePending> = HashMap::new();
    for (key, _) in spans {
        let span_key = decode_span_key(&key)?;
        let entry = by_trace.entry(span_key.trace_id).or_default();
        if entry
            .latest
            .is_none_or(|latest| span_key.start_time_ns > latest)
        {
            entry.latest = Some(span_key.start_time_ns);
        }
        entry.keys.push(key);
    }
    for (trace_id, start_ns) in compacted {
        let entry = by_trace.entry(trace_id.clone()).or_default();
        if entry.latest.is_none_or(|latest| *start_ns > latest) {
            entry.latest = Some(*start_ns);
        }
    }
    Ok(by_trace
        .into_iter()
        .filter(|(_, pending)| pending.latest.is_some_and(|latest| latest < cutoff_ns))
        .map(|(trace_id, pending)| (trace_id, pending.keys))
        .collect())
}

#[derive(Default)]
struct TracePending {
    latest: Option<i64>,
    keys: Vec<Vec<u8>>,
}

/// Adds one statistics operand for a namespace to a batch, so the statistics
/// change atomically with the keys they describe.
fn merge_stats(
    batch: &mut WriteBatch,
    tenant_id: &str,
    namespace: &str,
    change: NamespaceStats,
) -> Result<(), IngestError> {
    batch.merge(
        encode_namespace_stats_key(tenant_id, namespace)?,
        change.encode()?,
    );
    Ok(())
}

/// The distinct span keys a batch adds per (tenant, namespace); `keys[i]`
/// is the key of `spans[i]`. With `hot`, a key already in the mirror is not
/// new. Every namespace of the batch is listed, with 0 when it adds no key,
/// so its write time still moves.
fn new_keys_per_namespace<'a>(
    spans: &'a [Span],
    keys: &[Vec<u8>],
    hot: Option<&HotMirror>,
) -> BTreeMap<(&'a str, &'a str), i64> {
    let mut seen = HashSet::with_capacity(keys.len());
    let mut added: BTreeMap<(&str, &str), i64> = BTreeMap::new();
    for (span, key) in spans.iter().zip(keys) {
        let count = added
            .entry((span.tenant_id.as_str(), span.namespace.as_str()))
            .or_default();
        let already_hot =
            hot.is_some_and(|mirror| mirror.span(&TraceOwner::of(span), key).is_some());
        if seen.insert(key.as_slice()) && !already_hot {
            *count += 1;
        }
    }
    added
}

/// Statistics operand of a write accepted now that wrote `hot_spans` span
/// keys. The ceiling rises with the count.
fn spans_written_now(hot_spans: i64) -> NamespaceStats {
    NamespaceStats {
        hot_spans,
        last_write_ms: Some(Utc::now().timestamp_millis()),
        hot_span_ceiling: hot_spans,
    }
}

/// Statistics operand of a write accepted now that removed `hot_spans` span
/// keys, or wrote none. The ceiling stays: a delete racing another delete of
/// the same key may count it twice, and the ceiling must never fall below
/// the true count.
fn spans_removed_now(hot_spans: i64) -> NamespaceStats {
    NamespaceStats {
        hot_spans: -hot_spans,
        last_write_ms: Some(Utc::now().timestamp_millis()),
        hot_span_ceiling: 0,
    }
}

/// Counts span keys per (tenant, namespace) without reading their values.
async fn count_span_keys(
    mut iter: DbIterator,
) -> Result<BTreeMap<(String, String), i64>, IngestError> {
    let mut counts = BTreeMap::new();

    while let Some(kv) = iter.next().await? {
        // A key that names no namespace belongs to no count. The load that
        // follows moves it to quarantine, and corrects the counts for span
        // keys counted here whose values it cannot read.
        let Ok(owner) = decode_key_namespace(&kv.key) else {
            continue;
        };
        *counts
            .entry((owner.tenant_id, owner.namespace))
            .or_default() += 1;
    }

    Ok(counts)
}

/// Adds to a batch the statistics corrections and, on a store whose
/// statistics were not complete, the key that marks them complete.
fn add_corrections(
    batch: &mut WriteBatch,
    corrections: &[((String, String), NamespaceStats)],
    complete: bool,
) -> Result<(), IngestError> {
    for ((tenant_id, namespace), correction) in corrections {
        merge_stats(batch, tenant_id, namespace, *correction)?;
    }
    if !complete {
        batch.put(namespace_stats_marker_key(), STATS_MARKER_VALUE);
    }
    Ok(())
}

/// Decodes every statistics key and value an iterator yields. A value that
/// cannot be read is read as "nothing known" (see
/// [`decode_stats_or_unknown`]).
async fn read_namespace_stats(
    mut iter: DbIterator,
) -> Result<BTreeMap<(String, String), NamespaceStats>, IngestError> {
    let mut stats = BTreeMap::new();

    while let Some(kv) = iter.next().await? {
        // A key under the statistics prefix that names no namespace says
        // nothing about any namespace. It is passed over, so that it cannot
        // fail the namespace listing or a recount.
        let Ok(name) = decode_namespace_stats_key(&kv.key) else {
            continue;
        };
        stats.insert(name, decode_stats_or_unknown(&kv.value));
    }

    Ok(stats)
}

/// The operands that move each recorded hot span count and ceiling to the
/// counted number. A namespace without statistics gets an operand even when
/// its count is zero, so that it has an entry.
fn stats_corrections(
    counted: &BTreeMap<(String, String), i64>,
    recorded: &BTreeMap<(String, String), NamespaceStats>,
    unrecorded: &BTreeSet<(String, String)>,
) -> Vec<((String, String), NamespaceStats)> {
    let names: BTreeSet<&(String, String)> = counted
        .keys()
        .chain(recorded.keys())
        .chain(unrecorded)
        .collect();

    let mut corrections = Vec::new();
    for name in names {
        let exact = counted.get(name).copied().unwrap_or(0);
        let known = recorded.get(name).copied().unwrap_or_default();
        let correction = NamespaceStats {
            hot_spans: exact.wrapping_sub(known.hot_spans),
            last_write_ms: None,
            hot_span_ceiling: exact.wrapping_sub(known.hot_span_ceiling),
        };
        if correction != NamespaceStats::default() || !recorded.contains_key(name) {
            corrections.push((name.clone(), correction));
        }
    }

    corrections
}

fn deleted_at_bytes() -> Vec<u8> {
    deleted_at_now_ns().to_le_bytes().to_vec()
}

/// Deletion time of a tombstone written now, in nanoseconds at millisecond
/// precision.
fn deleted_at_now_ns() -> i64 {
    Utc::now().timestamp_millis() * 1_000_000
}

fn read_deleted_at(value: &[u8]) -> i64 {
    value
        .get(..8)
        .and_then(|bytes| bytes.try_into().ok())
        .map(i64::from_le_bytes)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use std::time::Instant;
    use tracelake_core::{KeyError, Span, SpanStatus, SpanType, TokenUsage};

    fn get_example_span() -> Span {
        Span {
            tenant_id: "tenantid-1".to_string(),
            namespace: "default".to_string(),
            trace_id: "trace-1".to_string(),
            span_id: "span-1".to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: "gpt-4o".to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 0).unwrap(),
            end_time: Some(Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 1).unwrap()),
            status: SpanStatus::Ok,
            attributes: serde_json::Value::Null,
            input: Some(json!({ "prompt": "hello" })),
            output: Some(json!({ "text": "world" })),
            tokens: Some(TokenUsage {
                prompt: 10,
                completion: 20,
                total: 30,
            }),
            cost_usd: Some(0.001),
            model: Some("gpt-4o".to_string()),
            provider: Some("openai".to_string()),
            error: None,
            tags: Vec::new(),
            scores: Vec::new(),
        }
    }

    /// A namespace's hot data without versions, for comparing a mirror
    /// snapshot with a SlateDB scan.
    type HotContent = (Vec<(String, Vec<Span>)>, Vec<Tombstone>);

    fn hot_content(hot: &HotNamespace) -> HotContent {
        let traces = hot
            .traces
            .iter()
            .map(|trace| (trace.trace_id.clone(), trace.spans().expect("spans decode")))
            .collect();
        (traces, hot.tombstones.clone())
    }

    async fn assert_mirror_matches_scan(db: &TraceLakeDb, namespace: &str) {
        let mirrored = db
            .hot_namespace("tenantid-1", namespace)
            .await
            .expect("mirror should read");
        let scanned = db
            .scan_hot_namespace("tenantid-1", namespace)
            .await
            .expect("scan should read");
        assert_eq!(hot_content(&mirrored), hot_content(&scanned));
        let listed = db
            .get_namespace_spans("tenantid-1", namespace)
            .await
            .expect("spans should read");
        let scanned_spans =
            TraceLakeDb::scan_spans(db, namespace_prefix("tenantid-1", namespace).unwrap())
                .await
                .expect("scan should read");
        assert_eq!(listed, scanned_spans, "same spans in key order");
    }

    /// What retention is told about the segments of a namespace that has
    /// none, read now.
    fn nothing_compacted(db: &TraceLakeDb) -> CompactedTraces {
        CompactedTraces {
            epoch: db.compaction_epoch(),
            ..CompactedTraces::default()
        }
    }

    fn span_at(trace_id: &str, span_id: &str, second: u32) -> Span {
        let mut span = get_example_span();
        span.trace_id = trace_id.to_string();
        span.span_id = span_id.to_string();
        span.start_time = Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, second).unwrap();
        span
    }

    #[tokio::test]
    async fn the_mirror_matches_a_scan_after_every_kind_of_write() {
        let db = TraceLakeDb::open_in_memory("/test-mirror-writes")
            .await
            .expect("db should open");
        let old = span_at("trace-old", "a", 1);
        let kept = span_at("trace-kept", "a", 50);
        let mut changed = span_at("trace-kept", "b", 51);
        db.put_spans(&[old.clone(), kept.clone(), changed.clone()])
            .await
            .expect("spans should write");
        assert_mirror_matches_scan(&db, "default").await;

        changed.output = Some(json!({ "text": "sent again" }));
        db.put_span(&changed).await.expect("span should rewrite");
        assert_mirror_matches_scan(&db, "default").await;

        let cutoff = Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 10).unwrap();
        let expired = db
            .delete_traces_before("tenantid-1", "default", cutoff, &nothing_compacted(&db))
            .await
            .expect("retention should run");
        assert_eq!(expired, 1);
        assert_mirror_matches_scan(&db, "default").await;

        db.put_span(&span_at("trace-gone", "a", 55))
            .await
            .expect("span should write");
        let deleted = db
            .delete_trace("tenantid-1", "default", "trace-gone")
            .await
            .expect("trace should delete");
        assert_eq!(deleted, 1);
        assert_mirror_matches_scan(&db, "default").await;

        // A compaction deletes a span it published but keeps the one whose
        // hot value changed after it was read.
        let mut stale = changed.clone();
        stale.output = Some(json!({ "text": "what compaction saw" }));
        let removed = db
            .delete_compacted_spans([&kept, &stale])
            .await
            .expect("compacted spans should delete");
        assert_eq!(removed, 1);
        assert_mirror_matches_scan(&db, "default").await;
        let left = db
            .get_trace_spans("tenantid-1", "default", "trace-kept")
            .await
            .expect("trace should read");
        assert_eq!(left, vec![changed.clone()]);

        let tombstone_keys: Vec<Vec<u8>> = db
            .scan_trace_tombstones("tenantid-1", "default")
            .await
            .expect("tombstones should read")
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        assert_eq!(tombstone_keys.len(), 2);
        let mut keys = tombstone_keys;
        keys.push(encode_span_storage_key(&changed).unwrap());
        db.delete_keys(&keys).await.expect("keys should delete");
        assert_mirror_matches_scan(&db, "default").await;
        let empty = db
            .hot_namespace("tenantid-1", "default")
            .await
            .expect("mirror should read");
        assert!(empty.is_empty());
        assert_eq!(empty.version, 0);
    }

    #[tokio::test]
    async fn hot_namespace_versions_change_with_every_change() {
        let db = TraceLakeDb::open_in_memory("/test-mirror-versions")
            .await
            .expect("db should open");
        let first = span_at("trace-1", "a", 1);
        db.put_span(&first).await.expect("span should write");
        let before = db.hot_namespace("tenantid-1", "default").await.unwrap();
        let again = db.hot_namespace("tenantid-1", "default").await.unwrap();
        assert!(Arc::ptr_eq(&before, &again), "unchanged data is shared");

        db.put_span(&span_at("trace-2", "a", 2)).await.unwrap();
        let after = db.hot_namespace("tenantid-1", "default").await.unwrap();
        assert!(after.version > before.version);
        let unchanged = after.trace("trace-1").expect("trace-1 is hot");
        assert!(Arc::ptr_eq(unchanged, &before.traces[0]));

        // Another namespace's write leaves this one's version alone.
        let mut elsewhere = span_at("trace-3", "a", 3);
        elsewhere.namespace = "other".to_string();
        db.put_span(&elsewhere).await.unwrap();
        let still = db.hot_namespace("tenantid-1", "default").await.unwrap();
        assert_eq!(still.version, after.version);
    }

    #[tokio::test]
    async fn a_reopened_store_rebuilds_the_mirror() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        writer
            .put_spans(&[span_at("trace-1", "a", 1), span_at("trace-2", "a", 2)])
            .await
            .expect("spans should write");
        writer
            .delete_trace("tenantid-1", "default", "trace-2")
            .await
            .expect("trace should delete");
        let before = hot_content(&writer.hot_namespace("tenantid-1", "default").await.unwrap());
        writer.flush().await.expect("writer should flush");
        if let HotHandle::Writer(db) = &*writer.handle {
            db.close().await.expect("writer should close");
        }
        drop(writer);

        let reopened = TraceLakeDb::open(store, "hot")
            .await
            .expect("writer should reopen");
        let after = reopened
            .hot_namespace("tenantid-1", "default")
            .await
            .unwrap();
        assert_eq!(hot_content(&after), before);
        assert_eq!(after.traces.len(), 1);
        assert_eq!(after.tombstones.len(), 1);
        assert_mirror_matches_scan(&reopened, "default").await;
    }

    #[tokio::test]
    async fn a_writer_learns_that_another_process_opened_its_store_as_a_writer() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let first = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        first
            .put_span(&get_example_span())
            .await
            .expect("span should write");
        let not_yet = tokio::time::timeout(Duration::from_millis(100), first.fenced()).await;
        assert!(not_yet.is_err(), "a single writer is not fenced");

        // A second writer on the same store, as a second server would be.
        let second = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("second writer should open");
        let learned = tokio::spawn({
            let first = first.clone();
            async move { first.fenced().await }
        });
        // The first learns of it at its next write at the latest. That
        // write fails or not, depending on how far the second has come.
        let mut again = get_example_span();
        again.span_id = "span-2".to_string();
        let _ = first.put_span(&again).await;
        tokio::time::timeout(Duration::from_secs(30), learned)
            .await
            .expect("the first writer should learn that it was fenced")
            .expect("task");

        let second_fenced = tokio::time::timeout(Duration::from_millis(100), second.fenced());
        assert!(
            second_fenced.await.is_err(),
            "the newer writer is not fenced"
        );
        let reader = TraceLakeDb::open_read_only(Arc::clone(&store), "hot")
            .await
            .expect("reader should open");
        let reader_fenced = tokio::time::timeout(Duration::from_millis(100), reader.fenced());
        assert!(reader_fenced.await.is_err(), "a reader is never fenced");
    }

    /// Opens the store as SlateDB alone, the way damage reaches it: past the
    /// hot mirror and the statistics.
    async fn raw_store(store: &Arc<dyn ObjectStore>) -> Db {
        Db::builder("hot", Arc::clone(store))
            .with_merge_operator(Arc::new(NamespaceStatsMerge))
            .build()
            .await
            .expect("raw store should open")
    }

    /// The span keys SlateDB holds, in key order.
    async fn stored_span_keys(db: &TraceLakeDb) -> Vec<Vec<u8>> {
        let spans = db.scan_raw(span_root_prefix().to_vec()).await;
        let spans = spans.expect("span keys should scan");
        spans.into_iter().map(|(key, _)| key).collect()
    }

    /// Key and value of every quarantined entry, sorted.
    async fn quarantined_pairs(db: &TraceLakeDb) -> Vec<(Vec<u8>, Vec<u8>)> {
        let entries = db.quarantined().await.expect("quarantine should read");
        let mut pairs: Vec<_> = entries
            .into_iter()
            .map(|entry| (entry.key, entry.value))
            .collect();
        pairs.sort();
        pairs
    }

    /// One entry of every kind the load cannot read, as (key, value): a
    /// value that is no JSON under the key of `overwritten`, half a span
    /// under a key nobody counted, another span's bytes, a span whose end
    /// time has no nanosecond value, two keys under the span root that are
    /// no span keys, and a key under the tombstone root that is no
    /// tombstone key.
    fn damage(overwritten: &Span, other: &Span) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut far = span_at("trace-2", "far", 5);
        far.end_time = Some(DateTime::<Utc>::MAX_UTC);
        let other_bytes = serde_json::to_vec(other).expect("span should serialize");
        let half = other_bytes[..other_bytes.len() / 2].to_vec();
        let uncounted = tracelake_core::encode_span_key("tenantid-1", "default", "trace-3", 7, "a");
        let misplaced = encode_span_storage_key(&span_at("trace-2", "misplaced", 4));
        vec![
            (
                encode_span_storage_key(overwritten).expect("key should encode"),
                b"\xff\x00 not a span".to_vec(),
            ),
            (uncounted.expect("key should encode"), half),
            (misplaced.expect("key should encode"), other_bytes),
            (
                encode_span_storage_key(&far).expect("key should encode"),
                serde_json::to_vec(&far).expect("span should serialize"),
            ),
            (b"v1/t/tenantid-1/ns/default/odd".to_vec(), b"x".to_vec()),
            (b"v1/t/\xff\xfe".to_vec(), Vec::new()),
            (
                b"v1/d/t/tenantid-1/ns/default/tr/a/b".to_vec(),
                7i64.to_le_bytes().to_vec(),
            ),
        ]
    }

    #[tokio::test]
    async fn a_load_moves_unreadable_entries_to_quarantine_and_serves_the_rest() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        let kept = span_at("trace-1", "a", 1);
        let overwritten = span_at("trace-1", "b", 2);
        let whole = span_at("trace-2", "a", 3);
        let mut elsewhere = span_at("trace-1", "a", 1);
        elsewhere.namespace = "other".to_string();
        writer
            .put_spans(&[
                kept.clone(),
                overwritten.clone(),
                whole.clone(),
                elsewhere.clone(),
            ])
            .await
            .expect("spans should write");
        writer.close().await.expect("writer should close");

        let damage = damage(&overwritten, &whole);
        let raw = raw_store(&store).await;
        for (key, value) in &damage {
            raw.put(key, value).await.expect("damage should write");
        }
        raw.close().await.expect("raw store should close");

        let db = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("db should open");
        db.hot_loaded()
            .await
            .expect("unreadable entries do not fail the load");
        assert!(db.hot_ready());
        assert_eq!(db.hot_load_failure(), None);

        // Every readable span is served, from the mirror and from a scan.
        let trace = |trace_id: &'static str| db.get_trace_spans("tenantid-1", "default", trace_id);
        assert_eq!(trace("trace-1").await.unwrap(), vec![kept.clone()]);
        assert_eq!(trace("trace-2").await.unwrap(), vec![whole.clone()]);
        assert!(trace("trace-3").await.unwrap().is_empty());
        assert_mirror_matches_scan(&db, "default").await;
        assert_eq!(
            db.scan_all_spans().await.unwrap(),
            vec![kept.clone(), whole.clone(), elsewhere.clone()]
        );
        let tombstones = db.scan_all_tombstones().await.expect("tombstones read");
        assert!(tombstones.is_empty());

        // Nothing was destroyed: each entry is in quarantine, byte for byte,
        // and no longer where the scans look.
        let mut expected = damage.clone();
        expected.sort();
        assert_eq!(quarantined_pairs(&db).await, expected);
        let entries = db.quarantined().await.unwrap();
        assert!(entries.iter().all(|entry| entry.moved_at_ms > 0));
        assert_eq!(stored_span_keys(&db).await.len(), 3);

        // The counts are those of the spans that can be read.
        let stats = db.namespace_stats(None).await.expect("stats");
        let default = stats_of(&stats, "tenantid-1", "default");
        assert_eq!((default.hot_spans, default.hot_span_ceiling), (2, 2));
        assert_eq!(stats_of(&stats, "tenantid-1", "other").hot_spans, 1);
        let counted = db.count_namespace_spans("tenantid-1", "default").await;
        assert_eq!(counted.unwrap(), 2);

        // The store takes writes, deletes, retention, and a compaction's
        // reads and deletes.
        let added = span_at("trace-3", "a", 40);
        db.put_span(&added).await.expect("span should write");
        let deleted = db.delete_trace("tenantid-1", "default", "trace-1").await;
        assert_eq!(deleted.expect("trace should delete"), 1);
        let cutoff = Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 10).unwrap();
        let expired = db
            .delete_traces_before("tenantid-1", "default", cutoff, &nothing_compacted(&db))
            .await
            .expect("retention should run");
        assert_eq!(expired, 1, "trace-2 starts before the cutoff");
        let pending = db
            .hot_traces_for_compaction(usize::MAX, |_, _, _| false)
            .await
            .expect("compaction should read");
        let pending: Vec<Span> = pending
            .iter()
            .flat_map(|trace| trace.spans().expect("every hot span decodes"))
            .collect();
        assert_eq!(pending, vec![added.clone(), elsewhere.clone()]);
        let removed = db.delete_compacted_spans([&elsewhere]).await;
        assert_eq!(removed.expect("compacted span should delete"), 1);
        db.recount_hot_spans().await.expect("recount should run");
        let stats = db.namespace_stats(None).await.expect("stats");
        assert_eq!(stats_of(&stats, "tenantid-1", "default").hot_spans, 1);
        assert_eq!(stats_of(&stats, "tenantid-1", "other").hot_spans, 0);
        assert_mirror_matches_scan(&db, "default").await;

        // The next start has nothing to move and finds the same quarantine.
        db.close().await.expect("db should close");
        let again = TraceLakeDb::open(store, "hot")
            .await
            .expect("db should open again");
        again.hot_loaded().await.expect("the load succeeds again");
        assert_eq!(again.quarantined().await.unwrap(), entries);
        assert_eq!(again.scan_all_spans().await.unwrap(), vec![added]);
    }

    #[tokio::test]
    async fn a_load_with_many_unreadable_spans_keeps_every_one_of_them() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let raw = raw_store(&store).await;
        let mut good = Vec::new();
        let mut bad = Vec::new();
        let mut batch = WriteBatch::new();
        for index in 0..600u32 {
            let span = span_at(&format!("trace-{:03}", index / 3), &format!("s{index}"), 1);
            let key = encode_span_storage_key(&span).expect("key should encode");
            if index % 2 == 0 {
                batch.put(
                    &key,
                    serde_json::to_vec(&span).expect("span should serialize"),
                );
                good.push(span);
            } else {
                let value = format!("damaged {index}").into_bytes();
                batch.put(&key, &value);
                bad.push((key, value));
            }
        }
        raw.write(batch).await.expect("spans should write");
        raw.close().await.expect("raw store should close");

        let db = TraceLakeDb::open(store, "hot")
            .await
            .expect("db should open");
        db.hot_loaded().await.expect("the load succeeds");
        let mut served = db.scan_all_spans().await.expect("spans should read");
        served.sort_by(|left, right| left.span_id.cmp(&right.span_id));
        good.sort_by(|left, right| left.span_id.cmp(&right.span_id));
        assert_eq!(served, good);
        bad.sort();
        assert_eq!(quarantined_pairs(&db).await, bad);
        let stats = db.namespace_stats(None).await.expect("stats");
        assert_eq!(stats_of(&stats, "tenantid-1", "default").hot_spans, 300);
        assert_mirror_matches_scan(&db, "default").await;
    }

    #[tokio::test]
    async fn what_a_load_moved_to_quarantine_survives_a_crash() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let good = span_at("trace-1", "a", 1);
        let bad_key = encode_span_storage_key(&span_at("trace-1", "b", 2)).unwrap();
        let raw = raw_store(&store).await;
        raw.put(
            encode_span_storage_key(&good).unwrap(),
            serde_json::to_vec(&good).unwrap(),
        )
        .await
        .expect("span should write");
        raw.put(&bad_key, b"damaged")
            .await
            .expect("damage should write");
        raw.close().await.expect("raw store should close");

        let db = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("db should open");
        db.hot_loaded().await.expect("the load succeeds");

        // A copy of the store taken the moment the load is done, as a kill
        // would leave it: the move and the counts are in it, whole.
        let restarted = TraceLakeDb::open(crash_image(&store).await, "hot")
            .await
            .expect("db should open on the crash image");
        restarted.hot_loaded().await.expect("the load succeeds");
        assert_eq!(
            quarantined_pairs(&restarted).await,
            vec![(bad_key.clone(), b"damaged".to_vec())]
        );
        assert_eq!(
            stored_span_keys(&restarted).await,
            vec![encode_span_storage_key(&good).unwrap()]
        );
        let stats = restarted.namespace_stats(None).await.expect("stats");
        assert_eq!(stats_of(&stats, "tenantid-1", "default").hot_spans, 1);
        assert_eq!(restarted.scan_all_spans().await.unwrap(), vec![good]);
    }

    #[tokio::test]
    async fn a_key_quarantined_twice_keeps_both_values() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = encode_span_storage_key(&span_at("trace-1", "a", 1)).unwrap();
        for value in [&b"first damage"[..], &b"second damage"[..]] {
            let raw = raw_store(&store).await;
            raw.put(&key, value).await.expect("damage should write");
            raw.close().await.expect("raw store should close");
            next_millisecond().await;

            let db = TraceLakeDb::open(Arc::clone(&store), "hot")
                .await
                .expect("db should open");
            db.hot_loaded().await.expect("the load succeeds");
            db.close().await.expect("db should close");
        }

        let db = TraceLakeDb::open_read_only(store, "hot")
            .await
            .expect("reader should open");
        assert_eq!(
            quarantined_pairs(&db).await,
            vec![
                (key.clone(), b"first damage".to_vec()),
                (key, b"second damage".to_vec())
            ]
        );
    }

    #[tokio::test]
    async fn a_read_only_handle_passes_over_what_it_cannot_read() {
        // A store no writer of this version has opened: data keys and
        // damage, no statistics, nothing in quarantine.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let kept = span_at("trace-1", "a", 1);
        let whole = span_at("trace-2", "a", 3);
        let damage = damage(&span_at("trace-1", "b", 2), &whole);
        let raw = raw_store(&store).await;
        for span in [&kept, &whole] {
            raw.put(
                encode_span_storage_key(span).unwrap(),
                serde_json::to_vec(span).unwrap(),
            )
            .await
            .expect("span should write");
        }
        let deleted_key = encode_trace_tombstone_key("tenantid-1", "default", "trace-9").unwrap();
        raw.put(&deleted_key, 5i64.to_le_bytes())
            .await
            .expect("tombstone should write");
        for (key, value) in &damage {
            raw.put(key, value).await.expect("damage should write");
        }
        raw.close().await.expect("raw store should close");

        let reader = TraceLakeDb::open_read_only(Arc::clone(&store), "hot")
            .await
            .expect("reader should open");
        let both = vec![kept.clone(), whole.clone()];
        let trace = reader.get_trace_spans("tenantid-1", "default", "trace-1");
        assert_eq!(trace.await.unwrap(), vec![kept.clone()]);
        let namespace = reader.get_namespace_spans("tenantid-1", "default");
        assert_eq!(namespace.await.unwrap(), both);
        assert_eq!(reader.scan_all_spans().await.unwrap(), both);
        let hot = reader.hot_namespace("tenantid-1", "default").await.unwrap();
        assert_eq!(hot.span_count(), 2);
        assert_eq!(hot.tombstones.len(), 1);
        assert_eq!(reader.scan_all_tombstones().await.unwrap().len(), 1);
        let tombstones = reader.scan_trace_tombstones("tenantid-1", "default");
        assert_eq!(tombstones.await.unwrap().len(), 1);
        let names = pairs(&[("tenantid-1", "default")]);
        assert_eq!(reader.list_namespaces(None).await.unwrap(), names);
        assert_eq!(
            reader.hot_namespaces().await.unwrap(),
            vec![("tenantid-1".to_string(), "default".to_string())]
        );
        let counted = reader.count_namespace_spans("tenantid-1", "default").await;
        assert_eq!(counted.unwrap(), 2);
        // It moved nothing: it cannot write.
        assert!(reader.quarantined().await.unwrap().is_empty());
        assert_eq!(stored_span_keys(&reader).await.len(), 2 + 6);
        reader.close().await.expect("reader should close");

        // The first writer to open the store counts it, then moves the
        // damage away.
        let db = TraceLakeDb::open(store, "hot")
            .await
            .expect("writer should open");
        db.hot_loaded().await.expect("the load succeeds");
        let mut expected = damage.clone();
        expected.sort();
        assert_eq!(quarantined_pairs(&db).await, expected);
        assert_eq!(db.scan_all_spans().await.unwrap(), both);
        let stats = db.namespace_stats(None).await.expect("stats");
        let default = stats_of(&stats, "tenantid-1", "default");
        assert_eq!((default.hot_spans, default.hot_span_ceiling), (2, 2));
        assert_mirror_matches_scan(&db, "default").await;
    }

    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn the_test_hook_leaves_an_unreadable_span_for_the_next_writer() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("db should open");
        let good = span_at("trace-1", "a", 1);
        db.put_span(&good).await.expect("span should write");
        db.put_unreadable_span_for_test("tenantid-1", "default", "trace-1", "bad")
            .await
            .expect("the hook should write");
        // This handle loaded before the write and does not know the key.
        assert_eq!(db.scan_all_spans().await.unwrap(), vec![good.clone()]);
        assert!(db.quarantined().await.unwrap().is_empty());
        assert_eq!(stored_span_keys(&db).await.len(), 2);

        // It is durable when the hook returns, and the next writer moves it.
        let next = TraceLakeDb::open(crash_image(&store).await, "hot")
            .await
            .expect("db should open on the crash image");
        next.hot_loaded().await.expect("the load succeeds");
        let entries = next.quarantined().await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].value, UNREADABLE_SPAN_FOR_TEST);
        let key = decode_span_key(&entries[0].key).expect("a valid span key");
        assert_eq!(
            (key.trace_id.as_str(), key.span_id.as_str()),
            ("trace-1", "bad")
        );
        assert_eq!(next.scan_all_spans().await.unwrap(), vec![good]);
        let stats = next.namespace_stats(None).await.expect("stats");
        assert_eq!(stats_of(&stats, "tenantid-1", "default").hot_spans, 1);
    }

    /// What retention is told about segments that hold these traces, each
    /// with the second its latest compacted span starts at.
    fn compacted_at(db: &TraceLakeDb, traces: &[(&str, u32)]) -> CompactedTraces {
        let mut compacted = nothing_compacted(db);
        for (trace_id, second) in traces {
            let start = span_at(trace_id, "x", *second).start_time;
            compacted.latest_start_ns.insert(
                trace_id.to_string(),
                start.timestamp_nanos_opt().expect("time in range"),
            );
        }
        compacted
    }

    async fn tombstone_ids(db: &TraceLakeDb) -> Vec<String> {
        let tombstones = db.scan_trace_tombstones("tenantid-1", "default").await;
        let tombstones = tombstones.expect("tombstones should read");
        tombstones
            .into_iter()
            .map(|(_, tombstone)| tombstone.id)
            .collect()
    }

    #[tokio::test]
    async fn retention_looks_at_hot_and_compacted_copies_together() {
        let db = TraceLakeDb::open_in_memory("/test-retention-both")
            .await
            .expect("db should open");
        let hot = [
            span_at("hot-old", "a", 1),
            span_at("hot-old", "b", 9),
            span_at("hot-new", "a", 50),
            span_at("both-old", "a", 2),
            span_at("late-hot", "a", 50),
            span_at("late-compacted", "a", 1),
            span_at("gone-before", "a", 1),
        ];
        db.put_spans(&hot).await.expect("spans should write");
        db.delete_trace("tenantid-1", "default", "gone-before")
            .await
            .expect("trace should delete");
        let mut compacted = compacted_at(
            &db,
            &[
                ("both-old", 3),
                ("late-hot", 1),
                ("late-compacted", 50),
                ("compacted-old", 9),
                ("compacted-new", 10),
                ("gone-before", 1),
                ("in-manifest", 1),
            ],
        );
        compacted.deleted.insert("in-manifest".to_string());

        // Second 10 is the cutoff: a span that starts at it is not before it.
        let cutoff = Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 10).unwrap();
        let expired = db
            .delete_traces_before("tenantid-1", "default", cutoff, &compacted)
            .await
            .expect("retention should run");
        assert_eq!(expired, 3, "hot-old, both-old and compacted-old");
        assert_eq!(
            tombstone_ids(&db).await,
            vec!["both-old", "compacted-old", "gone-before", "hot-old"]
        );
        let left: Vec<String> = db
            .scan_all_spans()
            .await
            .unwrap()
            .into_iter()
            .map(|span| span.trace_id)
            .collect();
        assert_eq!(left, vec!["hot-new", "late-compacted", "late-hot"]);
        assert_mirror_matches_scan(&db, "default").await;
        let stats = db.namespace_stats(None).await.expect("stats");
        assert_eq!(stats_of(&stats, "tenantid-1", "default").hot_spans, 3);

        // The same call again finds every expired trace already deleted.
        let again = db
            .delete_traces_before("tenantid-1", "default", cutoff, &compacted)
            .await
            .expect("retention should run again");
        assert_eq!(again, 0);
        assert_eq!(tombstone_ids(&db).await.len(), 4);

        // A cutoff before everything deletes nothing, one after everything
        // deletes all that is left.
        let early = Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 0).unwrap();
        let none = db.delete_traces_before("tenantid-1", "default", early, &compacted);
        assert_eq!(none.await.expect("retention should run"), 0);
        let late = Utc.with_ymd_and_hms(2026, 6, 4, 10, 31, 0).unwrap();
        let all = db.delete_traces_before("tenantid-1", "default", late, &compacted);
        assert_eq!(
            all.await.expect("retention should run"),
            4,
            "hot-new, late-hot, late-compacted and compacted-new"
        );
        assert!(db.scan_all_spans().await.unwrap().is_empty());
        assert_eq!(tombstone_ids(&db).await.len(), 8);
    }

    #[tokio::test]
    async fn retention_refuses_segments_read_before_compaction_took_spans_out() {
        let db = TraceLakeDb::open_in_memory("/test-retention-epoch")
            .await
            .expect("db should open");
        let old = span_at("trace-1", "a", 1);
        let late = span_at("trace-1", "b", 50);
        db.put_spans(&[old.clone(), late.clone()])
            .await
            .expect("spans should write");

        // Retention reads the segments: nothing there yet. Then a pass
        // publishes the late span in a segment and deletes its hot copy.
        let stale = nothing_compacted(&db);
        let removed = db.delete_compacted_spans([&late]).await;
        assert_eq!(removed.expect("compacted span should delete"), 1);

        // With only the old span hot, and segments that do not show the late
        // one, the trace looks expired. The hot store refuses.
        let cutoff = Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 10).unwrap();
        let refused = db
            .delete_traces_before("tenantid-1", "default", cutoff, &stale)
            .await;
        assert!(matches!(refused, Err(IngestError::SegmentsChanged)));
        assert!(tombstone_ids(&db).await.is_empty());
        assert_eq!(db.scan_all_spans().await.unwrap(), vec![old.clone()]);

        // Read again, the segments show the late span and the trace stays.
        let fresh = compacted_at(&db, &[("trace-1", 50)]);
        let kept = db.delete_traces_before("tenantid-1", "default", cutoff, &fresh);
        assert_eq!(kept.await.expect("retention should run"), 0);
        assert_eq!(db.scan_all_spans().await.unwrap(), vec![old]);

        // Moving a tombstone into a manifest counts as well.
        let before = db.compaction_epoch();
        db.delete_keys(&[encode_trace_tombstone_key("tenantid-1", "default", "x").unwrap()])
            .await
            .expect("keys should delete");
        assert_ne!(db.compaction_epoch(), before);
    }

    #[tokio::test]
    async fn a_retention_run_is_whole_in_a_copy_of_the_store_taken_when_it_returns() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("db should open");
        let kept = span_at("kept", "a", 50);
        db.put_spans(&[
            span_at("old-1", "a", 1),
            span_at("old-1", "b", 2),
            span_at("old-2", "a", 3),
            kept.clone(),
        ])
        .await
        .expect("spans should write");
        let compacted = compacted_at(&db, &[("old-3", 4)]);
        let cutoff = Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 10).unwrap();
        let expired = db
            .delete_traces_before("tenantid-1", "default", cutoff, &compacted)
            .await
            .expect("retention should run");
        assert_eq!(expired, 3);

        let restarted = TraceLakeDb::open(crash_image(&store).await, "hot")
            .await
            .expect("db should open on the crash image");
        restarted.hot_loaded().await.expect("the load succeeds");
        assert_eq!(
            tombstone_ids(&restarted).await,
            vec!["old-1", "old-2", "old-3"]
        );
        assert_eq!(restarted.scan_all_spans().await.unwrap(), vec![kept]);
        let stats = restarted.namespace_stats(None).await.expect("stats");
        assert_eq!(stats_of(&stats, "tenantid-1", "default").hot_spans, 1);
    }

    /// Polls a future once and drops it, as the server drops a request
    /// whose client has gone away while the request waits.
    async fn abandon_after_one_poll<F: std::future::Future>(future: F) {
        let mut future = Box::pin(future);
        let waiting = std::future::poll_fn(|context| {
            std::task::Poll::Ready(future.as_mut().poll(context).is_pending())
        })
        .await;
        assert!(waiting, "the call was still waiting when it was abandoned");
        drop(future);
    }

    /// Waits until SlateDB holds, or no longer holds, a key, and then until
    /// the mirror shows what a scan shows. The write of an abandoned call
    /// may still be on its way for a moment; a mirror that missed the write
    /// never catches up, and the comparison fails.
    async fn assert_applied(db: &TraceLakeDb, key: &[u8], present: bool) {
        let moment = std::time::Duration::from_millis(10);
        let mut tries = 0..500;
        while db
            .get_key(key.to_vec())
            .await
            .expect("key should read")
            .is_some()
            != present
        {
            tries.next().expect("SlateDB applies the abandoned write");
            tokio::time::sleep(moment).await;
        }
        for _ in tries {
            let mirrored = db.hot_namespace("tenantid-1", "default").await.unwrap();
            let scanned = db.scan_hot_namespace("tenantid-1", "default").await;
            if hot_content(&mirrored) == hot_content(&scanned.unwrap()) {
                break;
            }
            tokio::time::sleep(moment).await;
        }
        assert_mirror_matches_scan(db, "default").await;
    }

    #[tokio::test]
    async fn a_write_abandoned_by_its_caller_still_reaches_the_mirror() {
        let db = TraceLakeDb::open_in_memory("/test-abandoned-writes")
            .await
            .expect("db should open");
        db.hot_loaded().await.expect("the load succeeds");
        let first = span_at("trace-1", "a", 1);
        db.put_span(&first).await.expect("span should write");

        // An ingest whose caller goes away once SlateDB has the batch.
        let second = span_at("trace-1", "b", 2);
        let second_key = encode_span_storage_key(&second).unwrap();
        abandon_after_one_poll(db.put_span(&second)).await;
        assert_applied(&db, &second_key, true).await;
        let trace = db.get_trace_spans("tenantid-1", "default", "trace-1").await;
        assert_eq!(trace.unwrap(), vec![first.clone(), second.clone()]);

        // A compaction delete.
        abandon_after_one_poll(db.delete_compacted_spans([&second])).await;
        assert_applied(&db, &second_key, false).await;

        // A delete of a trace.
        let tombstone = encode_trace_tombstone_key("tenantid-1", "default", "trace-1").unwrap();
        abandon_after_one_poll(db.delete_trace("tenantid-1", "default", "trace-1")).await;
        assert_applied(&db, &tombstone, true).await;
        let hot = db.hot_namespace("tenantid-1", "default").await.unwrap();
        assert_eq!((hot.span_count(), hot.tombstones.len()), (0, 1));

        // A retention run.
        db.put_span(&span_at("trace-2", "a", 3))
            .await
            .expect("span should write");
        let expired = encode_trace_tombstone_key("tenantid-1", "default", "trace-2").unwrap();
        let cutoff = Utc.with_ymd_and_hms(2026, 6, 4, 10, 30, 10).unwrap();
        let compacted = nothing_compacted(&db);
        abandon_after_one_poll(db.delete_traces_before(
            "tenantid-1",
            "default",
            cutoff,
            &compacted,
        ))
        .await;
        assert_applied(&db, &expired, true).await;

        // The removal of tombstones that a manifest has taken over.
        let keys = [tombstone.clone(), expired];
        abandon_after_one_poll(db.delete_keys(&keys)).await;
        assert_applied(&db, &tombstone, false).await;
        let hot = db.hot_namespace("tenantid-1", "default").await.unwrap();
        assert!(hot.is_empty());

        // Statistics went with every one of these writes.
        db.recount_hot_spans().await.expect("recount should run");
        let stats = db.namespace_stats(None).await.expect("stats");
        assert_eq!(stats_of(&stats, "tenantid-1", "default").hot_spans, 0);
    }

    #[tokio::test]
    async fn a_key_under_the_statistics_prefix_that_names_no_namespace_is_passed_over() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let stray: [&[u8]; 2] = [b"v1/n/t/t1/ns/a/extra", b"v1/n/t/\xff\xfe"];

        // A store without the marker: opening it counts the spans and
        // reads the statistics to correct them.
        let raw = raw_store(&store).await;
        let old = span_in("t1", "a", "trace-1");
        raw.put(
            encode_span_storage_key(&old).expect("key should encode"),
            serde_json::to_vec(&old).expect("span should serialize"),
        )
        .await
        .expect("span should write");
        for key in stray {
            raw.put(key, b"stray")
                .await
                .expect("stray key should write");
        }
        raw.close().await.expect("raw store should close");

        let db = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("the stray keys do not fail the open");
        db.hot_loaded().await.expect("the load succeeds");
        let stats = db.namespace_stats(None).await.expect("the listing reads");
        assert_eq!(stats.len(), 1);
        assert_eq!(stats_of(&stats, "t1", "a").hot_spans, 1);

        // Writes and a recount go on as usual.
        db.put_span(&span_in("t1", "a", "trace-2"))
            .await
            .expect("span should write");
        db.put_span(&span_in("t1", "a", "trace-2"))
            .await
            .expect("span should write again");
        db.recount_hot_spans().await.expect("the recount runs");
        let stats = db.namespace_stats(Some("t1")).await.expect("stats");
        assert_eq!(stats_of(&stats, "t1", "a").hot_spans, 2);

        // A read-only handle lists the same, and the stray keys are left
        // as they were.
        db.flush().await.expect("db should flush");
        let reader = TraceLakeDb::open_read_only(store, "hot")
            .await
            .expect("reader should open");
        let seen = reader.namespace_stats(None).await.expect("stats");
        assert_eq!(stats_of(&seen, "t1", "a").hot_spans, 2);
        for key in stray {
            let kept = reader.get_key(key.to_vec()).await.expect("key should read");
            assert_eq!(kept.as_deref(), Some(&b"stray"[..]));
        }
    }

    #[tokio::test]
    async fn a_read_only_handle_scans_for_every_hot_namespace_call() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        let span = span_at("trace-1", "a", 1);
        writer.put_span(&span).await.expect("span should write");
        writer.flush().await.expect("writer should flush");

        let reader = TraceLakeDb::open_read_only(store, "hot")
            .await
            .expect("reader should open");
        let first = reader.hot_namespace("tenantid-1", "default").await.unwrap();
        let second = reader.hot_namespace("tenantid-1", "default").await.unwrap();
        assert_eq!(first.span_count(), 1);
        assert_ne!(first.version, second.version, "no mirror, no reuse");
        assert!(matches!(
            reader.delete_compacted_spans([&span]).await,
            Err(IngestError::ReadOnly)
        ));
    }

    /// Spans per trace in the concurrency test; each trace is one batch.
    const CONCURRENT_SPANS_PER_TRACE: usize = 5;

    fn concurrent_trace(writer: usize, round: usize) -> Vec<Span> {
        (0..CONCURRENT_SPANS_PER_TRACE)
            .map(|index| {
                span_at(
                    &format!("trace-{writer}-{round}"),
                    &format!("span-{index}"),
                    index as u32,
                )
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_writes_and_reads_see_whole_batches_and_their_own_writes() {
        const WRITERS: usize = 4;
        const ROUNDS: usize = 40;
        let db = TraceLakeDb::open_in_memory("/test-mirror-concurrency")
            .await
            .expect("db should open");
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let mut readers = Vec::new();
        for _ in 0..2 {
            let db = db.clone();
            let done = Arc::clone(&done);
            readers.push(tokio::spawn(async move {
                let mut last = 0;
                while !done.load(Ordering::Acquire) {
                    let hot = db.hot_namespace("tenantid-1", "default").await.unwrap();
                    assert!(hot.version >= last, "versions never go back");
                    last = hot.version;
                    for trace in &hot.traces {
                        assert_eq!(trace.span_count(), CONCURRENT_SPANS_PER_TRACE);
                    }
                    tokio::task::yield_now().await;
                }
            }));
        }

        let mut writers = Vec::new();
        for writer in 0..WRITERS {
            let db = db.clone();
            writers.push(tokio::spawn(async move {
                for round in 0..ROUNDS {
                    let spans = concurrent_trace(writer, round);
                    db.put_spans(&spans).await.unwrap();
                    let trace_id = spans[0].trace_id.clone();
                    let hot = db.hot_namespace("tenantid-1", "default").await.unwrap();
                    assert!(
                        hot.trace(&trace_id).is_some(),
                        "acknowledged write is visible"
                    );
                    if round % 3 == 0 {
                        db.delete_trace("tenantid-1", "default", &trace_id)
                            .await
                            .unwrap();
                        let hot = db.hot_namespace("tenantid-1", "default").await.unwrap();
                        assert!(
                            hot.trace(&trace_id).is_none(),
                            "acknowledged delete is visible"
                        );
                    } else if round % 3 == 1 {
                        db.delete_compacted_spans(spans.iter()).await.unwrap();
                    }
                }
            }));
        }

        for writer in writers {
            writer.await.expect("writer should finish");
        }
        done.store(true, Ordering::Release);
        for reader in readers {
            reader.await.expect("reader should finish");
        }

        assert_mirror_matches_scan(&db, "default").await;
        let hot = db.hot_namespace("tenantid-1", "default").await.unwrap();
        let expected_traces = WRITERS * (0..ROUNDS).filter(|round| round % 3 == 2).count();
        assert_eq!(hot.traces.len(), expected_traces);
    }

    #[tokio::test]
    async fn rows_with_previews_are_built_when_spans_are_written_and_loaded() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        let mut span = span_at("trace-1", "a", 1);
        span.input = Some(json!("x".repeat(600)));
        writer.put_span(&span).await.expect("span should write");
        let written = writer.hot_namespace("tenantid-1", "default").await.unwrap();
        let row = &written.traces[0].rows[0];
        assert_eq!(row.span_id, "a");
        let input = row
            .previews
            .as_ref()
            .and_then(|previews| previews.input.clone());
        let input = input.expect("the input preview is built at write time");
        assert!(input.truncated);
        assert!(input.text.len() <= tracelake_core::trace_summary::MAX_PREVIEW_BYTES);
        writer.flush().await.unwrap();
        if let HotHandle::Writer(db) = &*writer.handle {
            db.close().await.unwrap();
        }
        drop(writer);

        let reopened = TraceLakeDb::open(store, "hot").await.unwrap();
        reopened.hot_loaded().await.expect("the mirror loads");
        assert!(reopened.hot_ready());
        let loaded = reopened
            .hot_namespace("tenantid-1", "default")
            .await
            .unwrap();
        assert_eq!(
            loaded.traces[0].rows, written.traces[0].rows,
            "same rows after a restart"
        );
        assert_eq!(
            reopened.hot_namespaces().await.unwrap(),
            vec![("tenantid-1".to_string(), "default".to_string())]
        );
    }

    #[tokio::test]
    async fn calls_that_need_the_mirror_wait_for_the_load_then_give_up() {
        let db = TraceLakeDb::open_in_memory("/test-mirror-loading")
            .await
            .unwrap();
        db.hot_loaded().await.unwrap();
        let span = span_at("trace-1", "a", 1);

        // Pretend the start-up load is still running.
        db.hot.loaded.send_replace(LoadState::Loading);
        assert!(!db.hot_ready());
        tokio::time::pause();
        assert!(matches!(
            db.put_span(&span).await,
            Err(IngestError::Starting)
        ));
        assert!(matches!(
            db.hot_namespace("tenantid-1", "default").await,
            Err(IngestError::Starting)
        ));
        assert!(matches!(
            db.get_trace_spans("tenantid-1", "default", "trace-1").await,
            Err(IngestError::Starting)
        ));
        tokio::time::resume();

        // A write waiting for the load goes through once it finishes.
        let waiting = {
            let db = db.clone();
            let span = span.clone();
            tokio::spawn(async move { db.put_span(&span).await })
        };
        tokio::task::yield_now().await;
        db.hot.loaded.send_replace(LoadState::Ready);
        waiting.await.unwrap().expect("the write goes through");
        let hot = db.hot_namespace("tenantid-1", "default").await.unwrap();
        assert_eq!(hot.span_count(), 1);

        assert_eq!(db.hot_load_failure(), None);
        db.hot
            .loaded
            .send_replace(LoadState::Failed("disk gone".to_string()));
        assert_eq!(db.hot_load_failure().as_deref(), Some("disk gone"));
        assert!(matches!(
            db.hot_loaded().await,
            Err(IngestError::LoadFailed(_))
        ));
        assert!(matches!(
            db.put_span(&span).await,
            Err(IngestError::LoadFailed(_))
        ));
    }

    #[tokio::test]
    async fn a_span_whose_end_time_has_no_nanosecond_value_is_rejected() {
        let db = TraceLakeDb::open_in_memory("/test-far-end").await.unwrap();
        let mut span = span_at("trace-1", "a", 1);
        span.end_time = Some(DateTime::<Utc>::MAX_UTC);
        assert!(matches!(
            db.put_span(&span).await,
            Err(IngestError::Summary(_))
        ));
        assert!(
            db.hot_namespace("tenantid-1", "default")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_read_only_handle_reads_flushed_spans_and_rejects_writes() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        let span = get_example_span();
        writer
            .put_spans(std::slice::from_ref(&span))
            .await
            .expect("span should write");
        writer.flush().await.expect("writer should flush");
        drop(writer);

        let reader = TraceLakeDb::open_read_only(store, "hot")
            .await
            .expect("reader should open");
        assert!(reader.is_read_only());
        let spans = reader
            .get_trace_spans("tenantid-1", "default", "trace-1")
            .await
            .expect("reader should read");
        assert_eq!(spans, vec![span.clone()]);

        assert!(matches!(
            reader.put_span(&span).await,
            Err(IngestError::ReadOnly)
        ));
    }

    #[tokio::test]
    async fn put_span_writes_valid_span() {
        let db = TraceLakeDb::open_in_memory("/test-put-span")
            .await
            .expect("db should open");

        let span = get_example_span();

        db.put_span(&span).await.expect("span should write");
    }

    #[tokio::test]
    async fn put_span_rejects_invalid_span_key() {
        let mut span = get_example_span();
        span.tenant_id = "".to_string();

        let db = TraceLakeDb::open_in_memory("/test-put-span")
            .await
            .expect("db should open");

        let error = db
            .put_span(&span)
            .await
            .expect_err("span with empty tenant_id should fail");

        assert!(matches!(
            error,
            IngestError::Key(KeyError::EmptySegment { field: "tenant_id" })
        ));
    }

    #[tokio::test]
    async fn put_span_stores_span_under_encoded_key() {
        let span = get_example_span();
        let key = encode_span_storage_key(&span).expect("key should encode");
        let db = TraceLakeDb::open_in_memory("/test-put-span")
            .await
            .expect("db should open");

        db.put_span(&span).await.expect("span should write");

        let stored = db
            .get_key(key)
            .await
            .expect("span should read")
            .expect("span should exist");

        let decoded: Span =
            serde_json::from_slice(&stored).expect("stored span should deserialize");

        assert_eq!(decoded, span);
    }

    #[tokio::test]
    async fn put_spans_writes_multiple_spans_in_one_batch() {
        let db = TraceLakeDb::open_in_memory("/test-put-spans")
            .await
            .expect("db should open");

        let mut first = get_example_span();
        first.span_id = "span-1".to_string();

        let mut second = get_example_span();
        second.span_id = "span-2".to_string();
        second.start_time = Utc
            .with_ymd_and_hms(2026, 6, 9, 20, 53, 1)
            .single()
            .expect("test timestamp should be valid");

        let spans = vec![first.clone(), second.clone()];

        db.put_spans(&spans)
            .await
            .expect("multiple spans should write");

        for span in spans {
            let key = encode_span_storage_key(&span).expect("key should encode");

            let stored = db
                .get_key(key)
                .await
                .expect("span should read")
                .expect("span should exist");

            let decoded: Span =
                serde_json::from_slice(&stored).expect("stored span should deserialize");

            assert_eq!(decoded, span);
        }
    }

    #[tokio::test]
    async fn get_trace_spans_read_only_in_key_order() {
        let db = TraceLakeDb::open_in_memory("/test-get-trace-spans")
            .await
            .expect("db should open");

        let mut later = get_example_span();
        later.span_id = "span-later".to_string();
        later.start_time = Utc
            .with_ymd_and_hms(2026, 6, 9, 21, 0, 2)
            .single()
            .expect("test timestamp should be valid");

        let mut earlier = get_example_span();
        earlier.span_id = "span-earlier".to_string();
        earlier.start_time = Utc
            .with_ymd_and_hms(2026, 6, 9, 21, 0, 1)
            .single()
            .expect("test timestamp should be valid");

        let mut other_trace = get_example_span();
        other_trace.span_id = "trace-other".to_string();
        other_trace.trace_id = "trace-2".to_string();

        db.put_spans(&[later.clone(), other_trace, earlier.clone()])
            .await
            .expect("spans should write");

        let spans = db
            .get_trace_spans("tenantid-1", "default", "trace-1")
            .await
            .expect("trace spans should read");

        assert_eq!(spans, vec![earlier, later]);
    }

    #[tokio::test]
    async fn get_trace_spans_isolated_by_tenant_and_namespace() {
        let db = TraceLakeDb::open_in_memory("/test-trace-isolation")
            .await
            .expect("db should open");

        let wanted = get_example_span();

        let mut other_tenant = wanted.clone();
        other_tenant.tenant_id = "tenantid-2".to_string();

        let mut other_namespace = wanted.clone();
        other_namespace.namespace = "other".to_string();

        db.put_spans(&[wanted.clone(), other_tenant, other_namespace])
            .await
            .expect("spans should write");

        let spans = db
            .get_trace_spans("tenantid-1", "default", "trace-1")
            .await
            .expect("trace spans should read");

        assert_eq!(spans, vec![wanted]);
    }

    #[tokio::test]
    async fn scan_all_spans_returns_every_span_in_key_order() {
        let db = TraceLakeDb::open_in_memory("/test-scan-all-spans")
            .await
            .expect("db should open");

        let mut first = get_example_span();
        first.span_id = "span-1".to_string();

        let mut second = get_example_span();
        second.span_id = "span-2".to_string();
        second.start_time = Utc
            .with_ymd_and_hms(2026, 6, 9, 21, 5, 0)
            .single()
            .expect("test timestamp should be valid");

        let mut other_trace = get_example_span();
        other_trace.trace_id = "trace-2".to_string();

        let mut other_namespace = get_example_span();
        other_namespace.namespace = "other".to_string();

        let mut other_tenant = get_example_span();
        other_tenant.tenant_id = "tenantid-2".to_string();

        db.put_spans(&[
            other_tenant.clone(),
            first.clone(),
            other_namespace.clone(),
            second.clone(),
            other_trace.clone(),
        ])
        .await
        .expect("spans should write");

        let spans = db.scan_all_spans().await.expect("scan should succeed");

        assert_eq!(
            spans,
            vec![first, second, other_trace, other_namespace, other_tenant]
        );
    }

    #[tokio::test]
    async fn spans_survive_a_reopen_on_a_local_store() {
        use slatedb::object_store::local::LocalFileSystem;

        let dir = tempfile::tempdir().expect("temp dir");
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).expect("local store"));
        let span = get_example_span();

        let db = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("db should open");
        db.put_spans(std::slice::from_ref(&span))
            .await
            .expect("span should write");
        db.flush().await.expect("flush should succeed");
        drop(db);

        let reopened = TraceLakeDb::open(store, "hot")
            .await
            .expect("db should reopen");
        let spans = reopened
            .get_trace_spans("tenantid-1", "default", "trace-1")
            .await
            .expect("spans should read after reopen");

        assert_eq!(spans, vec![span]);
    }

    fn span_in(tenant_id: &str, namespace: &str, trace_id: &str) -> Span {
        Span {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            trace_id: trace_id.to_string(),
            ..get_example_span()
        }
    }

    fn pairs(items: &[(&str, &str)]) -> BTreeSet<(String, String)> {
        items
            .iter()
            .map(|(tenant, namespace)| (tenant.to_string(), namespace.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn list_namespaces_reports_spans_records_and_tombstones_once() {
        use tracelake_core::{FieldType, Record, TableSchema};

        let db = TraceLakeDb::open_in_memory("/test-list-namespaces")
            .await
            .expect("db should open");
        assert!(db.list_namespaces(None).await.expect("list").is_empty());

        let spans = [
            span_in("t1", "b", "trace-1"),
            span_in("t1", "b", "trace-2"),
            span_in("t1", "a", "trace-1"),
            span_in("t1", "a-b", "trace-1"),
            span_in("t10", "a", "trace-1"),
            span_in("t2", "gone", "trace-1"),
        ];
        db.put_spans(&spans).await.expect("spans should write");
        let schema = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .primary_key("id")
            .build()
            .unwrap();
        let record = Record::new().set("id", serde_json::json!("r-1"));
        db.put_records("t2", "records-only", &schema, &[record])
            .await
            .expect("record should write");
        db.delete_trace("t2", "gone", "trace-1")
            .await
            .expect("trace should delete");

        let all = db.list_namespaces(None).await.expect("list");
        assert_eq!(
            all,
            pairs(&[
                ("t1", "a"),
                ("t1", "a-b"),
                ("t1", "b"),
                ("t10", "a"),
                ("t2", "gone"),
                ("t2", "records-only"),
            ])
        );

        let one = db.list_namespaces(Some("t1")).await.expect("list");
        assert_eq!(one, pairs(&[("t1", "a"), ("t1", "a-b"), ("t1", "b")]));
        assert!(
            db.list_namespaces(Some("absent"))
                .await
                .expect("list")
                .is_empty()
        );
        assert!(db.list_namespaces(Some("../x")).await.is_err());
    }

    fn stats_of(
        stats: &BTreeMap<(String, String), NamespaceStats>,
        tenant: &str,
        namespace: &str,
    ) -> NamespaceStats {
        *stats
            .get(&(tenant.to_string(), namespace.to_string()))
            .expect("namespace should have statistics")
    }

    /// Lets the millisecond clock move so a later write gets a later time.
    async fn next_millisecond() {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    #[tokio::test]
    async fn span_writes_count_distinct_keys_and_stamp_the_write_time() {
        let db = TraceLakeDb::open_in_memory("/test-stats-writes")
            .await
            .expect("db should open");
        assert!(db.namespace_stats(None).await.expect("stats").is_empty());
        assert!(db.namespace_stats_complete().await.expect("marker"));

        let before = Utc::now().timestamp_millis();
        db.put_spans(&[
            span_in("t1", "a", "trace-1"),
            span_in("t1", "a", "trace-1"),
            span_in("t1", "a", "trace-2"),
            span_in("t10", "b", "trace-1"),
        ])
        .await
        .expect("spans should write");
        db.put_span(&span_in("t1", "c", "trace-1"))
            .await
            .expect("span should write");
        let after = Utc::now().timestamp_millis();

        let stats = db.namespace_stats(None).await.expect("stats");
        assert_eq!(
            stats.keys().cloned().collect::<BTreeSet<_>>(),
            pairs(&[("t1", "a"), ("t1", "c"), ("t10", "b")])
        );
        assert_eq!(stats_of(&stats, "t1", "a").hot_spans, 2);
        assert_eq!(stats_of(&stats, "t1", "c").hot_spans, 1);
        assert_eq!(stats_of(&stats, "t10", "b").hot_spans, 1);
        for entry in stats.values() {
            let written = entry.last_write_ms.expect("a write was recorded");
            assert!((before..=after).contains(&written));
        }
        assert_eq!(db.count_namespace_spans("t1", "a").await.expect("count"), 2);

        let one = db.namespace_stats(Some("t1")).await.expect("stats");
        assert_eq!(
            one.keys().cloned().collect::<BTreeSet<_>>(),
            pairs(&[("t1", "a"), ("t1", "c")])
        );
        assert!(db.namespace_stats(Some("..")).await.is_err());
    }

    #[tokio::test]
    async fn deletes_lower_the_count_and_count_as_writes() {
        let db = TraceLakeDb::open_in_memory("/test-stats-deletes")
            .await
            .expect("db should open");
        db.put_spans(&[span_in("t1", "a", "trace-1"), span_in("t1", "a", "trace-2")])
            .await
            .expect("spans should write");
        let written = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(written.hot_spans, 2);

        next_millisecond().await;
        let deleted = db
            .delete_trace("t1", "a", "trace-1")
            .await
            .expect("trace should delete");
        assert_eq!(deleted, 1);
        let after_delete = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(after_delete.hot_spans, 1);
        assert!(after_delete.last_write_ms > written.last_write_ms);

        next_millisecond().await;
        let cutoff = Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap();
        let expired = db
            .delete_traces_before("t1", "a", cutoff, &nothing_compacted(&db))
            .await
            .expect("retention should run");
        assert_eq!(expired, 1);
        let after_retention = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(after_retention.hot_spans, 0);
        assert!(after_retention.last_write_ms > after_delete.last_write_ms);
    }

    #[tokio::test]
    async fn compaction_deletes_lower_the_count_and_keep_the_write_time() {
        let db = TraceLakeDb::open_in_memory("/test-stats-compaction")
            .await
            .expect("db should open");
        let moved = span_in("t1", "a", "trace-1");
        db.put_spans(&[moved.clone(), span_in("t1", "a", "trace-2")])
            .await
            .expect("spans should write");
        let written = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");

        next_millisecond().await;
        db.delete_keys(&[
            encode_span_storage_key(&moved).expect("key should encode"),
            encode_trace_tombstone_key("t1", "a", "trace-9").expect("key should encode"),
        ])
        .await
        .expect("keys should delete");

        let after = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(after.hot_spans, 1);
        assert_eq!(after.last_write_ms, written.last_write_ms);
    }

    #[tokio::test]
    async fn record_writes_stamp_the_time_and_count_no_spans() {
        use tracelake_core::{FieldType, Record, TableSchema};

        let db = TraceLakeDb::open_in_memory("/test-stats-records")
            .await
            .expect("db should open");
        let schema = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .primary_key("id")
            .build()
            .unwrap();
        let record = Record::new().set("id", serde_json::json!("r-1"));
        db.put_records("t2", "records-only", &schema, &[record])
            .await
            .expect("record should write");
        let written = stats_of(
            &db.namespace_stats(None).await.expect("stats"),
            "t2",
            "records-only",
        );
        assert_eq!(written.hot_spans, 0);
        assert!(written.last_write_ms.is_some());

        next_millisecond().await;
        db.delete_record("t2", "records-only", &schema, "r-1")
            .await
            .expect("record should delete");
        let deleted = stats_of(
            &db.namespace_stats(None).await.expect("stats"),
            "t2",
            "records-only",
        );
        assert_eq!(deleted.hot_spans, 0);
        assert!(deleted.last_write_ms > written.last_write_ms);
    }

    #[tokio::test]
    async fn a_replacing_write_counts_a_key_that_is_already_hot_once() {
        let db = TraceLakeDb::open_in_memory("/test-stats-replacing")
            .await
            .expect("db should open");
        let span = span_in("t1", "a", "trace-1");
        db.put_spans_replacing(&[span.clone(), span.clone()])
            .await
            .expect("spans should write");
        let first = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(first.hot_spans, 1);

        next_millisecond().await;
        let mut changed = span.clone();
        changed.name = "renamed".to_string();
        db.put_spans_replacing(&[changed.clone(), span_in("t1", "a", "trace-2")])
            .await
            .expect("spans should write");
        let second = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(second.hot_spans, 2, "only trace-2's span is new");
        assert!(second.last_write_ms > first.last_write_ms);

        next_millisecond().await;
        db.put_spans_replacing(std::slice::from_ref(&span))
            .await
            .expect("span should write");
        let third = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(third.hot_spans, 2);
        assert!(
            third.last_write_ms > second.last_write_ms,
            "an update is a write"
        );
        assert_eq!(db.count_namespace_spans("t1", "a").await.expect("count"), 2);
        assert_eq!(
            db.get_trace_spans("t1", "a", "trace-1")
                .await
                .expect("read"),
            vec![span]
        );
    }

    #[tokio::test]
    async fn a_recount_corrects_a_span_that_was_written_twice() {
        let db = TraceLakeDb::open_in_memory("/test-stats-recount")
            .await
            .expect("db should open");
        let span = span_in("t1", "a", "trace-1");
        db.put_span(&span).await.expect("span should write");
        db.put_span(&span).await.expect("span should write again");

        let drifted = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(drifted.hot_spans, 2, "an overwrite is counted as a new key");
        assert_eq!(db.count_namespace_spans("t1", "a").await.expect("count"), 1);

        db.recount_hot_spans().await.expect("recount should run");
        let exact = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(exact.hot_spans, 1);
        assert_eq!(exact.last_write_ms, drifted.last_write_ms);

        db.recount_hot_spans()
            .await
            .expect("a second recount is a no-op");
        assert_eq!(
            stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a"),
            exact
        );
    }

    /// Copies every object of a store as it is at this instant: what a
    /// process killed now would leave behind.
    async fn crash_image(store: &Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        let image: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut pending = vec![None];

        while let Some(prefix) = pending.pop() {
            let listing = store
                .list_with_delimiter(prefix.as_ref())
                .await
                .expect("store should list");
            for object in listing.objects {
                let bytes = store
                    .get(&object.location)
                    .await
                    .expect("object should read")
                    .bytes()
                    .await
                    .expect("bytes should read");
                image
                    .put(&object.location, bytes.into())
                    .await
                    .expect("object should copy");
            }
            pending.extend(listing.common_prefixes.into_iter().map(Some));
        }

        image
    }

    #[tokio::test]
    async fn a_recount_correction_survives_a_crash() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("db should open");
        let span = span_in("t1", "a", "trace-1");
        db.put_span(&span).await.expect("span should write");
        db.put_span(&span).await.expect("span should write again");
        db.recount_hot_spans().await.expect("recount should run");

        let restarted = TraceLakeDb::open(crash_image(&store).await, "hot")
            .await
            .expect("db should open on the crash image");
        let stats = stats_of(
            &restarted.namespace_stats(None).await.expect("stats"),
            "t1",
            "a",
        );
        assert_eq!(stats.hot_spans, 1, "the correction was durable");
    }

    #[tokio::test]
    async fn the_span_ceiling_rises_with_writes_and_only_a_recount_lowers_it() {
        let db = TraceLakeDb::open_in_memory("/test-stats-ceiling")
            .await
            .expect("db should open");
        assert!(!db.may_hold_hot_spans("t1", "a").await.expect("ceiling"));

        let kept = span_in("t1", "a", "trace-2");
        db.put_spans(&[span_in("t1", "a", "trace-1"), kept.clone()])
            .await
            .expect("spans should write");
        assert!(db.may_hold_hot_spans("t1", "a").await.expect("ceiling"));
        assert!(!db.may_hold_hot_spans("t1", "b").await.expect("ceiling"));

        // Deletes lower the count and leave the ceiling, so it stays an
        // upper bound even when the hot store has been emptied.
        db.delete_trace("t1", "a", "trace-1")
            .await
            .expect("trace should delete");
        db.delete_keys(&[encode_span_storage_key(&kept).expect("key should encode")])
            .await
            .expect("key should delete");
        let emptied = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(emptied.hot_spans, 0);
        assert_eq!(emptied.hot_span_ceiling, 2);
        assert!(db.may_hold_hot_spans("t1", "a").await.expect("ceiling"));

        db.recount_hot_spans().await.expect("recount should run");
        assert!(!db.may_hold_hot_spans("t1", "a").await.expect("ceiling"));

        db.put_span(&kept).await.expect("span should write");
        assert!(db.may_hold_hot_spans("t1", "a").await.expect("ceiling"));
        assert!(db.may_hold_hot_spans("..", "a").await.is_err());
    }

    #[tokio::test]
    async fn unreadable_statistics_make_readers_scan_until_a_recount_repairs_them() {
        let db = TraceLakeDb::open_in_memory("/test-stats-unreadable")
            .await
            .expect("db should open");
        db.put_spans(&[span_in("t1", "a", "trace-1"), span_in("t1", "a", "trace-2")])
            .await
            .expect("spans should write");
        let HotHandle::Writer(raw) = &*db.handle else {
            panic!("the handle is a writer");
        };
        raw.put(
            encode_namespace_stats_key("t1", "a").expect("key should encode"),
            b"not statistics",
        )
        .await
        .expect("damaged value should write");

        // Nothing is known, so nothing is proved empty, and nothing fails.
        assert!(db.may_hold_hot_spans("t1", "a").await.expect("ceiling"));
        let damaged = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(damaged.hot_spans, 0);
        assert_eq!(damaged.hot_span_ceiling, UNREADABLE_STATS_CEILING);

        // A write merges onto the damaged value instead of failing on it.
        db.put_span(&span_in("t1", "a", "trace-3"))
            .await
            .expect("span should write");
        assert!(db.may_hold_hot_spans("t1", "a").await.expect("ceiling"));

        db.recount_hot_spans().await.expect("recount should run");
        let repaired = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(repaired.hot_spans, 3);
        assert_eq!(repaired.hot_span_ceiling, 3);
        assert!(repaired.last_write_ms.is_some());
    }

    #[tokio::test]
    async fn statistics_from_an_earlier_version_are_recounted_on_open() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("db should open");
        db.put_spans(&[span_in("t1", "a", "trace-1"), span_in("t1", "a", "trace-2")])
            .await
            .expect("spans should write");

        // Statistics as version 1 stored them: no ceiling, and its marker.
        let HotHandle::Writer(raw) = &*db.handle else {
            panic!("the handle is a writer");
        };
        raw.put(
            encode_namespace_stats_key("t1", "a").expect("key should encode"),
            br#"{"hot_spans":2,"last_write_ms":5}"#,
        )
        .await
        .expect("old statistics should write");
        raw.put(namespace_stats_marker_key(), b"1")
            .await
            .expect("old marker should write");
        db.flush().await.expect("db should flush");

        // Without a ceiling nothing proves the namespace empty.
        assert!(!db.namespace_stats_complete().await.expect("marker"));
        assert!(db.may_hold_hot_spans("t1", "a").await.expect("ceiling"));
        assert!(db.may_hold_hot_spans("t1", "never").await.expect("ceiling"));
        drop(db);

        let reopened = TraceLakeDb::open(store, "hot")
            .await
            .expect("db should reopen");
        assert!(reopened.namespace_stats_complete().await.expect("marker"));
        assert_eq!(
            stats_of(
                &reopened.namespace_stats(None).await.expect("stats"),
                "t1",
                "a"
            ),
            NamespaceStats {
                hot_spans: 2,
                last_write_ms: Some(5),
                hot_span_ceiling: 2,
            }
        );
        assert!(
            reopened
                .may_hold_hot_spans("t1", "a")
                .await
                .expect("ceiling")
        );
        assert!(
            !reopened
                .may_hold_hot_spans("t1", "never")
                .await
                .expect("ceiling")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_writes_and_recounts_keep_the_count_exact() {
        const WRITERS: usize = 8;
        const BATCHES: usize = 5;
        const SPANS_PER_BATCH: usize = 20;

        let db = TraceLakeDb::open_in_memory("/test-stats-concurrent")
            .await
            .expect("db should open");
        let mut writers = Vec::new();
        for writer in 0..WRITERS {
            let db = db.clone();
            writers.push(tokio::spawn(async move {
                for batch in 0..BATCHES {
                    let spans: Vec<Span> = (0..SPANS_PER_BATCH)
                        .map(|n| span_in("t1", "a", &format!("trace-{writer}-{batch}-{n}")))
                        .collect();
                    db.put_spans(&spans).await.expect("spans should write");
                    db.recount_hot_spans().await.expect("recount should run");
                }
            }));
        }
        for writer in writers {
            writer.await.expect("writer should finish");
        }

        let expected = WRITERS * BATCHES * SPANS_PER_BATCH;
        let stats = stats_of(&db.namespace_stats(None).await.expect("stats"), "t1", "a");
        assert_eq!(stats.hot_spans, expected as i64);
        assert_eq!(
            db.count_namespace_spans("t1", "a").await.expect("count"),
            expected as u64
        );
    }

    #[tokio::test]
    async fn statistics_survive_a_reopen_and_reach_a_read_only_handle() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        writer
            .put_spans(&[span_in("t1", "a", "trace-1"), span_in("t1", "a", "trace-2")])
            .await
            .expect("spans should write");
        writer
            .delete_trace("t1", "a", "trace-2")
            .await
            .expect("trace should delete");
        writer.flush().await.expect("writer should flush");
        let written = writer.namespace_stats(None).await.expect("stats");
        assert_eq!(stats_of(&written, "t1", "a").hot_spans, 1);
        drop(writer);

        let reader = TraceLakeDb::open_read_only(Arc::clone(&store), "hot")
            .await
            .expect("reader should open");
        assert_eq!(reader.namespace_stats(None).await.expect("stats"), written);
        assert!(reader.namespace_stats_complete().await.expect("marker"));
        assert!(matches!(
            reader.recount_hot_spans().await,
            Err(IngestError::ReadOnly)
        ));
        drop(reader);

        let reopened = TraceLakeDb::open(store, "hot")
            .await
            .expect("writer should reopen");
        assert_eq!(
            reopened.namespace_stats(None).await.expect("stats"),
            written
        );
    }

    #[tokio::test]
    async fn a_store_without_statistics_is_counted_when_a_writer_opens_it() {
        // A hot store as an older version left it: data keys, no statistics.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = Db::builder("hot", Arc::clone(&store))
            .build()
            .await
            .expect("raw store should open");
        for trace_id in ["trace-1", "trace-2"] {
            let span = span_in("t1", "old", trace_id);
            old.put(
                encode_span_storage_key(&span).expect("key should encode"),
                serde_json::to_vec(&span).expect("span should serialize"),
            )
            .await
            .expect("span should write");
        }
        old.put(
            encode_record_key("t1", "records-only", "notes", "r-1").expect("key should encode"),
            b"{}",
        )
        .await
        .expect("record should write");
        old.close().await.expect("raw store should close");

        let reader = TraceLakeDb::open_read_only(Arc::clone(&store), "hot")
            .await
            .expect("reader should open");
        assert!(!reader.namespace_stats_complete().await.expect("marker"));
        assert!(
            reader
                .namespace_stats(None)
                .await
                .expect("stats")
                .is_empty()
        );
        assert_eq!(
            reader
                .count_namespace_spans("t1", "old")
                .await
                .expect("count"),
            2
        );
        drop(reader);

        let db = TraceLakeDb::open(store, "hot")
            .await
            .expect("writer should open");
        assert!(db.namespace_stats_complete().await.expect("marker"));
        let stats = db.namespace_stats(None).await.expect("stats");
        let counted = NamespaceStats {
            hot_spans: 2,
            last_write_ms: None,
            hot_span_ceiling: 2,
        };
        assert_eq!(stats_of(&stats, "t1", "old"), counted);
        assert_eq!(
            stats_of(&stats, "t1", "records-only"),
            NamespaceStats::default()
        );
        assert_eq!(stats.len(), 2);
    }

    #[tokio::test]
    async fn list_namespaces_works_on_a_read_only_handle() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        writer
            .put_spans(&[span_in("t1", "prod", "trace-1")])
            .await
            .expect("span should write");
        writer.flush().await.expect("writer should flush");
        drop(writer);

        let reader = TraceLakeDb::open_read_only(store, "hot")
            .await
            .expect("reader should open");
        let listed = reader.list_namespaces(None).await.expect("list");

        assert_eq!(listed, pairs(&[("t1", "prod")]));
    }

    #[tokio::test]
    async fn span_and_record_scans_never_cross_into_each_other() {
        use tracelake_core::{FieldType, Record, TableSchema};

        let db = TraceLakeDb::open_in_memory("/test-span-record-isolation")
            .await
            .expect("db should open");

        let span = get_example_span();
        let schema = TableSchema::builder("notes")
            .field("id", FieldType::String)
            .field("body", FieldType::String)
            .primary_key("id")
            .build()
            .unwrap();
        let record = Record::new()
            .set("id", serde_json::json!("record-1"))
            .set("body", serde_json::json!("hello"));

        db.put_spans(std::slice::from_ref(&span))
            .await
            .expect("span should write");
        db.put_records(
            "tenantid-1",
            "default",
            &schema,
            std::slice::from_ref(&record),
        )
        .await
        .expect("record should write");

        let spans = db.scan_all_spans().await.expect("spans should scan");
        assert_eq!(spans, vec![span]);

        let records = db.scan_all_records().await.expect("records should scan");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].table, "notes");
        assert_eq!(records[0].record, record);
    }

    #[tokio::test]
    #[ignore = "writes 100K spans; run manually for ingest scale check"]
    async fn writes_and_reads_100k_spans_grouped_by_traces() {
        const TRACE_COUNT: usize = 100;
        const SPANS_PER_TRACE: usize = 1_000;
        const SPAN_COUNT: usize = TRACE_COUNT * SPANS_PER_TRACE;

        let db = TraceLakeDb::open_in_memory("/test-100k-spans")
            .await
            .expect("db should open");

        let mut base = get_example_span();
        base.input = Some(json!({
            "prompt": "The user asks the support agent to explain the refund policy \
                       for order 8837 and escalate a duplicate charge. "
                .repeat(4)
        }));
        base.output = Some(json!({
            "text": "The agent explains that refunds post within five business days \
                     and opens a dispute for the duplicate charge. "
                .repeat(4)
        }));

        let mut spans = Vec::with_capacity(SPAN_COUNT);

        let generate_started = Instant::now();
        for trace_num in 0..TRACE_COUNT {
            for span_num in 0..SPANS_PER_TRACE {
                let mut span = base.clone();
                span.trace_id = format!("trace-{trace_num:03}");
                span.span_id = format!("span-{span_num:04}");
                span.start_time = base.start_time
                    + chrono::Duration::nanoseconds(
                        (trace_num * SPANS_PER_TRACE + span_num) as i64,
                    );
                spans.push(span);
            }
        }
        let generate_elapsed = generate_started.elapsed();

        // Measure each ingest phase separately so no single total hides the
        // bottleneck: key encoding, serialization, SlateDB put(), and the
        // scan_prefix() readback below.
        let encode_started = Instant::now();
        let keys: Vec<Vec<u8>> = spans
            .iter()
            .map(|span| encode_span_storage_key(span).expect("key should encode"))
            .collect();
        let encode_elapsed = encode_started.elapsed();

        let serialize_started = Instant::now();
        let values: Vec<Vec<u8>> = spans
            .iter()
            .map(|span| serde_json::to_vec(span).expect("span should serialize"))
            .collect();
        let serialize_elapsed = serialize_started.elapsed();

        let value_bytes: usize = values.iter().map(|value| value.len()).sum();
        assert_eq!(keys.len(), values.len());
        drop((keys, values));

        // Written through put_spans so the hot mirror sees the spans; the
        // timing therefore includes encoding and serializing once more.
        let write_started = Instant::now();
        db.put_spans(&spans).await.expect("100k spans should write");
        drop(spans);
        let write_elapsed = write_started.elapsed();

        let read_started = Instant::now();
        let trace_spans = db
            .get_trace_spans("tenantid-1", "default", "trace-042")
            .await
            .expect("trace spans should read");
        let read_elapsed = read_started.elapsed();

        let encode_rate = SPAN_COUNT as f64 / encode_elapsed.as_secs_f64();
        let serialize_rate = SPAN_COUNT as f64 / serialize_elapsed.as_secs_f64();
        let write_rate = SPAN_COUNT as f64 / write_elapsed.as_secs_f64();

        println!(
            "100K ingest check: {TRACE_COUNT} traces x {SPANS_PER_TRACE} spans, \
             ~{} B/span value, one WriteBatch, in-memory object store",
            value_bytes / SPAN_COUNT
        );
        println!(
            "generate={generate_elapsed:?} encode={encode_elapsed:?} ({encode_rate:.0} keys/s) \
             serialize={serialize_elapsed:?} ({serialize_rate:.0} spans/s) \
             write={write_elapsed:?} ({write_rate:.0} puts/s) \
             read_1k_trace={read_elapsed:?}"
        );

        assert_eq!(trace_spans.len(), SPANS_PER_TRACE);

        for (index, span) in trace_spans.iter().enumerate() {
            assert_eq!(span.trace_id, "trace-042");
            assert_eq!(span.span_id, format!("span-{index:04}"));
        }

        // Every trace must read back with an exact span count: 100 x 1000 = 100K.
        for trace_num in 0..TRACE_COUNT {
            let trace_id = format!("trace-{trace_num:03}");
            let trace_all = db
                .get_trace_spans("tenantid-1", "default", &trace_id)
                .await
                .expect("trace spans should read");
            assert_eq!(
                trace_all.len(),
                SPANS_PER_TRACE,
                "trace {trace_id} should hold exactly {SPANS_PER_TRACE} spans"
            );
        }
    }
}

use crate::compactor::CompactError;
use serde::de::DeserializeOwned;
use slatedb::object_store::{ObjectStore, path::Path};
use std::collections::{HashMap, hash_map::DefaultHasher};
use std::fs;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use tracelake_core::{
    SegmentTier, Span, TRACE_PACK_HEADER_LEN, TracePackError, TracePackHeader,
    decode_trace_block_as, decode_trace_pack_header, find_trace_block,
};

/// Default byte budget of the decoded trace-pack metadata cache.
const DEFAULT_METADATA_CACHE_BYTES: usize = 32 * 1024 * 1024;
/// Environment variable that overrides [`DEFAULT_METADATA_CACHE_BYTES`].
const METADATA_CACHE_BYTES_ENV: &str = "TRACELAKE_PACK_METADATA_CACHE_BYTES";
/// Fixed map-entry and header accounting for one cached pack.
const METADATA_ENTRY_OVERHEAD_BYTES: usize = 64;

struct PackMetadata {
    size: u64,
    header: TracePackHeader,
    directory: Vec<u8>,
}

struct MetadataSlot {
    value: Arc<PackMetadata>,
    bytes: usize,
    last_used: u64,
}

#[derive(Default)]
struct MetadataCacheState {
    slots: HashMap<String, MetadataSlot>,
    used_bytes: usize,
    clock: u64,
}

/// A byte-bounded, least-recently-used cache of immutable pack metadata.
struct PackMetadataCache {
    budget: usize,
    state: Mutex<MetadataCacheState>,
}

impl PackMetadataCache {
    fn new(budget: usize) -> Self {
        Self {
            budget,
            state: Mutex::new(MetadataCacheState::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, MetadataCacheState> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn get(&self, path: &str) -> Option<Arc<PackMetadata>> {
        let mut state = self.lock();
        state.clock += 1;
        let now = state.clock;
        let slot = state.slots.get_mut(path)?;
        slot.last_used = now;
        Some(Arc::clone(&slot.value))
    }

    fn insert(&self, path: String, value: Arc<PackMetadata>) {
        let bytes = entry_bytes(&path, &value);
        let mut state = self.lock();
        if self.budget == 0 {
            state.slots.clear();
            state.used_bytes = 0;
            return;
        }
        state.clock += 1;
        let last_used = state.clock;
        if let Some(old) = state.slots.insert(
            path.clone(),
            MetadataSlot {
                value,
                bytes,
                last_used,
            },
        ) {
            state.used_bytes -= old.bytes;
        }
        state.used_bytes += bytes;
        while state.used_bytes > self.budget && state.slots.len() > 1 {
            evict_oldest(&mut state, &path);
        }
    }
}

fn entry_bytes(path: &str, metadata: &PackMetadata) -> usize {
    path.len()
        .saturating_add(metadata.directory.len())
        .saturating_add(METADATA_ENTRY_OVERHEAD_BYTES)
}

fn evict_oldest(state: &mut MetadataCacheState, newest: &str) {
    let oldest = state
        .slots
        .iter()
        .filter(|(path, _)| path.as_str() != newest)
        .min_by_key(|(_, slot)| slot.last_used)
        .map(|(path, _)| path.clone());
    if let Some(oldest) = oldest
        && let Some(evicted) = state.slots.remove(&oldest)
    {
        state.used_bytes -= evicted.bytes;
    }
}

fn metadata_cache_budget() -> usize {
    std::env::var(METADATA_CACHE_BYTES_ENV)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(DEFAULT_METADATA_CACHE_BYTES)
}

/// Reads traces back from segment trace packs on the object store.
///
/// A first lookup fetches three ranges: the header, the pack directory, and the one
/// block that holds the trace. Later lookups reuse the immutable pack metadata,
/// so they fetch only the block. It never reads the whole pack, so fetch cost
/// follows the trace size rather than the segment size.
///
/// When a cache directory is configured, blocks from hot and warm segments are
/// kept on local disk. Cold segments always read object storage, which is the
/// tiering boundary: local NVMe is a disposable cache for the tiers that are
/// still being queried.
#[derive(Clone)]
pub struct TracePackWriter {
    store: Arc<dyn ObjectStore>,
    cache: Option<PathBuf>,
    metadata: Arc<PackMetadataCache>,
}

impl TracePackWriter {
    /// Creates a reader over one object store.
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            cache: None,
            metadata: Arc::new(PackMetadataCache::new(metadata_cache_budget())),
        }
    }

    /// Keeps hot and warm segment blocks under `dir` on local disk.
    pub fn with_cache(mut self, dir: impl Into<PathBuf>) -> Self {
        self.cache = Some(dir.into());
        self
    }

    /// Reads one trace from a pack object, or `None` when the pack does not
    /// hold the trace. The segment is treated as hot.
    pub async fn read_trace(
        &self,
        pack_path: &str,
        trace_id: &str,
    ) -> Result<Option<Vec<Span>>, CompactError> {
        self.read_trace_tiered(pack_path, trace_id, SegmentTier::Hot)
            .await
    }

    /// Reads one trace, using the local cache when `tier` allows it.
    pub async fn read_trace_tiered(
        &self,
        pack_path: &str,
        trace_id: &str,
        tier: SegmentTier,
    ) -> Result<Option<Vec<Span>>, CompactError> {
        self.read_trace_tiered_as(pack_path, trace_id, tier).await
    }

    /// Like [`Self::read_trace_tiered`], but decodes each span into `T`, so a
    /// caller that needs a few fields does not build the rest; see
    /// [`tracelake_core::decode_trace_block_as`].
    pub async fn read_trace_tiered_as<T: DeserializeOwned>(
        &self,
        pack_path: &str,
        trace_id: &str,
        tier: SegmentTier,
    ) -> Result<Option<Vec<T>>, CompactError> {
        let path = Path::from(pack_path);
        let metadata = self.pack_metadata(pack_path).await?;
        let size = metadata.size;
        let header = metadata.header;
        let Some(block) = find_trace_block(&metadata.directory, &header, trace_id)? else {
            return Ok(None);
        };

        let block_end = block.block_offset.checked_add(block.block_len).ok_or(
            TracePackError::BlockOutOfBounds {
                offset: block.block_offset,
                len: block.block_len,
                total: size as usize,
            },
        )?;
        if block_end > size {
            return Err((TracePackError::BlockOutOfBounds {
                offset: block.block_offset,
                len: block.block_len,
                total: size as usize,
            })
            .into());
        }

        let cache_file = tier
            .is_cached()
            .then(|| self.cache_file(pack_path, trace_id))
            .flatten();
        if let Some(cache_file) = &cache_file
            && let Ok(cached) = fs::read(cache_file)
        {
            match decode_trace_block_as(
                &cached,
                block.span_count,
                block.block_crc32,
                header.block_framed,
            ) {
                Ok(decoded) => return Ok(Some(decoded)),
                Err(_) => {
                    // A crash or an older non-atomic writer can leave a torn
                    // entry. It is disposable cache, never authoritative.
                    let _ = fs::remove_file(cache_file);
                }
            }
        }

        let bytes = self
            .store
            .get_range(&path, block.block_offset..block_end)
            .await?
            .to_vec();
        let decoded = decode_trace_block_as(
            &bytes,
            block.span_count,
            block.block_crc32,
            header.block_framed,
        )?;
        if let Some(cache_file) = cache_file {
            let _ = write_cache_atomically(&cache_file, &bytes);
        }
        Ok(Some(decoded))
    }

    /// Reads and validates the pack metadata, or reuses the cached copy.
    async fn pack_metadata(&self, pack_path: &str) -> Result<Arc<PackMetadata>, CompactError> {
        if let Some(metadata) = self.metadata.get(pack_path) {
            return Ok(metadata);
        }

        let path = Path::from(pack_path);
        let size = self.store.head(&path).await?.size;
        if size < (TRACE_PACK_HEADER_LEN + 4) as u64 {
            return Err((TracePackError::Truncated { len: size as usize }).into());
        }
        let header_bytes = self
            .store
            .get_range(&path, 0..TRACE_PACK_HEADER_LEN as u64)
            .await?;
        let header = decode_trace_pack_header(&header_bytes)?;
        self.check_directory_bounds(&header, size)?;
        let directory = self
            .store
            .get_range(&path, header.directory_offset as u64..size)
            .await?
            .to_vec();
        let metadata = Arc::new(PackMetadata {
            size,
            header,
            directory,
        });
        self.metadata
            .insert(pack_path.to_string(), Arc::clone(&metadata));
        Ok(metadata)
    }

    fn check_directory_bounds(
        &self,
        header: &TracePackHeader,
        size: u64,
    ) -> Result<(), CompactError> {
        let directory_end = header
            .directory_offset
            .checked_add(8 * header.trace_count)
            .ok_or(TracePackError::DirectoryOutOfBounds {
                offset: header.directory_offset as u64,
                count: header.trace_count as u64,
                total: size as usize,
            })?;
        if directory_end as u64 > size {
            return Err(TracePackError::DirectoryOutOfBounds {
                offset: header.directory_offset as u64,
                count: header.trace_count as u64,
                total: size as usize,
            }
            .into());
        }
        Ok(())
    }

    /// Local cache path for one trace block. The two hashes keep the file name
    /// short and path-safe; a collision only wastes a cache entry.
    fn cache_file(&self, pack_path: &str, trace_id: &str) -> Option<PathBuf> {
        let cache = self.cache.as_ref()?;
        Some(cache.join(format!(
            "{:016x}-{:016x}.block",
            stable_hash(pack_path),
            stable_hash(trace_id)
        )))
    }
}

/// Installs a cache entry by rename, so readers see either complete bytes or
/// no entry. Temporary files stay in the same directory to keep rename atomic.
fn write_cache_atomically(cache_file: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    static TEMP_FILES: AtomicU64 = AtomicU64::new(0);
    if let Some(parent) = cache_file.parent() {
        fs::create_dir_all(parent)?;
    }
    let sequence = TEMP_FILES.fetch_add(1, Ordering::Relaxed);
    let temp = cache_file.with_extension(format!("tmp-{}-{sequence:x}", std::process::id()));
    let result = fs::write(&temp, bytes).and_then(|()| fs::rename(&temp, cache_file));
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

fn stable_hash(text: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use slatedb::object_store::memory::InMemory;
    use tempfile::TempDir;
    use tracelake_core::{
        SpanStatus, SpanType, TRACE_PACK_HEADER_LEN, Trace, decode_trace_pack_header,
        encode_trace_pack,
    };

    fn trace() -> Trace {
        Trace {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            trace_id: "trace-1".to_string(),
            spans: vec![tracelake_core::Span {
                tenant_id: "tenant-1".to_string(),
                namespace: "default".to_string(),
                trace_id: "trace-1".to_string(),
                span_id: "span-1".to_string(),
                parent_span_id: None,
                span_type: SpanType::Llm,
                name: "completion".to_string(),
                start_time: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
                end_time: None,
                status: SpanStatus::Ok,
                attributes: json!({}),
                input: Some(json!({ "prompt": "hello" })),
                output: None,
                tokens: None,
                cost_usd: None,
                model: None,
                provider: None,
                error: None,
                tags: Vec::new(),
                scores: Vec::new(),
            }],
        }
    }

    fn test_metadata(directory_len: usize) -> Arc<PackMetadata> {
        Arc::new(PackMetadata {
            size: 1_024,
            header: TracePackHeader {
                trace_count: 1,
                span_count: 1,
                directory_offset: 32,
                block_framed: true,
            },
            directory: vec![0; directory_len],
        })
    }

    #[test]
    fn pack_metadata_cache_is_bounded_and_zero_disables_it() {
        let cache = PackMetadataCache::new(200);
        cache.insert("a".to_string(), test_metadata(35));
        cache.insert("b".to_string(), test_metadata(35));
        assert!(cache.get("a").is_some());
        cache.insert("c".to_string(), test_metadata(35));
        assert!(cache.get("b").is_none(), "b was used least recently");
        assert!(cache.get("a").is_some());
        assert!(cache.get("c").is_some());
        let state = cache.lock();
        assert_eq!(state.used_bytes, 200);
        assert_eq!(state.slots.len(), 2);
        drop(state);

        let disabled = PackMetadataCache::new(0);
        disabled.insert("a".to_string(), test_metadata(35));
        assert!(disabled.get("a").is_none());
        assert_eq!(disabled.lock().used_bytes, 0);
    }

    #[test]
    fn pack_metadata_cache_is_shared_by_writer_clones() {
        let writer = TracePackWriter::new(Arc::new(InMemory::new()));
        let cloned = writer.clone();
        let with_cache = writer.clone().with_cache("blocks");
        assert!(Arc::ptr_eq(&writer.metadata, &cloned.metadata));
        assert!(Arc::ptr_eq(&writer.metadata, &with_cache.metadata));
    }

    #[tokio::test]
    async fn missing_and_torn_packs_still_error_on_every_cache_miss() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = TracePackWriter::new(Arc::clone(&store));
        let pack_path = "segments/missing.tracepack";
        assert!(writer.read_trace(pack_path, "trace-1").await.is_err());
        assert!(writer.read_trace(pack_path, "trace-1").await.is_err());

        store
            .put(&Path::from(pack_path), b"torn".as_slice().into())
            .await
            .expect("torn pack should write");
        assert!(writer.read_trace(pack_path, "trace-1").await.is_err());
        assert!(writer.read_trace(pack_path, "trace-1").await.is_err());
    }

    #[tokio::test]
    async fn hot_blocks_are_cached_and_cold_blocks_bypass_the_cache() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let trace = trace();
        let bytes = encode_trace_pack(std::slice::from_ref(&trace)).expect("pack should encode");
        let pack_path = "segments/segment-000001.tracepack";
        store
            .put(&Path::from(pack_path), bytes.clone().into())
            .await
            .expect("pack should write");

        let dir = TempDir::new().expect("cache dir");
        let writer = TracePackWriter::new(Arc::clone(&store)).with_cache(dir.path());

        // The first hot read misses the cache and populates it.
        assert_eq!(
            writer
                .read_trace(pack_path, "trace-1")
                .await
                .expect("hot read")
                .expect("trace should exist")
                .len(),
            1
        );
        let cached: Vec<_> = std::fs::read_dir(dir.path())
            .expect("cache dir should list")
            .collect();
        assert_eq!(cached.len(), 1, "one block should be cached");

        // Corrupt the stored block but leave the header and directory valid.
        let header = decode_trace_pack_header(&bytes[..TRACE_PACK_HEADER_LEN])
            .expect("header should decode");
        let directory = &bytes[header.directory_offset..bytes.len() - 4];
        let block = find_trace_block(directory, &header, "trace-1")
            .expect("directory should read")
            .expect("block should exist");
        let mut corrupted = bytes.clone();
        corrupted[block.block_offset as usize] ^= 0xff;
        store
            .put(&Path::from(pack_path), corrupted.into())
            .await
            .expect("pack should update");

        // Hot reads still hit the cached block.
        assert_eq!(
            writer
                .read_trace(pack_path, "trace-1")
                .await
                .expect("cached read")
                .expect("trace should exist")
                .len(),
            1
        );
        // A cold segment never consults the cache, so the corruption surfaces.
        assert!(
            writer
                .read_trace_tiered(pack_path, "trace-1", SegmentTier::Cold)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_torn_cached_block_is_discarded_and_refetched() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let bytes = encode_trace_pack(std::slice::from_ref(&trace())).expect("pack should encode");
        let pack_path = "segments/segment-000001.tracepack";
        store
            .put(&Path::from(pack_path), bytes.into())
            .await
            .expect("pack should write");
        let dir = TempDir::new().expect("cache dir");
        let writer = TracePackWriter::new(Arc::clone(&store)).with_cache(dir.path());
        writer
            .read_trace(pack_path, "trace-1")
            .await
            .expect("initial read")
            .expect("trace exists");

        let cache_file = std::fs::read_dir(dir.path())
            .expect("cache directory lists")
            .map(|entry| entry.expect("cache entry").path())
            .find(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "block")
            })
            .expect("one cached block");
        std::fs::write(&cache_file, b"torn").expect("simulated torn cache write");

        let decoded = writer
            .read_trace(pack_path, "trace-1")
            .await
            .expect("valid remote block replaces torn cache")
            .expect("trace exists");
        assert_eq!(decoded, trace().spans);
        assert_ne!(
            std::fs::read(cache_file).expect("valid cache entry"),
            b"torn"
        );
    }
}

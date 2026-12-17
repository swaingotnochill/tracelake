use crate::compactor::CompactError;
use serde::de::DeserializeOwned;
use slatedb::object_store::{ObjectStore, path::Path};
use std::collections::hash_map::DefaultHasher;
use std::fs;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::Arc;
use tracelake_core::{
    SegmentTier, Span, TRACE_PACK_HEADER_LEN, TracePackError, decode_trace_block_as,
    decode_trace_pack_header, find_trace_block,
};

/// Reads traces back from segment trace packs on the object store.
///
/// A lookup fetches three ranges: the header, the pack directory, and the one
/// block that holds the trace. It never reads the whole pack, so fetch cost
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
}

impl TracePackWriter {
    /// Creates a reader over one object store.
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self { store, cache: None }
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
        let size = self.store.head(&path).await?.size;

        if size < (TRACE_PACK_HEADER_LEN + 4) as u64 {
            return Err((TracePackError::Truncated { len: size as usize }).into());
        }

        let header_bytes = self
            .store
            .get_range(&path, 0..TRACE_PACK_HEADER_LEN as u64)
            .await?;
        let header = decode_trace_pack_header(&header_bytes)?;

        let directory_end = header
            .directory_offset
            .checked_add(8 * header.trace_count)
            .ok_or(TracePackError::DirectoryOutOfBounds {
                offset: header.directory_offset as u64,
                count: header.trace_count as u64,
                total: size as usize,
            })?;
        if directory_end as u64 > size {
            return Err((TracePackError::DirectoryOutOfBounds {
                offset: header.directory_offset as u64,
                count: header.trace_count as u64,
                total: size as usize,
            })
            .into());
        }

        let directory = self
            .store
            .get_range(&path, header.directory_offset as u64..size)
            .await?;
        let Some(block) = find_trace_block(&directory, &header, trace_id)? else {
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

        let bytes = if tier.is_cached()
            && let Some(cache_file) = self.cache_file(pack_path, trace_id)
            && let Ok(cached) = fs::read(&cache_file)
        {
            cached
        } else {
            let bytes = self
                .store
                .get_range(&path, block.block_offset..block_end)
                .await?
                .to_vec();
            if tier.is_cached()
                && let Some(cache_file) = self.cache_file(pack_path, trace_id)
            {
                if let Some(parent) = cache_file.parent() {
                    let _ = fs::create_dir_all(parent);
                }
                let _ = fs::write(cache_file, &bytes);
            }
            bytes
        };

        Ok(Some(decode_trace_block_as(
            &bytes,
            block.span_count,
            block.block_crc32,
            header.block_framed,
        )?))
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
}

use crate::crc::checksum;
use crate::span::{Span, Trace};
use serde::de::DeserializeOwned;
use std::borrow::Cow;
use std::cmp::Ordering;
use thiserror::Error;

/// Format marker for version 3, which frames every trace block with a codec
/// byte and may store the block as Zstd. The trailing digits are the format
/// version; bump them when the layout changes incompatibly.
const MAGIC: [u8; 8] = *b"TRCPAK03";

/// Version 2 packs remain readable: their blocks are raw span JSON and their
/// header is one byte shorter.
const MAGIC_V2: [u8; 8] = *b"TRCPAK02";

/// Version 2 header length: magic (8) + trace_count (4) + span_count (8) +
/// directory offset (8).
const HEADER_LEN_V2: usize = 8 + 4 + 8 + 8;

/// Version 3 header length: the version 2 prefix plus one flags byte.
const HEADER_LEN: usize = HEADER_LEN_V2 + 1;

/// Header length, exported so a range reader can fetch exactly the header.
/// Reading this many bytes from a version 2 pack is safe because the version 2
/// minimum pack size exceeds it by more than one byte.
pub const TRACE_PACK_HEADER_LEN: usize = HEADER_LEN;

/// Footer length: crc32 (4) over every byte before the footer.
const FOOTER_LEN: usize = 4;

/// Header flag: trace blocks carry a codec byte and may be Zstd-compressed.
const COMPRESSED_BLOCKS: u8 = 1;

/// Block codec byte values.
const BLOCK_RAW: u8 = 0;
const BLOCK_ZSTD: u8 = 1;

/// Zstd level for block compression. Prompts and outputs repeat, so a low
/// level captures most of the win at little CPU cost.
const ZSTD_LEVEL: i32 = 3;

/// Blocks below this size are stored raw; framing overhead would dominate.
const MIN_COMPRESS_BYTES: usize = 256;

/// Hard ceiling on a decompressed block, so a corrupt length cannot ask for an
/// unbounded allocation.
const MAX_BLOCK_BYTES: usize = 1 << 30;

/// Small initial allocation for block rows. The directory count is untrusted;
/// decoding grows the vector only as rows are actually found.
const MAX_INITIAL_SPAN_CAPACITY: usize = 16;

/// Errors returned while encoding or reading a trace pack.
#[derive(Debug, Error)]
pub enum TracePackError {
    #[error("not a trace pack: bad magic")]
    BadMagic,

    #[error("trace pack truncated: {len} bytes")]
    Truncated { len: usize },

    #[error("trace pack checksum mismatch: expected {expected:#x}, found {found:#x}")]
    ChecksumMismatch { expected: u32, found: u32 },

    #[error("duplicate trace_id: {trace_id}")]
    DuplicateTraceId { trace_id: String },

    #[error("trace {trace_id} has no spans")]
    EmptyTrace { trace_id: String },

    #[error(
        "span {span_id} does not share the tenant, namespace, and trace id of trace {trace_id}"
    )]
    SpanTraceMismatch { trace_id: String, span_id: String },

    #[error("trace id is not valid utf-8")]
    InvalidTraceId,

    #[error("trace id is {len} bytes, longer than the u16 limit")]
    TraceIdTooLong { len: usize },

    #[error("directory offset {offset} with {count} entries exceeds pack length {total}")]
    DirectoryOutOfBounds {
        offset: u64,
        count: u64,
        total: usize,
    },

    #[error("trace block offset {offset} length {len} exceeds pack length {total}")]
    BlockOutOfBounds { offset: u64, len: u64, total: usize },

    #[error("trace block has {extra} trailing bytes")]
    TrailingBytes { extra: usize },

    #[error("trace block checksum mismatch: expected {expected:#x}, found {found:#x}")]
    BlockChecksumMismatch { expected: u32, found: u32 },

    #[error("trace block codec {codec} is not supported")]
    UnsupportedBlockCodec { codec: u8 },

    #[error("trace block decompressed length {len} exceeds the block limit")]
    BlockTooLarge { len: u32 },

    #[error("trace block compression failed: {0}")]
    Compression(#[from] std::io::Error),

    #[error("trace block declares {expected} spans but contains {found}")]
    SpanCountMismatch { expected: u32, found: usize },

    #[error("span decode failed: {0}")]
    SpanDecode(#[from] serde_json::Error),
}

/// Encodes traces into one trace pack. Traces are sorted by trace_id and every
/// span is stored as length-prefixed JSON in the order given; callers pass
/// spans in storage key order (start time, then span_id).
///
/// The layout is:
///
/// ```text
/// [header: magic, trace_count, span_count, directory_offset, flags]
/// [trace blocks: codec byte + either raw span JSON or a u32 length + Zstd]
/// [directory: u64 entry offsets (sorted by trace_id), then entries]
/// [footer: crc32 over all preceding bytes]
/// ```
///
/// Each block's checksum covers the codec byte and the stored payload, so a
/// reader can validate the block before decompressing it.
pub fn encode_trace_pack(traces: &[Trace]) -> Result<Vec<u8>, TracePackError> {
    let mut sorted: Vec<&Trace> = traces.iter().collect();
    sorted.sort_by(|a, b| a.trace_id.cmp(&b.trace_id));

    for pair in sorted.windows(2) {
        if pair[0].trace_id == pair[1].trace_id {
            return Err(TracePackError::DuplicateTraceId {
                trace_id: pair[0].trace_id.clone(),
            });
        }
    }

    let mut blocks: Vec<u8> = Vec::new();
    let mut entries: Vec<(String, u32, u64, u64, u32)> = Vec::with_capacity(sorted.len());
    let mut span_count: u64 = 0;

    for trace in &sorted {
        if trace.spans.is_empty() {
            return Err(TracePackError::EmptyTrace {
                trace_id: trace.trace_id.clone(),
            });
        }
        validate_trace_identity(trace)?;

        let block_start = blocks.len();
        let mut raw: Vec<u8> = Vec::new();
        for span in &trace.spans {
            let value = serde_json::to_vec(span)?;
            raw.extend_from_slice(&(value.len() as u32).to_le_bytes());
            raw.extend_from_slice(&value);
        }
        blocks.extend_from_slice(&encode_block(&raw)?);

        let block_len = blocks.len() - block_start;
        entries.push((
            trace.trace_id.clone(),
            trace.spans.len() as u32,
            (HEADER_LEN + block_start) as u64,
            block_len as u64,
            checksum(&blocks[block_start..]),
        ));
        span_count += trace.spans.len() as u64;
    }

    let entry_offsets_pos = (HEADER_LEN + blocks.len()) as u64;
    let entries_pos = entry_offsets_pos + 8 * entries.len() as u64;

    let mut entry_bytes: Vec<u8> = Vec::new();
    let mut entry_offsets: Vec<u64> = Vec::with_capacity(entries.len());

    for (trace_id, span_count, block_offset, block_len, block_crc32) in &entries {
        let trace_id_len =
            u16::try_from(trace_id.len()).map_err(|_| TracePackError::TraceIdTooLong {
                len: trace_id.len(),
            })?;
        entry_offsets.push(entries_pos + entry_bytes.len() as u64);
        entry_bytes.extend_from_slice(&trace_id_len.to_le_bytes());
        entry_bytes.extend_from_slice(trace_id.as_bytes());
        entry_bytes.extend_from_slice(&span_count.to_le_bytes());
        entry_bytes.extend_from_slice(&block_offset.to_le_bytes());
        entry_bytes.extend_from_slice(&block_len.to_le_bytes());
        entry_bytes.extend_from_slice(&block_crc32.to_le_bytes());
    }

    let mut pack =
        Vec::with_capacity(HEADER_LEN + blocks.len() + entry_bytes.len() + entries.len() * 8);
    pack.extend_from_slice(&MAGIC);
    pack.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    pack.extend_from_slice(&span_count.to_le_bytes());
    pack.extend_from_slice(&entry_offsets_pos.to_le_bytes());
    pack.push(COMPRESSED_BLOCKS);
    pack.extend_from_slice(&blocks);
    for offset in entry_offsets {
        pack.extend_from_slice(&offset.to_le_bytes());
    }
    pack.extend_from_slice(&entry_bytes);

    let checksum = checksum(&pack);
    pack.extend_from_slice(&checksum.to_le_bytes());

    Ok(pack)
}

/// Rejects spans whose storage identity disagrees with their enclosing trace.
fn validate_trace_identity(trace: &Trace) -> Result<(), TracePackError> {
    if let Some(span) = trace.spans.iter().find(|span| {
        span.tenant_id != trace.tenant_id
            || span.namespace != trace.namespace
            || span.trace_id != trace.trace_id
    }) {
        return Err(TracePackError::SpanTraceMismatch {
            trace_id: trace.trace_id.clone(),
            span_id: span.span_id.clone(),
        });
    }
    Ok(())
}

/// Frames one trace block: a codec byte followed by the payload. Compression
/// is used only when it actually makes the block smaller.
fn encode_block(raw: &[u8]) -> Result<Vec<u8>, TracePackError> {
    if raw.len() >= MIN_COMPRESS_BYTES
        && let Ok(compressed) = zstd::bulk::compress(raw, ZSTD_LEVEL)
        && compressed.len() + 5 < raw.len()
    {
        let mut block = Vec::with_capacity(compressed.len() + 5);
        block.push(BLOCK_ZSTD);
        block.extend_from_slice(&(raw.len() as u32).to_le_bytes());
        block.extend_from_slice(&compressed);
        return Ok(block);
    }

    let mut block = Vec::with_capacity(raw.len() + 1);
    block.push(BLOCK_RAW);
    block.extend_from_slice(raw);
    Ok(block)
}

/// A decoded, read-only view over trace pack bytes.
///
/// The pack is validated up front (magic, checksum, directory bounds); trace
/// lookups binary-search the directory and decode only the requested block.
#[derive(Debug, Clone, Copy)]
pub struct TracePack<'a> {
    bytes: &'a [u8],
    header: TracePackHeader,
    directory: &'a [u8],
}

/// Fixed part of a trace pack header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TracePackHeader {
    pub trace_count: usize,
    pub span_count: u64,
    pub directory_offset: usize,
    /// Version 3 packs frame each block with a codec byte. Version 2 packs do
    /// not.
    pub block_framed: bool,
}

/// One trace's location inside a pack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TraceBlockRef {
    pub span_count: u32,
    pub block_offset: u64,
    pub block_len: u64,
    pub block_crc32: u32,
}

/// Decodes the header without reading the rest of the pack. A range reader
/// fetches these bytes first, then the directory, then one block.
pub fn decode_trace_pack_header(bytes: &[u8]) -> Result<TracePackHeader, TracePackError> {
    if bytes.len() < MAGIC.len() {
        return Err(TracePackError::Truncated { len: bytes.len() });
    }

    let block_framed = if bytes[..MAGIC.len()] == MAGIC {
        if bytes.len() < HEADER_LEN {
            return Err(TracePackError::Truncated { len: bytes.len() });
        }
        // Version 3 always frames blocks; the flag records the framing for
        // future codec changes.
        let flags = bytes[HEADER_LEN_V2];
        flags & COMPRESSED_BLOCKS == COMPRESSED_BLOCKS
    } else if bytes[..MAGIC.len()] == MAGIC_V2 {
        false
    } else {
        return Err(TracePackError::BadMagic);
    };

    Ok(TracePackHeader {
        trace_count: read_u32(bytes, MAGIC.len())? as usize,
        span_count: read_u64(bytes, MAGIC.len() + 4)?,
        directory_offset: read_u64(bytes, MAGIC.len() + 12)? as usize,
        block_framed,
    })
}

/// Decodes and validates a trace pack from its bytes.
pub fn decode_trace_pack(bytes: &[u8]) -> Result<TracePack<'_>, TracePackError> {
    if bytes.len() < HEADER_LEN_V2 + FOOTER_LEN {
        return Err(TracePackError::Truncated { len: bytes.len() });
    }

    let checksum_pos = bytes.len() - FOOTER_LEN;
    let expected = read_u32(bytes, checksum_pos)?;
    let found = checksum(&bytes[..checksum_pos]);
    if expected != found {
        return Err(TracePackError::ChecksumMismatch { expected, found });
    }

    let header = decode_trace_pack_header(bytes)?;
    let directory_end = header
        .directory_offset
        .checked_add(8 * header.trace_count)
        .ok_or(TracePackError::DirectoryOutOfBounds {
            offset: header.directory_offset as u64,
            count: header.trace_count as u64,
            total: bytes.len(),
        })?;
    if directory_end > checksum_pos {
        return Err(TracePackError::DirectoryOutOfBounds {
            offset: header.directory_offset as u64,
            count: header.trace_count as u64,
            total: bytes.len(),
        });
    }

    Ok(TracePack {
        bytes,
        header,
        directory: &bytes[header.directory_offset..checksum_pos],
    })
}

/// Finds one trace in a pack directory. `directory` starts at the pack's
/// directory offset, which is what a range reader fetches after the header.
pub fn find_trace_block(
    directory: &[u8],
    header: &TracePackHeader,
    trace_id: &str,
) -> Result<Option<TraceBlockRef>, TracePackError> {
    if directory.len() < 8 * header.trace_count {
        return Err(TracePackError::Truncated {
            len: directory.len(),
        });
    }

    let mut low = 0;
    let mut high = header.trace_count;

    while low < high {
        let mid = low + (high - low) / 2;
        let (entry_id, block) = entry_in_directory(directory, header, mid)?;

        match entry_id.as_bytes().cmp(trace_id.as_bytes()) {
            Ordering::Equal => return Ok(Some(block)),
            Ordering::Less => low = mid + 1,
            Ordering::Greater => high = mid,
        }
    }

    Ok(None)
}

/// Decodes one trace block and verifies its checksum. A version 3 block starts
/// with a codec byte; a version 2 block is raw span JSON.
pub fn decode_trace_block(
    block: &[u8],
    span_count: u32,
    block_crc32: u32,
    block_framed: bool,
) -> Result<Vec<Span>, TracePackError> {
    decode_trace_block_as(block, span_count, block_crc32, block_framed)
}

/// Decodes one trace block into any type that deserializes from a span's
/// JSON, verifying the checksum first. A type that names only some of
/// [`Span`]'s fields reads those and skips the rest without building them,
/// which is what a caller that needs a few small fields of every span wants.
pub fn decode_trace_block_as<T: DeserializeOwned>(
    block: &[u8],
    span_count: u32,
    block_crc32: u32,
    block_framed: bool,
) -> Result<Vec<T>, TracePackError> {
    let found = checksum(block);
    if found != block_crc32 {
        return Err(TracePackError::BlockChecksumMismatch {
            expected: block_crc32,
            found,
        });
    }

    let payload = if block_framed {
        decode_block_payload(block)?
    } else {
        Cow::Borrowed(block)
    };

    let initial_capacity = (span_count as usize)
        .min(payload.len() / 5)
        .min(MAX_INITIAL_SPAN_CAPACITY);
    let mut spans = Vec::with_capacity(initial_capacity);
    let mut pos = 0;

    while pos < payload.len() {
        let span_len = read_u32(&payload, pos)? as usize;
        let value_start = pos + 4;
        let value_end = value_start
            .checked_add(span_len)
            .ok_or(TracePackError::Truncated { len: payload.len() })?;
        let value = payload
            .get(value_start..value_end)
            .ok_or(TracePackError::Truncated { len: payload.len() })?;
        spans.push(serde_json::from_slice(value)?);
        pos = value_end;
    }

    if pos != payload.len() {
        return Err(TracePackError::TrailingBytes {
            extra: payload.len() - pos,
        });
    }
    if spans.len() != span_count as usize {
        return Err(TracePackError::SpanCountMismatch {
            expected: span_count,
            found: spans.len(),
        });
    }

    Ok(spans)
}

/// Unwraps a version 3 block's codec byte into raw span bytes.
fn decode_block_payload(block: &[u8]) -> Result<Cow<'_, [u8]>, TracePackError> {
    let Some((&codec, rest)) = block.split_first() else {
        return Err(TracePackError::Truncated { len: block.len() });
    };

    match codec {
        BLOCK_RAW => Ok(Cow::Borrowed(rest)),
        BLOCK_ZSTD => {
            let raw_len = read_u32(rest, 0)?;
            if raw_len as usize > MAX_BLOCK_BYTES {
                return Err(TracePackError::BlockTooLarge { len: raw_len });
            }
            let compressed = rest
                .get(4..)
                .ok_or(TracePackError::Truncated { len: rest.len() })?;
            let raw = zstd::bulk::decompress(compressed, raw_len as usize)?;
            Ok(Cow::Owned(raw))
        }
        other => Err(TracePackError::UnsupportedBlockCodec { codec: other }),
    }
}

impl TracePack<'_> {
    /// Number of traces in the pack.
    pub fn trace_count(&self) -> usize {
        self.header.trace_count
    }

    /// Total number of spans across all traces in the pack.
    pub fn span_count(&self) -> u64 {
        self.header.span_count
    }

    /// Every trace_id in the pack, sorted.
    pub fn trace_ids(&self) -> Result<Vec<String>, TracePackError> {
        let capacity = self.header.trace_count.min(self.directory.len() / 8);
        let mut ids = Vec::with_capacity(capacity);
        for index in 0..self.header.trace_count {
            let (trace_id, _) = entry_in_directory(self.directory, &self.header, index)?;
            ids.push(trace_id.to_string());
        }
        Ok(ids)
    }

    /// Returns the spans for one trace, or `None` when the pack does not hold
    /// it. Spans come back in the order they were encoded.
    pub fn read_trace(&self, trace_id: &str) -> Result<Option<Vec<Span>>, TracePackError> {
        self.read_trace_as(trace_id)
    }

    /// Like [`Self::read_trace`], but decodes each span into `T`; see
    /// [`decode_trace_block_as`].
    pub fn read_trace_as<T: DeserializeOwned>(
        &self,
        trace_id: &str,
    ) -> Result<Option<Vec<T>>, TracePackError> {
        let Some(block) = find_trace_block(self.directory, &self.header, trace_id)? else {
            return Ok(None);
        };

        let start = block.block_offset as usize;
        let end = start.checked_add(block.block_len as usize).ok_or(
            TracePackError::BlockOutOfBounds {
                offset: block.block_offset,
                len: block.block_len,
                total: self.bytes.len(),
            },
        )?;
        let bytes = self
            .bytes
            .get(start..end)
            .ok_or(TracePackError::BlockOutOfBounds {
                offset: block.block_offset,
                len: block.block_len,
                total: self.bytes.len(),
            })?;

        decode_trace_block_as(
            bytes,
            block.span_count,
            block.block_crc32,
            self.header.block_framed,
        )
        .map(Some)
    }
}

/// One directory entry, resolved to a pack-relative position.
fn entry_in_directory<'a>(
    directory: &'a [u8],
    header: &TracePackHeader,
    index: usize,
) -> Result<(&'a str, TraceBlockRef), TracePackError> {
    let offset = read_u64(directory, index * 8)? as usize;
    let position =
        offset
            .checked_sub(header.directory_offset)
            .ok_or(TracePackError::Truncated {
                len: directory.len(),
            })?;
    let entry = read_entry(directory, position)?;

    Ok((
        entry.trace_id,
        TraceBlockRef {
            span_count: entry.span_count,
            block_offset: entry.block_offset,
            block_len: entry.block_len,
            block_crc32: entry.block_crc32,
        },
    ))
}

/// One directory entry: where a trace's block lives.
#[derive(Debug)]
struct DirectoryEntry<'a> {
    trace_id: &'a str,
    span_count: u32,
    block_offset: u64,
    block_len: u64,
    block_crc32: u32,
}

fn read_entry(bytes: &[u8], pos: usize) -> Result<DirectoryEntry<'_>, TracePackError> {
    let id_len = read_u16(bytes, pos)? as usize;
    let id_start = pos + 2;
    let id_end = id_start
        .checked_add(id_len)
        .ok_or(TracePackError::Truncated { len: bytes.len() })?;
    let id_bytes = bytes
        .get(id_start..id_end)
        .ok_or(TracePackError::Truncated { len: bytes.len() })?;
    let trace_id = std::str::from_utf8(id_bytes).map_err(|_| TracePackError::InvalidTraceId)?;

    Ok(DirectoryEntry {
        trace_id,
        span_count: read_u32(bytes, id_end)?,
        block_offset: read_u64(bytes, id_end + 4)?,
        block_len: read_u64(bytes, id_end + 12)?,
        block_crc32: read_u32(bytes, id_end + 20)?,
    })
}

fn read_u16(bytes: &[u8], pos: usize) -> Result<u16, TracePackError> {
    let raw = read_array::<2>(bytes, pos)?;
    Ok(u16::from_le_bytes(raw))
}

fn read_u32(bytes: &[u8], pos: usize) -> Result<u32, TracePackError> {
    let raw = read_array::<4>(bytes, pos)?;
    Ok(u32::from_le_bytes(raw))
}

fn read_u64(bytes: &[u8], pos: usize) -> Result<u64, TracePackError> {
    let raw = read_array::<8>(bytes, pos)?;
    Ok(u64::from_le_bytes(raw))
}

fn read_array<const N: usize>(bytes: &[u8], pos: usize) -> Result<[u8; N], TracePackError> {
    let end = pos
        .checked_add(N)
        .ok_or(TracePackError::Truncated { len: bytes.len() })?;
    let slice = bytes
        .get(pos..end)
        .ok_or(TracePackError::Truncated { len: bytes.len() })?;

    let mut raw = [0u8; N];
    raw.copy_from_slice(slice);
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::span::{EvalScore, SpanStatus, SpanType, TokenUsage};
    use chrono::{TimeZone, Utc};
    use serde_json::{Value, json};

    fn sample_span(trace_id: &str, span_id: &str, seconds: u32) -> Span {
        Span {
            tenant_id: "tenantid-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: format!("span-{span_id}"),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, seconds).unwrap(),
            end_time: Some(
                Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, seconds + 1)
                    .unwrap(),
            ),
            status: SpanStatus::Ok,
            attributes: json!({ "case": "pack" }),
            input: Some(json!({ "prompt": format!("prompt-{span_id}") })),
            output: Some(json!({ "text": format!("output-{span_id}") })),
            tokens: Some(TokenUsage {
                prompt: 10,
                completion: 20,
                total: 30,
            }),
            cost_usd: Some(0.001),
            model: Some("gpt-4o".to_string()),
            provider: Some("openai".to_string()),
            error: None,
            tags: vec!["pack-test".to_string()],
            scores: vec![],
        }
    }

    fn sample_trace(trace_id: &str, span_ids: &[&str]) -> Trace {
        Trace {
            tenant_id: "tenantid-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            spans: span_ids
                .iter()
                .enumerate()
                .map(|(index, span_id)| {
                    sample_span(trace_id, span_id, span_ids.len() as u32 - index as u32)
                })
                .collect(),
        }
    }

    #[test]
    fn empty_pack_round_trips() {
        let bytes = encode_trace_pack(&[]).expect("empty pack should encode");
        let pack = decode_trace_pack(&bytes).expect("empty pack should decode");

        assert_eq!(pack.trace_count(), 0);
        assert_eq!(pack.span_count(), 0);
        assert_eq!(
            pack.trace_ids().expect("ids should read"),
            Vec::<String>::new()
        );
        assert_eq!(
            pack.read_trace("missing").expect("lookup should succeed"),
            None
        );
    }

    #[test]
    fn single_span_trace_round_trips_exactly() {
        let trace = sample_trace("trace-1", &["span-1"]);

        let bytes = encode_trace_pack(std::slice::from_ref(&trace)).expect("pack should encode");
        let pack = decode_trace_pack(&bytes).expect("pack should decode");

        assert_eq!(pack.trace_count(), 1);
        assert_eq!(pack.span_count(), 1);

        let spans = pack
            .read_trace("trace-1")
            .expect("lookup should succeed")
            .expect("trace should exist");

        assert_eq!(spans, trace.spans);
    }

    #[test]
    fn lookup_hits_binary_search_edges_and_misses() {
        let traces = vec![
            sample_trace("trace-000", &["a", "b"]),
            sample_trace("trace-042", &["c"]),
            sample_trace("trace-099", &["d", "e", "f"]),
        ];

        let bytes = encode_trace_pack(&traces).expect("pack should encode");
        let pack = decode_trace_pack(&bytes).expect("pack should decode");

        assert_eq!(
            pack.trace_ids().expect("ids should read"),
            vec!["trace-000", "trace-042", "trace-099"]
        );

        for trace in &traces {
            let spans = pack
                .read_trace(&trace.trace_id)
                .expect("lookup should succeed")
                .expect("trace should exist");
            assert_eq!(spans, trace.spans, "trace {} spans", trace.trace_id);
        }

        assert_eq!(
            pack.read_trace("trace-999").expect("lookup should succeed"),
            None
        );
        assert_eq!(
            pack.read_trace("trace-0").expect("lookup should succeed"),
            None
        );
    }

    #[test]
    fn float_fields_survive_a_pack_round_trip_bit_for_bit() {
        // Regression found by the pack round-trip property: serde_json's
        // default float parsing is best-effort, so `172.0 * 0.001` (one ULP
        // away from the nearest double to 0.172) came back as 0.172 until the
        // `float_roundtrip` feature was enabled.
        let value = 172.0f64 * 0.001;
        assert_ne!(value.to_bits(), 0.172f64.to_bits());

        let mut trace = sample_trace("trace-1", &["span-1"]);
        trace.spans[0].cost_usd = Some(value);
        trace.spans[0].scores = vec![EvalScore {
            name: "cost".to_string(),
            value,
        }];

        let bytes = encode_trace_pack(std::slice::from_ref(&trace)).expect("pack should encode");
        let pack = decode_trace_pack(&bytes).expect("pack should decode");
        let spans = pack
            .read_trace("trace-1")
            .expect("lookup should succeed")
            .expect("trace should exist");

        assert_eq!(spans[0].cost_usd.map(f64::to_bits), Some(value.to_bits()));
        assert_eq!(spans[0].scores[0].value.to_bits(), value.to_bits());
    }

    #[test]
    fn duplicate_trace_ids_are_rejected() {
        let traces = vec![
            sample_trace("trace-1", &["a"]),
            sample_trace("trace-1", &["b"]),
        ];

        let error = encode_trace_pack(&traces).expect_err("duplicate ids should fail");

        assert!(matches!(
            error,
            TracePackError::DuplicateTraceId { ref trace_id } if trace_id == "trace-1"
        ));
    }

    #[test]
    fn empty_trace_is_rejected() {
        let traces = vec![Trace {
            tenant_id: "tenantid-1".to_string(),
            namespace: "default".to_string(),
            trace_id: "trace-1".to_string(),
            spans: Vec::new(),
        }];

        let error = encode_trace_pack(&traces).expect_err("empty trace should fail");

        assert!(matches!(error, TracePackError::EmptyTrace { .. }));
    }

    #[test]
    fn mismatched_span_identity_is_rejected() {
        for field in 0..3 {
            let mut trace = sample_trace("trace-1", &["span-1"]);
            match field {
                0 => trace.spans[0].tenant_id = "other-tenant".to_string(),
                1 => trace.spans[0].namespace = "other-namespace".to_string(),
                _ => trace.spans[0].trace_id = "other-trace".to_string(),
            }

            let error = encode_trace_pack(std::slice::from_ref(&trace))
                .expect_err("mismatched span identity should fail");
            assert!(matches!(
                error,
                TracePackError::SpanTraceMismatch { span_id, .. } if span_id == "span-1"
            ));
        }
    }

    #[test]
    fn forged_span_counts_are_rejected_after_checksum_validation() {
        let empty = [BLOCK_RAW];
        let error = decode_trace_block_as::<Value>(&empty, u32::MAX, checksum(&empty), true)
            .expect_err("an empty block cannot contain u32::MAX rows");
        assert!(matches!(
            error,
            TracePackError::SpanCountMismatch {
                expected: u32::MAX,
                found: 0
            }
        ));

        let mut one_row = vec![BLOCK_RAW];
        one_row.extend_from_slice(&(4u32).to_le_bytes());
        one_row.extend_from_slice(b"null");
        let error = decode_trace_block_as::<Value>(&one_row, 2, checksum(&one_row), true)
            .expect_err("one row cannot satisfy a count of two");
        assert!(matches!(
            error,
            TracePackError::SpanCountMismatch {
                expected: 2,
                found: 1
            }
        ));
    }

    #[test]
    fn a_corrupted_block_is_reported_when_the_footer_is_restamped() {
        let traces = vec![sample_trace("trace-1", &["a", "b"])];
        let mut bytes = encode_trace_pack(&traces).expect("pack should encode");

        bytes[HEADER_LEN + 5] ^= 0xff;
        let checksum_pos = bytes.len() - FOOTER_LEN;
        let checksum = checksum(&bytes[..checksum_pos]);
        bytes[checksum_pos..].copy_from_slice(&checksum.to_le_bytes());

        let pack = decode_trace_pack(&bytes).expect("restamped footer validates");
        assert!(matches!(
            pack.read_trace("trace-1"),
            Err(TracePackError::BlockChecksumMismatch { .. })
        ));
    }

    #[test]
    fn corrupted_payload_fails_checksum() {
        let traces = vec![sample_trace("trace-1", &["a", "b", "c", "d"])];
        let mut bytes = encode_trace_pack(&traces).expect("pack should encode");

        let middle = bytes.len() / 2;
        bytes[middle] ^= 0xff;

        let error = decode_trace_pack(&bytes).expect_err("corrupted pack should fail");

        assert!(matches!(error, TracePackError::ChecksumMismatch { .. }));
    }

    #[test]
    fn truncated_pack_is_rejected() {
        let traces = vec![sample_trace("trace-1", &["a", "b"])];
        let bytes = encode_trace_pack(&traces).expect("pack should encode");

        let cut = decode_trace_pack(&bytes[..bytes.len() - 10])
            .expect_err("pack with the footer cut off should fail");
        assert!(matches!(cut, TracePackError::ChecksumMismatch { .. }));

        let tiny =
            decode_trace_pack(&bytes[..10]).expect_err("pack shorter than a header should fail");
        assert!(matches!(tiny, TracePackError::Truncated { .. }));
    }

    #[test]
    fn repeated_payloads_compress_and_round_trip() {
        let mut trace = sample_trace("trace-compressed", &["a"]);
        trace.spans[0].output = Some(json!({
            "text": "the same long model output ".repeat(4096),
        }));
        let raw_len = serde_json::to_vec(&trace.spans[0]).unwrap().len();

        let bytes = encode_trace_pack(std::slice::from_ref(&trace)).expect("pack should encode");
        let pack = decode_trace_pack(&bytes).expect("pack should decode");

        assert_eq!(
            pack.read_trace("trace-compressed")
                .expect("lookup should succeed")
                .expect("trace should exist"),
            trace.spans
        );
        assert!(
            bytes.len() < raw_len,
            "compressed pack {} should be smaller than raw span {}",
            bytes.len(),
            raw_len
        );
        assert!(pack.header.block_framed);
    }

    #[test]
    fn a_version_2_pack_still_decodes() {
        let trace = sample_trace("trace-v2", &["a", "b"]);
        let mut block = Vec::new();
        for span in &trace.spans {
            let value = serde_json::to_vec(span).expect("span should encode");
            block.extend_from_slice(&(value.len() as u32).to_le_bytes());
            block.extend_from_slice(&value);
        }

        let entry_offsets_pos = HEADER_LEN_V2 + block.len();
        let entries_pos = entry_offsets_pos + 8;
        let mut pack = Vec::new();
        pack.extend_from_slice(&MAGIC_V2);
        pack.extend_from_slice(&1u32.to_le_bytes());
        pack.extend_from_slice(&(trace.spans.len() as u64).to_le_bytes());
        pack.extend_from_slice(&(entry_offsets_pos as u64).to_le_bytes());
        pack.extend_from_slice(&block);
        pack.extend_from_slice(&(entries_pos as u64).to_le_bytes());
        pack.extend_from_slice(&(trace.trace_id.len() as u16).to_le_bytes());
        pack.extend_from_slice(trace.trace_id.as_bytes());
        pack.extend_from_slice(&(trace.spans.len() as u32).to_le_bytes());
        pack.extend_from_slice(&(HEADER_LEN_V2 as u64).to_le_bytes());
        pack.extend_from_slice(&(block.len() as u64).to_le_bytes());
        pack.extend_from_slice(&checksum(&block).to_le_bytes());

        let checksum = checksum(&pack);
        pack.extend_from_slice(&checksum.to_le_bytes());

        let header = decode_trace_pack_header(&pack[..TRACE_PACK_HEADER_LEN])
            .expect("version 2 header should decode");
        assert!(!header.block_framed);
        let decoded = decode_trace_pack(&pack).expect("version 2 pack should decode");
        assert_eq!(
            decoded
                .read_trace("trace-v2")
                .expect("lookup should succeed")
                .expect("trace should exist"),
            trace.spans
        );
    }
}

#[cfg(kani)]
mod verify {
    #[cfg(feature = "heavy-proofs")]
    use super::*;

    /// Builds the smallest valid pack by hand: one trace, one block of
    /// opaque payload bytes, one directory entry. No serde is involved, so
    /// this harness stays solver-friendly; span payloads are never parsed.
    /// Only the opt-in heavy decoder harness uses this builder.
    #[cfg(feature = "heavy-proofs")]
    fn minimal_pack(trace_id: &str, payload: &[u8]) -> Vec<u8> {
        let mut block = Vec::new();
        block.push(0);
        block.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        block.extend_from_slice(payload);
        let block_len = block.len();
        let entry_offsets_pos = HEADER_LEN + block_len;
        let entries_pos = entry_offsets_pos + 8;

        let mut pack = Vec::new();
        pack.extend_from_slice(&MAGIC);
        pack.extend_from_slice(&1u32.to_le_bytes());
        pack.extend_from_slice(&1u64.to_le_bytes());
        pack.extend_from_slice(&(entry_offsets_pos as u64).to_le_bytes());
        pack.push(COMPRESSED_BLOCKS);
        pack.extend_from_slice(&block);
        pack.extend_from_slice(&(entries_pos as u64).to_le_bytes());
        pack.extend_from_slice(&(trace_id.len() as u16).to_le_bytes());
        pack.extend_from_slice(trace_id.as_bytes());
        pack.extend_from_slice(&1u32.to_le_bytes());
        pack.extend_from_slice(&(HEADER_LEN as u64).to_le_bytes());
        pack.extend_from_slice(&(block_len as u64).to_le_bytes());
        pack.extend_from_slice(&checksum(&block).to_le_bytes());

        let checksum = checksum(&pack);
        pack.extend_from_slice(&checksum.to_le_bytes());
        pack
    }

    /// Proves the decoder and directory walk are total under adversarial
    /// input: any single-byte corruption of a valid pack - with the footer
    /// checksum restamped so the corrupted bytes reach the parser - either
    /// returns an error or walks the directory without panicking.
    /// Heavy: opt in with `--features heavy-proofs` (see docs/verification.md).
    #[cfg(feature = "heavy-proofs")]
    #[kani::proof]
    #[kani::unwind(96)]
    fn restamped_corruptions_never_panic_in_decode_or_directory() {
        let mut pack = minimal_pack("a", &[0xde, 0xad, 0xbe, 0xef]);

        let index: usize = kani::any();
        kani::assume(index < pack.len());
        // The corrupted byte stays ASCII: std's UTF-8 validator is a trusted
        // boundary, and every field we own (magic, counts, offsets, id
        // lengths) is byte arithmetic that ASCII already exercises fully.
        let byte: u8 = kani::any();
        kani::assume(byte.is_ascii());
        pack[index] = byte;

        let body_len = pack.len() - FOOTER_LEN;
        let checksum = checksum(&pack[..body_len]);
        pack[body_len..].copy_from_slice(&checksum.to_le_bytes());

        if let Ok(parsed) = decode_trace_pack(&pack) {
            let _ = parsed.trace_ids();
        }
    }
}

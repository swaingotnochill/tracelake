//! One span's full input and output, for `GET .../spans/{span_id}/payload`.
//!
//! Search results carry short previews only. This reads the one span a caller
//! asks for: the hot store first, then compacted segments newest first,
//! through each segment's bloom filter. The trace's stored spans are scanned
//! for their id only; the requested span alone is decoded, and its payload
//! stays raw JSON text that is never parsed into a value tree.

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tracelake_compact::read_manifest;
use tracelake_core::{BloomFilter, SegmentEntry, SegmentFileKind, SegmentManifest, trace_prefix};
use tracelake_ingest::HotNamespace;

use crate::trace_fetch::{QueryError, TraceLakeReader};

/// The full payload of one span.
#[derive(Debug, Serialize)]
pub struct SpanPayload {
    /// Trace the span belongs to.
    pub trace_id: String,
    /// The span.
    pub span_id: String,
    /// The span input as stored, or `null`.
    pub input: Option<Box<RawValue>>,
    /// The span output as stored, or `null`.
    pub output: Option<Box<RawValue>>,
}

/// The fields of a stored span a payload lookup reads. The payloads stay raw
/// JSON text; every other field is skipped.
#[derive(Debug, Deserialize)]
struct PayloadProbe {
    span_id: String,
    #[serde(default)]
    input: Option<Box<RawValue>>,
    #[serde(default)]
    output: Option<Box<RawValue>>,
}

impl TraceLakeReader {
    /// Reads one span's full input and output. `None` when no layer holds
    /// the span or the trace is deleted. The newest copy wins, as in
    /// [`TraceLakeReader::get_trace`]. A read that compaction overtakes
    /// starts over, as [`TraceLakeReader::read_beside_compaction`] describes.
    pub async fn get_span_payload(
        &self,
        tenant_id: &str,
        namespace: &str,
        trace_id: &str,
        span_id: &str,
    ) -> Result<Option<SpanPayload>, QueryError> {
        trace_prefix(tenant_id, namespace, trace_id)?;
        self.read_beside_compaction(
            || async move {
                let hot = self.db.hot_namespace(tenant_id, namespace).await?;
                let manifest =
                    read_manifest(&self.store, &self.base_path, tenant_id, namespace).await?;
                Ok((hot, manifest))
            },
            |(hot, manifest)| async move {
                self.span_payload_of(trace_id, span_id, &hot, manifest)
                    .await
            },
        )
        .await
    }

    /// The span's payload from the hot snapshot, or else from the segments
    /// of the manifest read after it, newest first.
    async fn span_payload_of(
        &self,
        trace_id: &str,
        span_id: &str,
        hot: &HotNamespace,
        manifest: Option<SegmentManifest>,
    ) -> Result<Option<SpanPayload>, QueryError> {
        let deleted = manifest.as_ref().is_some_and(|manifest| {
            manifest
                .deleted
                .iter()
                .any(|tombstone| tombstone.id == trace_id)
        }) || hot
            .tombstones
            .iter()
            .any(|tombstone| tombstone.id == trace_id);
        if deleted {
            return Ok(None);
        }
        if let Some(trace) = hot.trace(trace_id)
            && let Some(probe) = newest_copy(trace.raw.iter().map(AsRef::as_ref), span_id)?
        {
            return Ok(Some(probe.into_payload(trace_id)));
        }
        let segments = manifest
            .map(|manifest| manifest.segments)
            .unwrap_or_default();
        for entry in segments.iter().rev() {
            if let Some(probe) = self.segment_payload(entry, trace_id, span_id).await? {
                return Ok(Some(probe.into_payload(trace_id)));
            }
        }
        Ok(None)
    }

    /// The span's payload in one segment, if the segment holds the span.
    async fn segment_payload(
        &self,
        entry: &SegmentEntry,
        trace_id: &str,
        span_id: &str,
    ) -> Result<Option<PayloadProbe>, QueryError> {
        if !self.segment_may_hold_trace(entry, trace_id).await? {
            return Ok(None);
        }
        let pack_file = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .ok_or(QueryError::MissingSegmentFile {
                segment_id: entry.segment_id.clone(),
                kind: SegmentFileKind::TracePack.extension(),
            })?;
        let spans: Option<Vec<Box<RawValue>>> = self
            .packs
            .read_trace_tiered_as(&pack_file.path, trace_id, entry.tier)
            .await?;
        let spans = spans.unwrap_or_default();
        newest_copy(spans.iter().map(|span| span.get().as_bytes()), span_id)
    }
}

impl TraceLakeReader {
    /// Whether a segment's bloom filter allows the trace; true for a segment
    /// without one.
    async fn segment_may_hold_trace(
        &self,
        entry: &SegmentEntry,
        trace_id: &str,
    ) -> Result<bool, QueryError> {
        let Some(file) = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Bloom)
        else {
            return Ok(true);
        };
        let bloom = BloomFilter::decode(&self.fetch_object(&file.path).await?)?;
        Ok(bloom.contains(trace_id.as_bytes()))
    }
}

/// A stored span's id, every other field skipped without being built.
#[derive(Debug, Deserialize)]
struct SpanIdProbe {
    span_id: String,
}

/// Finds the last stored copy of a span among one trace's stored spans (the
/// newest within a layer) and decodes only that span's payload. The others
/// are scanned for their id alone.
fn newest_copy<'a>(
    spans: impl DoubleEndedIterator<Item = &'a [u8]>,
    span_id: &str,
) -> Result<Option<PayloadProbe>, QueryError> {
    for raw in spans.rev() {
        let probe: SpanIdProbe = serde_json::from_slice(raw).map_err(QueryError::SpanDecode)?;
        if probe.span_id == span_id {
            let payload: PayloadProbe =
                serde_json::from_slice(raw).map_err(QueryError::SpanDecode)?;
            return Ok(Some(payload));
        }
    }
    Ok(None)
}

impl PayloadProbe {
    fn into_payload(self, trace_id: &str) -> SpanPayload {
        SpanPayload {
            trace_id: trace_id.to_string(),
            span_id: self.span_id,
            input: self.input,
            output: self.output,
        }
    }
}

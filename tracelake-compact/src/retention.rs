//! What retention needs to know about the segments of a namespace.
//!
//! Retention deletes every trace whose latest span starts before a cutoff.
//! A trace can have spans in several segments and in the hot store at once,
//! so the hot store cannot decide alone: [`compacted_traces`] reads, for
//! every trace with a span in a segment, the latest start over all its
//! compacted copies, and `TraceLakeDb::delete_traces_before` combines that
//! with the hot spans in one write.
//!
//! Every segment is read. A segment's time bounds cannot rule it out: one
//! that lies entirely after the cutoff may hold the late span that keeps an
//! old trace of an earlier segment alive.

use slatedb::object_store::{ObjectStore, path::Path};
use std::collections::HashMap;
use std::sync::Arc;
use tracelake_core::{KeyError, SegmentEntry, SegmentFileKind, SummaryTable, decode_trace_pack};
use tracelake_ingest::{CompactedTraces, TraceLakeDb};

use crate::compactor::CompactError;
use crate::manifest_writer::read_manifest;

/// Reads what the segments of one namespace hold, for
/// `TraceLakeDb::delete_traces_before`: the latest span start of every
/// compacted trace and the trace ids the manifest lists as deleted.
///
/// The hot store's compaction epoch is read first, before the manifest. The
/// hot store compares it again under its write gate and refuses to delete
/// anything if a compaction has moved spans out of it in between, because
/// those spans are then in neither of the two views. A caller that keeps
/// compaction from running between this call and the delete (the server
/// holds its compaction gate) never sees that refusal.
pub async fn compacted_traces(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    db: &TraceLakeDb,
    tenant_id: &str,
    namespace: &str,
) -> Result<CompactedTraces, CompactError> {
    let epoch = db.compaction_epoch();
    let Some(manifest) = read_manifest(store, base_path, tenant_id, namespace).await? else {
        return Ok(CompactedTraces {
            epoch,
            ..CompactedTraces::default()
        });
    };

    let mut latest_start_ns = HashMap::new();
    for entry in &manifest.segments {
        for (trace_id, start_ns) in segment_latest_starts(store, entry).await? {
            raise(&mut latest_start_ns, trace_id, start_ns);
        }
    }

    Ok(CompactedTraces {
        epoch,
        latest_start_ns,
        deleted: manifest
            .deleted
            .into_iter()
            .map(|tombstone| tombstone.id)
            .collect(),
    })
}

/// Records `start_ns` for a trace unless a later start is already known.
fn raise(latest: &mut HashMap<String, i64>, trace_id: String, start_ns: i64) {
    latest
        .entry(trace_id)
        .and_modify(|known| *known = (*known).max(start_ns))
        .or_insert(start_ns);
}

/// The latest span start of every trace in one segment, from its summary
/// file, or from its trace pack when the segment was written before
/// summaries existed.
async fn segment_latest_starts(
    store: &Arc<dyn ObjectStore>,
    entry: &SegmentEntry,
) -> Result<Vec<(String, i64)>, CompactError> {
    let file = |kind| entry.files.iter().find(|file| file.kind == kind);
    if let Some(summary) = file(SegmentFileKind::Summary) {
        let table = SummaryTable::decode(&fetch(store, &summary.path).await?)?;
        return Ok(summary_latest_starts(&table));
    }

    let pack_file =
        file(SegmentFileKind::TracePack).ok_or_else(|| CompactError::MissingSegmentFile {
            segment_id: entry.segment_id.clone(),
            kind: SegmentFileKind::TracePack.extension(),
        })?;
    let bytes = fetch(store, &pack_file.path).await?;
    let pack = decode_trace_pack(&bytes)?;
    let mut starts = Vec::new();
    for trace_id in pack.trace_ids()? {
        let spans = pack.read_trace(&trace_id)?.unwrap_or_default();
        let mut latest = None;
        for span in &spans {
            let start_ns = span
                .start_time
                .timestamp_nanos_opt()
                .ok_or(KeyError::TimestampOutOfRange)?;
            latest = latest.max(Some(start_ns));
        }
        if let Some(latest) = latest {
            starts.push((trace_id, latest));
        }
    }
    Ok(starts)
}

/// The latest span start of every trace in a summary table. Every span row
/// counts, also one that a later copy of the same span replaced: a copy
/// that starts late keeps the trace, which errs on the side of keeping data.
fn summary_latest_starts(table: &SummaryTable) -> Vec<(String, i64)> {
    let mut latest: Vec<Option<i64>> = vec![None; table.trace_count()];
    for (trace, start_ns) in table.spans.trace.iter().zip(&table.spans.start_ns) {
        if let Some(known) = latest.get_mut(*trace as usize) {
            *known = (*known).max(Some(*start_ns));
        }
    }
    latest
        .into_iter()
        .enumerate()
        .filter_map(|(trace, start_ns)| {
            Some((table.traces.trace_id.get(trace).to_string(), start_ns?))
        })
        .collect()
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
    use crate::compactor::Compactor;
    use chrono::{TimeZone, Utc};
    use slatedb::object_store::memory::InMemory;
    use tracelake_core::{Span, SpanStatus, SpanType};

    const BASE_PATH: &str = "tracelake/segments";
    const TENANT: &str = "tenant-1";
    const NAMESPACE: &str = "default";

    fn span(trace_id: &str, span_id: &str, second: u32) -> Span {
        Span {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: span_id.to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, second).unwrap(),
            end_time: None,
            status: SpanStatus::Ok,
            attributes: serde_json::Value::Null,
            input: None,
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

    fn start_ns(second: u32) -> i64 {
        span("t", "s", second)
            .start_time
            .timestamp_nanos_opt()
            .expect("time in range")
    }

    async fn compact(store: &Arc<dyn ObjectStore>, db: &TraceLakeDb, spans: &[Span]) {
        db.put_spans(spans).await.expect("spans should write");
        Compactor::new(Arc::clone(store), BASE_PATH)
            .compact(db)
            .await
            .expect("compaction should succeed");
    }

    #[tokio::test]
    async fn latest_starts_cover_every_segment_and_every_copy() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-retention-segments")
            .await
            .expect("db should open");

        let nothing = compacted_traces(&store, BASE_PATH, &db, TENANT, NAMESPACE).await;
        assert_eq!(
            nothing.expect("no manifest is no error"),
            CompactedTraces::default()
        );

        compact(
            &store,
            &db,
            &[
                span("two-segments", "a", 1),
                span("two-segments", "b", 5),
                span("one-segment", "a", 2),
                span("resent-earlier", "a", 7),
            ],
        )
        .await;
        // The second segment: a later span of a trace of the first, and a
        // span sent again with an earlier start, whose first copy still
        // counts.
        compact(
            &store,
            &db,
            &[
                span("two-segments", "c", 9),
                span("resent-earlier", "a", 4),
                span("second-only", "a", 3),
            ],
        )
        .await;
        // A span written after its trace was deleted keeps the tombstone in
        // the manifest for one pass.
        db.delete_trace(TENANT, NAMESPACE, "one-segment")
            .await
            .expect("trace should delete");
        compact(&store, &db, &[span("one-segment", "late", 8)]).await;
        // Hot spans are not this function's business.
        db.put_span(&span("hot-only", "a", 6))
            .await
            .expect("span should write");

        let compacted = compacted_traces(&store, BASE_PATH, &db, TENANT, NAMESPACE)
            .await
            .expect("segments should read");
        let expected: HashMap<String, i64> = [
            ("two-segments", start_ns(9)),
            ("resent-earlier", start_ns(7)),
            ("second-only", start_ns(3)),
        ]
        .into_iter()
        .map(|(trace_id, start)| (trace_id.to_string(), start))
        .collect();
        assert_eq!(compacted.latest_start_ns, expected);
        assert_eq!(
            compacted.deleted,
            ["one-segment".to_string()].into_iter().collect()
        );
        assert_eq!(compacted.epoch, db.compaction_epoch());
        assert_ne!(
            compacted.epoch, 0,
            "compaction took spans out of the hot store"
        );
    }

    #[tokio::test]
    async fn a_segment_without_a_summary_is_read_from_its_pack() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/test-retention-pack")
            .await
            .expect("db should open");
        compact(
            &store,
            &db,
            &[
                span("t-1", "a", 1),
                span("t-1", "b", 5),
                span("t-2", "a", 2),
            ],
        )
        .await;
        let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE).await;
        let manifest = manifest.expect("manifest reads").expect("manifest exists");
        let with_summary = manifest.segments[0].clone();
        // The entry as a version before summaries listed it.
        let mut without_summary = with_summary.clone();
        without_summary
            .files
            .retain(|file| file.kind != SegmentFileKind::Summary);
        assert_ne!(with_summary.files.len(), without_summary.files.len());

        let expected = vec![
            ("t-1".to_string(), start_ns(5)),
            ("t-2".to_string(), start_ns(2)),
        ];
        for entry in [with_summary, without_summary] {
            let mut starts = segment_latest_starts(&store, &entry)
                .await
                .expect("segment should read");
            starts.sort();
            assert_eq!(starts, expected);
        }
    }
}

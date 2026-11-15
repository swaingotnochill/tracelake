//! Reads a compacted segment's custom-path index.

use crate::trace_fetch::{QueryError, TraceLakeReader};
use slatedb::object_store::path::Path;
use tracelake_core::{PathIndex, SegmentEntry, SegmentFileKind};

impl TraceLakeReader {
    /// Reads one segment's path index, if it has one. Segments written before
    /// the path index existed return `None`; callers fall back to the pack.
    pub async fn read_path_index(
        &self,
        entry: &SegmentEntry,
    ) -> Result<Option<PathIndex>, QueryError> {
        let Some(file) = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Paths)
        else {
            return Ok(None);
        };

        let bytes = self
            .store
            .get(&Path::from(file.path.as_str()))
            .await?
            .bytes()
            .await?;
        Ok(Some(PathIndex::decode(&bytes)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use serde_json::{Value, json};
    use slatedb::object_store::memory::InMemory;
    use std::sync::Arc;
    use tracelake_compact::{Compactor, read_manifest};
    use tracelake_core::{PathComparison, PathScalar, Span, SpanStatus, SpanType};
    use tracelake_ingest::TraceLakeDb;

    const BASE_PATH: &str = "tracelake/segments";

    fn span(trace_id: &str, span_id: &str, attributes: Value) -> Span {
        Span {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: "step".to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            end_time: None,
            status: SpanStatus::Ok,
            attributes,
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

    #[tokio::test]
    async fn a_path_index_reads_from_a_published_segment() {
        let store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/query-path-index")
            .await
            .expect("db should open");
        db.put_spans(&[
            span("trace-a", "span-1", json!({ "score": 1 })),
            span("trace-b", "span-2", json!({ "score": 5 })),
        ])
        .await
        .expect("spans should write");

        Compactor::new(Arc::clone(&store), BASE_PATH)
            .compact(&db)
            .await
            .expect("compaction should succeed");
        let manifest = read_manifest(&store, BASE_PATH, "tenant-1", "default")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);
        let index = reader
            .read_path_index(&manifest.segments[0])
            .await
            .expect("path index should read")
            .expect("path index should exist");

        assert_eq!(index.doc_count(), 2);
        assert_eq!(
            index
                .matching_docs("attributes.score", PathComparison::Eq, &PathScalar::I64(5))
                .unwrap(),
            vec![1]
        );
        assert_eq!(index.trace_for_doc(1), Some("trace-b"));
    }
}

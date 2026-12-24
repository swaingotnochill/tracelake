//! Reads a compacted segment's custom-path index.

use crate::path_filter::{FilterScope, PathFilter};
use crate::trace_fetch::{QueryError, TraceLakeReader};
use slatedb::object_store::path::Path;
use std::collections::BTreeSet;
use tracelake_core::{PathDirectory, PathEntry, PathIndex, SegmentEntry, SegmentFileKind};

/// Result of a single-path range read over a segment's `.paths` object.
pub enum PathLookup {
    /// The predicate was answered from one path entry.
    Found(PathSlice),
    /// The directory proves the path is not present in this segment.
    Absent,
    /// The segment cannot answer a range read; the caller falls back to the
    /// whole `.paths` object or the trace pack.
    Unsupported,
}

/// Trace ids and the decoded path entry for one single-path predicate.
pub struct PathSlice {
    pub trace_ids: BTreeSet<String>,
    pub entry: PathEntry,
    /// Number of span documents the entry was decoded against.
    pub doc_count: u32,
}

impl TraceLakeReader {
    /// Reads only the directory, one path entry, and the trace mapping needed
    /// to answer a single span-scoped predicate.
    pub async fn lookup_path(
        &self,
        entry: &SegmentEntry,
        filter: &PathFilter,
    ) -> Result<PathLookup, QueryError> {
        let Some(predicate) = filter.single_path_predicate() else {
            return Ok(PathLookup::Unsupported);
        };
        if !matches!(predicate.scope, FilterScope::Span | FilterScope::Any) {
            return Ok(PathLookup::Unsupported);
        }
        let Some(paths_file) = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Paths)
        else {
            return Ok(PathLookup::Unsupported);
        };
        let Some(directory_file) = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::PathDirectory)
        else {
            return Ok(PathLookup::Unsupported);
        };

        let directory = PathDirectory::decode(
            &self
                .store
                .get(&Path::from(directory_file.path.as_str()))
                .await?
                .bytes()
                .await?,
        )?;
        let nested = directory.entries.iter().any(|entry| {
            entry
                .path
                .strip_prefix(predicate.path.as_str())
                .is_some_and(|rest| rest.starts_with('.') || rest.starts_with('['))
        });
        let Some(chunk) = directory.entry(&predicate.path) else {
            return Ok(if directory.truncated || nested {
                PathLookup::Unsupported
            } else {
                PathLookup::Absent
            });
        };

        let paths_path = Path::from(paths_file.path.as_str());
        let start = chunk.offset;
        let end =
            start
                .checked_add(u64::from(chunk.len))
                .ok_or_else(|| QueryError::InvalidQuery {
                    reason: format!("path entry '{}' has an invalid byte range", predicate.path),
                })?;
        let entry_bytes = self.store.get_range(&paths_path, start..end).await?;
        let path_entry = PathIndex::decode_entry(&entry_bytes, directory.doc_count)?;
        let Some(docs) = predicate.matching_entry_docs(&path_entry) else {
            return Ok(PathLookup::Unsupported);
        };
        if docs.is_empty() {
            return Ok(PathLookup::Found(PathSlice {
                trace_ids: BTreeSet::new(),
                entry: path_entry,
                doc_count: directory.doc_count,
            }));
        }

        let trace_start = directory.trace_offset;
        let trace_end = trace_start
            .checked_add(u64::from(directory.trace_len))
            .ok_or_else(|| QueryError::InvalidQuery {
                reason: "path trace mapping has an invalid byte range".to_string(),
            })?;
        let trace_bytes = self
            .store
            .get_range(&paths_path, trace_start..trace_end)
            .await?;
        let doc_start = directory.doc_trace_offset;
        let doc_len = u64::from(directory.doc_count)
            .checked_mul(4)
            .ok_or_else(|| QueryError::InvalidQuery {
                reason: "path document mapping has an invalid byte length".to_string(),
            })?;
        let doc_end = doc_start
            .checked_add(doc_len)
            .ok_or_else(|| QueryError::InvalidQuery {
                reason: "path document mapping has an invalid byte range".to_string(),
            })?;
        let doc_bytes = self
            .store
            .get_range(&paths_path, doc_start..doc_end)
            .await?;
        let (trace_ids, doc_trace) = PathIndex::decode_mapping(
            &trace_bytes,
            directory.trace_count,
            &doc_bytes,
            directory.doc_count,
        )?;
        let trace_ids = docs
            .iter()
            .filter_map(|doc| doc_trace.get(*doc as usize))
            .filter_map(|index| trace_ids.get(*index as usize))
            .cloned()
            .collect();
        Ok(PathLookup::Found(PathSlice {
            trace_ids,
            entry: path_entry,
            doc_count: directory.doc_count,
        }))
    }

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

    #[tokio::test]
    async fn a_single_path_predicate_is_answered_from_a_range_read() {
        use crate::path_filter::{FilterScope, PathFilter, PathOperator, PathPredicate};
        use serde_json::json;

        let store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/query-path-lookup")
            .await
            .expect("db should open");
        db.put_spans(&[
            span(
                "trace-a",
                "span-1",
                json!({ "score": 1, "user": { "id": "u1" } }),
            ),
            span(
                "trace-b",
                "span-2",
                json!({ "score": 5, "user": { "id": "u2" } }),
            ),
            span(
                "trace-c",
                "span-3",
                json!({ "score": 9, "user": { "id": "u1" } }),
            ),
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
        let segment = &manifest.segments[0];
        assert!(
            segment
                .files
                .iter()
                .any(|file| file.kind == SegmentFileKind::PathDirectory)
        );
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let greater = PathFilter::Predicate(PathPredicate {
            scope: FilterScope::Any,
            path: "attributes.score".to_string(),
            op: PathOperator::Gt,
            value: Some(json!(4)),
        });
        match reader.lookup_path(segment, &greater).await.unwrap() {
            PathLookup::Found(slice) => {
                assert_eq!(
                    slice.trace_ids,
                    ["trace-b".to_string(), "trace-c".to_string()]
                        .into_iter()
                        .collect()
                );
                assert_eq!(slice.entry.path, "attributes.score");
            }
            _ => panic!("expected a range-read path slice"),
        }

        let nested = PathFilter::Predicate(PathPredicate {
            scope: FilterScope::Any,
            path: "attributes.user.id".to_string(),
            op: PathOperator::Eq,
            value: Some(json!("u1")),
        });
        match reader.lookup_path(segment, &nested).await.unwrap() {
            PathLookup::Found(slice) => assert_eq!(
                slice.trace_ids,
                ["trace-a".to_string(), "trace-c".to_string()]
                    .into_iter()
                    .collect()
            ),
            _ => panic!("expected a nested range-read path slice"),
        }

        let missing = PathFilter::Predicate(PathPredicate {
            scope: FilterScope::Any,
            path: "attributes.missing".to_string(),
            op: PathOperator::Exists,
            value: None,
        });
        assert!(matches!(
            reader.lookup_path(segment, &missing).await.unwrap(),
            PathLookup::Absent
        ));

        let parent = PathFilter::Predicate(PathPredicate {
            scope: FilterScope::Any,
            path: "attributes.user".to_string(),
            op: PathOperator::Exists,
            value: None,
        });
        assert!(matches!(
            reader.lookup_path(segment, &parent).await.unwrap(),
            PathLookup::Unsupported
        ));

        let unequal = PathFilter::Predicate(PathPredicate {
            scope: FilterScope::Any,
            path: "attributes.score".to_string(),
            op: PathOperator::Ne,
            value: Some(json!(5)),
        });
        match reader.lookup_path(segment, &unequal).await.unwrap() {
            PathLookup::Found(slice) => assert_eq!(
                slice.trace_ids,
                ["trace-a".to_string(), "trace-c".to_string()]
                    .into_iter()
                    .collect()
            ),
            _ => panic!("expected a range-read path slice for ne"),
        }

        let composed = PathFilter::And(vec![greater, missing]);
        assert!(matches!(
            reader.lookup_path(segment, &composed).await.unwrap(),
            PathLookup::Unsupported
        ));
    }
}

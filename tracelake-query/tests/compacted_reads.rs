//! Reads of traces whose spans compaction spread over several segments,
//! including late spans whose keys sort below earlier compactions and a
//! compaction interrupted between publishing a segment and deleting its hot
//! keys.

use chrono::{TimeZone, Utc};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use std::sync::Arc;
use tracelake_compact::{Compactor, publish_manifest, read_manifest};
use tracelake_core::{Span, SpanStatus, SpanType};
use tracelake_ingest::TraceLakeDb;
use tracelake_query::trace_search::SearchRequest;
use tracelake_query::{TraceLakeReader, TraceSearch};

const BASE_PATH: &str = "tracelake/segments";
const TENANT: &str = "tenantid-1";
const NAMESPACE: &str = "default";

fn make_span(trace_id: &str, span_id: &str, second: u32) -> Span {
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

/// A store where trace-5 sits in two segments, trace-1 (sorting below both)
/// was compacted late, and the hot store is left as a crash after the
/// second publish leaves it: the hot copies are back, the segment is marked,
/// and trace-1's span has since been sent again with an error status.
/// Returns the updated span.
async fn crashed_store(db: &TraceLakeDb, store: &Arc<dyn ObjectStore>) -> Span {
    let compactor = Compactor::new(Arc::clone(store), BASE_PATH);
    db.put_span(&make_span("trace-5", "span-root", 10))
        .await
        .unwrap();
    compactor.compact(db).await.unwrap();

    let late = make_span("trace-5", "span-late", 1);
    let small = make_span("trace-1", "span-a", 2);
    db.put_spans(&[late.clone(), small.clone()]).await.unwrap();
    compactor.compact(db).await.unwrap();

    db.put_spans(&[late, small.clone()]).await.unwrap();
    let mut manifest = read_manifest(store, BASE_PATH, TENANT, NAMESPACE)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manifest.segments.len(), 2);
    manifest
        .hot_deletes_pending
        .push(manifest.segments[1].segment_id.clone());
    publish_manifest(store, BASE_PATH, &manifest).await.unwrap();

    let mut updated = small;
    updated.status = SpanStatus::Error;
    updated.error = Some("failed on retry".to_string());
    db.put_span(&updated).await.unwrap();
    updated
}

/// A search request for the test namespace with extra fields from `body`.
fn search_request(body: serde_json::Value) -> SearchRequest {
    let mut full = serde_json::json!({ "tenant_id": TENANT, "namespace": NAMESPACE });
    if let (Some(full), Some(body)) = (full.as_object_mut(), body.as_object()) {
        full.extend(body.clone());
    }
    SearchRequest::from_json(&serde_json::to_vec(&full).unwrap()).unwrap()
}

fn span_ids(spans: &[Span]) -> Vec<&str> {
    spans.iter().map(|span| span.span_id.as_str()).collect()
}

#[tokio::test]
async fn get_trace_reads_each_span_once_before_and_after_recovery() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = TraceLakeDb::open_in_memory("/reads-crash-get")
        .await
        .unwrap();
    let updated = crashed_store(&db, &store).await;
    let reader = TraceLakeReader::new(db.clone(), Arc::clone(&store), BASE_PATH);

    for pass in 0..2 {
        let split = reader
            .get_trace(TENANT, NAMESPACE, "trace-5")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            span_ids(&split.spans),
            vec!["span-late", "span-root"],
            "pass {pass}"
        );
        let late = reader
            .get_trace(TENANT, NAMESPACE, "trace-1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            late.spans,
            vec![updated.clone()],
            "pass {pass}: the update wins"
        );
        if pass == 0 {
            Compactor::new(Arc::clone(&store), BASE_PATH)
                .compact(&db)
                .await
                .unwrap();
        }
    }

    let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        manifest.segments.len(),
        3,
        "only the update was compacted again"
    );
    assert!(manifest.hot_deletes_pending.is_empty());
    assert!(
        db.hot_namespace(TENANT, NAMESPACE)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn search_counts_each_span_once_before_and_after_recovery() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = TraceLakeDb::open_in_memory("/reads-crash-search")
        .await
        .unwrap();
    crashed_store(&db, &store).await;
    let reader = TraceLakeReader::new(db.clone(), Arc::clone(&store), BASE_PATH);

    for pass in 0..2 {
        let mut found = reader
            .search_traces(TENANT, NAMESPACE, &TraceSearch::default())
            .await
            .unwrap();
        found.sort_by(|left, right| left.trace_id.cmp(&right.trace_id));
        let counts: Vec<(&str, u64, SpanStatus)> = found
            .iter()
            .map(|summary| {
                (
                    summary.trace_id.as_str(),
                    summary.span_count,
                    summary.status.clone(),
                )
            })
            .collect();
        assert_eq!(
            counts,
            vec![
                ("trace-1", 1, SpanStatus::Error),
                ("trace-5", 2, SpanStatus::Ok)
            ],
            "pass {pass}"
        );
        if pass == 0 {
            Compactor::new(Arc::clone(&store), BASE_PATH)
                .compact(&db)
                .await
                .unwrap();
        }
    }
}

/// The new search engine over the same crashed store: every trace once, with
/// its spans counted once, and the re-sent span's newer status winning.
#[tokio::test]
async fn search_page_counts_each_span_once_before_and_after_recovery() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = TraceLakeDb::open_in_memory("/reads-crash-search-page")
        .await
        .unwrap();
    crashed_store(&db, &store).await;
    let reader = TraceLakeReader::new(db.clone(), Arc::clone(&store), BASE_PATH);
    let request = |body: serde_json::Value| {
        let mut full = serde_json::json!({ "tenant_id": TENANT, "namespace": NAMESPACE });
        if let (Some(full), Some(body)) = (full.as_object_mut(), body.as_object()) {
            full.extend(body.clone());
        }
        SearchRequest::from_json(&serde_json::to_vec(&full).unwrap()).unwrap()
    };

    for pass in 0..2 {
        let page = reader
            .search_page(request(
                serde_json::json!({ "sort": { "by": "date", "order": "asc" } }),
            ))
            .await
            .unwrap();
        let counts: Vec<(&str, u32, &str)> = page
            .traces
            .iter()
            .map(|trace| (trace.trace_id.as_str(), trace.span_count, trace.status))
            .collect();
        assert_eq!(
            counts,
            vec![("trace-5", 2, "ok"), ("trace-1", 1, "error")],
            "pass {pass}"
        );
        assert_eq!(page.total, 2, "pass {pass}");
        let failed = reader
            .search_page(request(serde_json::json!({ "status": "error" })))
            .await
            .unwrap();
        assert_eq!(failed.traces.len(), 1, "pass {pass}");
        assert_eq!(
            failed.traces[0]
                .first_error
                .as_ref()
                .and_then(|error| error.message.as_deref()),
            Some("failed on retry"),
            "pass {pass}"
        );
        if pass == 0 {
            Compactor::new(Arc::clone(&store), BASE_PATH)
                .compact(&db)
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn a_trace_id_stays_deleted_when_spans_are_posted_for_it_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = TraceLakeDb::open_in_memory("/reads-repost-deleted")
        .await
        .unwrap();
    let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
    let kept = vec![
        make_span("trace-keep", "span-a", 1),
        make_span("trace-keep", "span-b", 2),
    ];
    db.put_spans(&kept).await.unwrap();
    db.put_spans(&[make_span("trace-gone", "span-a", 3)])
        .await
        .unwrap();
    compactor.compact(&db).await.unwrap();

    db.delete_trace(TENANT, NAMESPACE, "trace-gone")
        .await
        .unwrap();
    db.put_spans(&[
        make_span("trace-gone", "span-a", 4),
        make_span("trace-gone", "span-new", 5),
    ])
    .await
    .unwrap();

    let reader = TraceLakeReader::new(db.clone(), Arc::clone(&store), BASE_PATH);
    // Before compaction, after the pass that moves the tombstone into the
    // manifest, after the pass that compacts the re-posted spans and drops
    // them, and after one more pass.
    for pass in 0..4 {
        let gone = reader
            .get_trace(TENANT, NAMESPACE, "trace-gone")
            .await
            .unwrap();
        assert!(gone.is_none(), "pass {pass}: the deleted id stays deleted");
        let keep = reader
            .get_trace(TENANT, NAMESPACE, "trace-keep")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            keep.spans, kept,
            "pass {pass}: the rest of the namespace is untouched"
        );
        let found = reader
            .search_traces(TENANT, NAMESPACE, &TraceSearch::default())
            .await
            .unwrap();
        let ids: Vec<&str> = found
            .iter()
            .map(|summary| summary.trace_id.as_str())
            .collect();
        assert_eq!(ids, vec!["trace-keep"], "pass {pass}");
        let page = reader
            .search_page(search_request(serde_json::json!({})))
            .await
            .unwrap();
        let ids: Vec<&str> = page
            .traces
            .iter()
            .map(|trace| trace.trace_id.as_str())
            .collect();
        assert_eq!(ids, vec!["trace-keep"], "pass {pass}: the new engine");
        assert_eq!(page.traces[0].span_count, 2, "pass {pass}");
        compactor.compact(&db).await.unwrap();
    }

    let hot = db.hot_namespace(TENANT, NAMESPACE).await.unwrap();
    assert!(
        hot.trace("trace-gone").is_none(),
        "compaction discarded the re-posted spans"
    );
    let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
        .await
        .unwrap()
        .unwrap();
    let compacted: u64 = manifest.segments.iter().map(|entry| entry.span_count).sum();
    assert_eq!(compacted, 2, "only trace-keep is left in segments");
}

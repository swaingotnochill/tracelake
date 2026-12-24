//! Filtered span aggregation from segment columns: exact results, fallback
//! scopes, pruning counts, and no pack or unrelated-segment reads.

use chrono::{TimeZone, Utc};
use serde_json::{Value, json};
use slatedb::object_store::{ObjectStore, memory::InMemory, path::Path};
use std::sync::Arc;
use tracelake_compact::{Compactor, read_manifest};
use tracelake_core::{SegmentEntry, SegmentFileKind, Span, SpanStatus, SpanType};
use tracelake_ingest::TraceLakeDb;
use tracelake_query::{
    AggregateMetric, AggregateRequest, AggregateResult, FilterScope, PathFilter, PathOperator,
    PathPredicate, TraceLakeReader,
};

const BASE_PATH: &str = "filtered-columns/segments";
const TENANT: &str = "tenant";
const NAMESPACE: &str = "ns";

fn span(
    trace_id: &str,
    span_id: &str,
    parent: Option<&str>,
    nanos: i64,
    attributes: Value,
    model: &str,
    cost: f64,
) -> Span {
    let start =
        Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap() + chrono::Duration::nanoseconds(nanos);
    Span {
        tenant_id: TENANT.into(),
        namespace: NAMESPACE.into(),
        trace_id: trace_id.into(),
        span_id: span_id.into(),
        parent_span_id: parent.map(str::to_string),
        span_type: SpanType::Llm,
        name: span_id.into(),
        start_time: start,
        end_time: Some(start + chrono::Duration::milliseconds(5)),
        status: SpanStatus::Ok,
        attributes,
        input: Some(json!({"prompt": "payload-".repeat(32)})),
        output: Some(json!({"text": "answer-".repeat(32)})),
        tokens: None,
        cost_usd: Some(cost),
        model: Some(model.into()),
        provider: None,
        error: None,
        tags: Vec::new(),
        scores: Vec::new(),
    }
}

fn predicate(scope: FilterScope, path: &str, op: PathOperator, value: Option<Value>) -> PathFilter {
    PathFilter::Predicate(PathPredicate {
        scope,
        path: path.into(),
        op,
        value,
    })
}

fn alice() -> PathFilter {
    predicate(
        FilterScope::Span,
        "attributes.user_id",
        PathOperator::Eq,
        Some(json!("alice")),
    )
}

fn request(
    filter: PathFilter,
    group_by: &[&str],
    metrics: Vec<AggregateMetric>,
) -> AggregateRequest {
    AggregateRequest {
        group_by: group_by.iter().map(|field| (*field).into()).collect(),
        metrics,
        filter: Some(filter),
        limit: 100,
    }
}

async fn compact(db: &TraceLakeDb, store: &Arc<dyn ObjectStore>) {
    Compactor::new(Arc::clone(store), BASE_PATH)
        .compact(db)
        .await
        .expect("compaction should succeed");
}

async fn delete_file(store: &Arc<dyn ObjectStore>, entry: &SegmentEntry, kind: SegmentFileKind) {
    let file = entry
        .files
        .iter()
        .find(|file| file.kind == kind)
        .expect("segment file should exist");
    store
        .delete(&Path::from(file.path.as_str()))
        .await
        .expect("segment file should delete");
}

#[tokio::test]
async fn indexed_filter_reads_columns_not_packs_or_unrelated_segments() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = TraceLakeDb::open_in_memory("/columns-segment-source")
        .await
        .unwrap();
    source
        .put_spans(&[
            span("win", "old", None, 1, json!({}), "old", 1.0),
            span("win", "hit", None, 2, json!({"user_id": "bob"}), "new", 2.0),
        ])
        .await
        .unwrap();
    compact(&source, &store).await;
    source
        .put_spans(&[span(
            "other",
            "only",
            None,
            3,
            json!({"user_id": "alice"}),
            "other",
            4.0,
        )])
        .await
        .unwrap();
    compact(&source, &store).await;

    let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manifest.segments.len(), 2);
    for entry in &manifest.segments {
        delete_file(&store, entry, SegmentFileKind::TracePack).await;
    }
    delete_file(&store, &manifest.segments[1], SegmentFileKind::Columns).await;

    let cold = TraceLakeReader::new(
        TraceLakeDb::open_in_memory("/columns-segment-cold")
            .await
            .unwrap(),
        store,
        BASE_PATH,
    );
    let filter = predicate(
        FilterScope::Any,
        "attributes.user_id",
        PathOperator::Ne,
        Some(json!("alice")),
    );
    let result = cold
        .aggregate_spans(
            TENANT,
            NAMESPACE,
            &request(
                filter,
                &[],
                vec![
                    AggregateMetric::Count,
                    AggregateMetric::Sum {
                        field: "cost_usd".into(),
                    },
                ],
            ),
        )
        .await
        .expect("column aggregate should not read packs or the unrelated segment");

    assert_eq!(result.rows[0]["count"], json!(2));
    assert_eq!(result.rows[0]["sum_cost_usd"], json!(3.0));
    assert_eq!(result.scanned_segments, 1);
    assert_eq!(result.pruned_segments, 1);
}

#[tokio::test]
async fn columns_include_spans_from_pruned_segments_of_a_matching_trace() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = TraceLakeDb::open_in_memory("/columns-pruned-source")
        .await
        .unwrap();
    source
        .put_span(&span("split", "old", None, 1, json!({}), "old", 1.0))
        .await
        .unwrap();
    compact(&source, &store).await;
    source
        .put_span(&span(
            "split",
            "matching",
            None,
            2,
            json!({"user_id": "alice"}),
            "new",
            2.0,
        ))
        .await
        .unwrap();
    compact(&source, &store).await;

    let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
        .await
        .unwrap()
        .unwrap();
    for entry in &manifest.segments {
        delete_file(&store, entry, SegmentFileKind::TracePack).await;
    }
    let cold = TraceLakeReader::new(
        TraceLakeDb::open_in_memory("/columns-pruned-cold")
            .await
            .unwrap(),
        store,
        BASE_PATH,
    );
    let result = cold
        .aggregate_spans(
            TENANT,
            NAMESPACE,
            &request(
                alice(),
                &[],
                vec![
                    AggregateMetric::Count,
                    AggregateMetric::Sum {
                        field: "cost_usd".into(),
                    },
                ],
            ),
        )
        .await
        .unwrap();

    assert_eq!(result.rows[0]["count"], json!(2));
    assert_eq!(result.rows[0]["sum_cost_usd"], json!(3.0));
    assert_eq!(result.scanned_segments, 1);
    assert_eq!(result.pruned_segments, 1);
}

#[tokio::test]
async fn layered_and_hot_traces_match_on_the_visible_newest_span() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = TraceLakeDb::open_in_memory("/columns-layered-source")
        .await
        .unwrap();
    source
        .put_spans(&[
            span(
                "matched",
                "root",
                None,
                1,
                json!({"user_id": "bob"}),
                "cold",
                1.0,
            ),
            span("matched", "child", None, 2, json!({}), "cold", 2.0),
            span(
                "dropped",
                "root",
                None,
                3,
                json!({"user_id": "alice"}),
                "old",
                10.0,
            ),
            span(
                "cold-only",
                "root",
                None,
                4,
                json!({"user_id": "alice"}),
                "old",
                20.0,
            ),
        ])
        .await
        .unwrap();
    compact(&source, &store).await;
    let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
        .await
        .unwrap()
        .unwrap();
    for entry in &manifest.segments {
        delete_file(&store, entry, SegmentFileKind::TracePack).await;
    }

    let hot = TraceLakeDb::open_in_memory("/columns-layered-hot")
        .await
        .unwrap();
    hot.put_spans(&[
        span(
            "matched",
            "root",
            None,
            5,
            json!({"user_id": "alice"}),
            "hot",
            4.0,
        ),
        span(
            "matched",
            "late",
            None,
            6,
            json!({"user_id": "bob"}),
            "hot",
            8.0,
        ),
        span(
            "dropped",
            "root",
            None,
            7,
            json!({"user_id": "bob"}),
            "hot",
            40.0,
        ),
    ])
    .await
    .unwrap();
    let result = TraceLakeReader::new(hot, store, BASE_PATH)
        .aggregate_spans(
            TENANT,
            NAMESPACE,
            &request(
                alice(),
                &[],
                vec![
                    AggregateMetric::Count,
                    AggregateMetric::Sum {
                        field: "cost_usd".into(),
                    },
                ],
            ),
        )
        .await
        .unwrap();

    // matched: hot root 4 + cold child 2 + hot late 8 = 3 spans, 14.
    // dropped: the newer hot root is bob, so the old alice copy must not
    // keep the trace in the result.
    // cold-only: one cold span, 20.
    assert_eq!(result.rows[0]["count"], json!(4));
    assert_eq!(result.rows[0]["sum_cost_usd"], json!(34.0));
}

#[tokio::test]
async fn columns_keep_the_newest_copy_and_drop_deleted_traces() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = TraceLakeDb::open_in_memory("/columns-copies-source")
        .await
        .unwrap();
    source
        .put_spans(&[
            span(
                "trace",
                "update",
                None,
                1,
                json!({"user_id": "bob"}),
                "old",
                1.0,
            ),
            span(
                "gone",
                "only",
                None,
                2,
                json!({"user_id": "alice"}),
                "gone",
                100.0,
            ),
        ])
        .await
        .unwrap();
    compact(&source, &store).await;
    source
        .put_spans(&[
            span(
                "trace",
                "update",
                None,
                3,
                json!({"user_id": "alice"}),
                "new",
                8.0,
            ),
            span("trace", "sibling", None, 4, json!({}), "new", 2.0),
        ])
        .await
        .unwrap();
    compact(&source, &store).await;

    source
        .delete_trace(TENANT, NAMESPACE, "gone")
        .await
        .unwrap();
    let result = TraceLakeReader::new(source, store, BASE_PATH)
        .aggregate_spans(
            TENANT,
            NAMESPACE,
            &request(
                alice(),
                &[],
                vec![
                    AggregateMetric::Count,
                    AggregateMetric::Sum {
                        field: "cost_usd".into(),
                    },
                ],
            ),
        )
        .await
        .unwrap();

    assert_eq!(result.rows[0]["count"], json!(2));
    assert_eq!(result.rows[0]["sum_cost_usd"], json!(10.0));
}

fn row_count(result: &AggregateResult) -> i64 {
    result.rows[0]["count"].as_i64().expect("a count")
}

#[tokio::test]
async fn scopes_and_text_filters_fall_back_to_the_trace_pack() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = TraceLakeDb::open_in_memory("/columns-fallback-source")
        .await
        .unwrap();
    source
        .put_spans(&[
            span(
                "one",
                "root",
                None,
                1,
                json!({"user_id": "alice", "note": "Tool timeout after 30s"}),
                "m1",
                1.0,
            ),
            span(
                "one",
                "child",
                Some("root"),
                2,
                json!({"user_id": "bob"}),
                "m2",
                2.0,
            ),
            span(
                "two",
                "root",
                None,
                3,
                json!({"user_id": "alice"}),
                "m3",
                4.0,
            ),
        ])
        .await
        .unwrap();
    compact(&source, &store).await;

    let hot_db = TraceLakeDb::open_in_memory("/columns-fallback-hot")
        .await
        .unwrap();
    hot_db
        .put_span(&span(
            "hot",
            "root",
            None,
            4,
            json!({"user_id": "alice"}),
            "m4",
            8.0,
        ))
        .await
        .unwrap();
    let reader = TraceLakeReader::new(hot_db, store, BASE_PATH);

    let root = predicate(
        FilterScope::Root,
        "attributes.user_id",
        PathOperator::Eq,
        Some(json!("alice")),
    );
    let root_result = reader
        .aggregate_spans(
            TENANT,
            NAMESPACE,
            &request(root, &[], vec![AggregateMetric::Count]),
        )
        .await
        .unwrap();
    assert_eq!(row_count(&root_result), 4);

    let all = predicate(
        FilterScope::All,
        "attributes.user_id",
        PathOperator::Eq,
        Some(json!("alice")),
    );
    let all_result = reader
        .aggregate_spans(
            TENANT,
            NAMESPACE,
            &request(all, &[], vec![AggregateMetric::Count]),
        )
        .await
        .unwrap();
    assert_eq!(row_count(&all_result), 2);

    let trace = predicate(
        FilterScope::Trace,
        "trace.attributes.user_id",
        PathOperator::Eq,
        Some(json!("alice")),
    );
    let trace_result = reader
        .aggregate_spans(
            TENANT,
            NAMESPACE,
            &request(trace, &[], vec![AggregateMetric::Count]),
        )
        .await
        .unwrap();
    assert_eq!(row_count(&trace_result), 4);

    let text = predicate(
        FilterScope::Any,
        "attributes.note",
        PathOperator::Text,
        Some(json!("timeout")),
    );
    let text_result = reader
        .aggregate_spans(
            TENANT,
            NAMESPACE,
            &request(text, &[], vec![AggregateMetric::Count]),
        )
        .await
        .unwrap();
    assert_eq!(row_count(&text_result), 2);
}

#[tokio::test]
async fn hot_only_indexed_filter_reads_hot_spans_without_a_manifest() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = TraceLakeDb::open_in_memory("/hot-only-filtered-columns")
        .await
        .unwrap();
    db.put_spans(&[
        span("win", "old", None, 1, json!({}), "old", 1.0),
        span("win", "hit", None, 2, json!({"user_id": "bob"}), "new", 2.0),
        span(
            "other",
            "only",
            None,
            3,
            json!({"user_id": "alice"}),
            "other",
            4.0,
        ),
    ])
    .await
    .unwrap();
    let reader = TraceLakeReader::new(db, store, BASE_PATH);
    let filter = predicate(
        FilterScope::Any,
        "attributes.user_id",
        PathOperator::Ne,
        Some(json!("alice")),
    );
    let result = reader
        .aggregate_spans(
            TENANT,
            NAMESPACE,
            &request(
                filter,
                &[],
                vec![
                    AggregateMetric::Count,
                    AggregateMetric::Sum {
                        field: "cost_usd".into(),
                    },
                ],
            ),
        )
        .await
        .expect("hot-only indexed aggregate should succeed");
    assert_eq!(result.rows[0]["count"], json!(2));
    assert_eq!(result.rows[0]["sum_cost_usd"], json!(3.0));
    assert_eq!(result.scanned_segments, 0);
    assert_eq!(result.pruned_segments, 0);
}

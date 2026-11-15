//! Schema tour: three different TraceLake schemas, end to end.
//!
//! The example declares span path schemas for two namespaces, registers two
//! typed record tables in a third shape, ingests data, compacts it, checks
//! query oracles, and then benchmarks each workload. Run it with:
//!
//! ```bash
//! cargo run --release -p schema-tour
//! ```

use chrono::{Duration, TimeZone, Utc};
use serde_json::{Value, json};
use slatedb::object_store::{ObjectStore, memory::InMemory};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};
use tracelake_compact::{Compactor, PathSchemaCatalog, RecordCompactor, put_schema};
use tracelake_core::{
    EvalScore, FieldType, PathDeclaration, PathType, Record, Rollup, Span, SpanStatus, SpanType,
    TableSchema, TokenUsage,
};
use tracelake_ingest::TraceLakeDb;
use tracelake_query::{
    AggregateMetric, AggregateRequest, FilterScope, PathFilter, PathOperator, PathPredicate,
    RecordFilter, RecordQuery, TraceLakeReader, TraceSearch,
};

const BASE: &str = "tracelake/segments";
const TENANT: &str = "acme";
const SUPPORT_NS: &str = "support";
const CODING_NS: &str = "coding";
const ITERATIONS: usize = 15;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = TraceLakeDb::open_in_memory("/schema-tour").await?;
    let catalog = PathSchemaCatalog::new(Arc::clone(&store), BASE);

    let support = support_spans();
    let coding = coding_spans();
    let rag = rag_records();
    let reviews = review_records();

    catalog.observe_spans(&support).await?;
    catalog.observe_spans(&coding).await?;
    declare_support_paths(&catalog).await?;
    declare_coding_paths(&catalog).await?;

    let started = Instant::now();
    db.put_spans(&support).await?;
    db.put_spans(&coding).await?;
    let span_ingest = started.elapsed();

    let rag_schema = rag_schema();
    let review_schema = review_schema();
    put_schema(&store, BASE, TENANT, SUPPORT_NS, &rag_schema).await?;
    put_schema(&store, BASE, TENANT, CODING_NS, &review_schema).await?;

    let started = Instant::now();
    db.put_records(TENANT, SUPPORT_NS, &rag_schema, &rag)
        .await?;
    db.put_records(TENANT, CODING_NS, &review_schema, &reviews)
        .await?;
    let record_ingest = started.elapsed();

    let reader = TraceLakeReader::new(db.clone(), Arc::clone(&store), BASE);
    let mut rows = Vec::new();
    rows.push(BenchRow::single(
        "support-agent",
        "span ingest",
        span_ingest,
        format!("{} spans", support.len()),
    ));
    rows.push(BenchRow::single(
        "coding-agent",
        "record ingest",
        record_ingest,
        format!("{} records", rag.len() + reviews.len()),
    ));

    // Hot reads prove the write is query-visible before compaction.
    let hot_failed = reader
        .search_traces(TENANT, SUPPORT_NS, &failed_search())
        .await?;
    assert_eq!(
        hot_failed.len(),
        count_traces(&support, |span| span.status == SpanStatus::Error),
        "hot failed-trace oracle"
    );
    let hot_all = reader
        .query_records(
            TENANT,
            CODING_NS,
            "code_reviews",
            &RecordQuery {
                filter: None,
                projection: Vec::new(),
                limit: 500,
            },
        )
        .await?;
    assert_eq!(
        hot_all.records.len(),
        reviews.len(),
        "hot record count before filtering"
    );
    let hot_reviews = reader
        .query_records(
            TENANT,
            CODING_NS,
            "code_reviews",
            &RecordQuery {
                filter: Some(RecordFilter::eq("approved", json!(true))),
                projection: vec!["repo".to_string()],
                limit: 500,
            },
        )
        .await?;
    assert_eq!(
        hot_reviews.records.len(),
        count_records(&reviews, |record| {
            record.get("approved").and_then(Value::as_bool) == Some(true)
        }),
        "hot approved-review oracle"
    );

    let started = Instant::now();
    let span_segments = Compactor::new(Arc::clone(&store), BASE)
        .compact(&db)
        .await?;
    let record_segments = RecordCompactor::new(Arc::clone(&store), BASE)
        .compact(&db)
        .await?;
    let compaction = started.elapsed();
    rows.push(BenchRow::single(
        "all",
        "compact",
        compaction,
        format!(
            "{} span segments, {} record segments",
            span_segments.len(),
            record_segments.len()
        ),
    ));

    let support_rows = support_workload(&reader, &support, &mut rows).await?;
    let coding_rows = coding_workload(&reader, &coding, &mut rows).await?;
    let record_rows = record_workload(&reader, &rag, &reviews, &mut rows).await?;

    print_report(&rows);
    write_scorecard(&rows)?;

    println!(
        "verified {} support queries, {} coding queries, and {} record queries",
        support_rows, coding_rows, record_rows
    );
    Ok(())
}

async fn support_workload(
    reader: &TraceLakeReader,
    support: &[Span],
    rows: &mut Vec<BenchRow>,
) -> Result<usize, Box<dyn Error>> {
    let failed_expected = count_traces(support, |span| span.status == SpanStatus::Error);
    let (p50, p95) = bench_search(reader, SUPPORT_NS, &failed_search(), failed_expected).await?;
    rows.push(BenchRow::new(
        "support-agent",
        "search status=error",
        p50,
        p95,
        format!("{failed_expected} traces"),
    ));

    let user_filter = predicate(
        "attributes.user_id",
        PathOperator::Eq,
        Some(json!("user-1")),
    );
    let user_expected = count_traces(support, |span| {
        span.attributes.get("user_id").and_then(Value::as_str) == Some("user-1")
    });
    let user_search = TraceSearch {
        filter: Some(user_filter),
        include_paths: vec![
            "trace.max_latency".to_string(),
            "attributes.region".to_string(),
        ],
        limit: 500,
        ..TraceSearch::default()
    };
    let projections = reader
        .search_traces(TENANT, SUPPORT_NS, &user_search)
        .await?;
    assert_eq!(projections.len(), user_expected, "documented user oracle");
    assert!(projections.iter().all(|summary| {
        summary.paths.contains_key("trace.max_latency")
            && summary.paths.contains_key("attributes.region")
    }));
    let (p50, p95) = bench_search(reader, SUPPORT_NS, &user_search, user_expected).await?;
    rows.push(BenchRow::new(
        "support-agent",
        "path filter + rollup projection",
        p50,
        p95,
        format!("{user_expected} traces"),
    ));

    let text_filter = predicate(
        "attributes.tool_output",
        PathOperator::Text,
        Some(json!("timeout")),
    );
    let text_expected = count_traces(support, |span| {
        span.attributes
            .get("tool_output")
            .and_then(Value::as_str)
            .is_some_and(|text| text.to_ascii_lowercase().contains("timeout"))
    });
    let text_search = TraceSearch {
        filter: Some(text_filter),
        limit: 500,
        ..TraceSearch::default()
    };
    let (p50, p95) = bench_search(reader, SUPPORT_NS, &text_search, text_expected).await?;
    rows.push(BenchRow::new(
        "support-agent",
        "attribute text filter",
        p50,
        p95,
        format!("{text_expected} traces"),
    ));

    let aggregate = AggregateRequest {
        group_by: vec!["attributes.region".to_string()],
        metrics: vec![
            AggregateMetric::Count,
            AggregateMetric::Avg {
                field: "attributes.latency_ms".to_string(),
            },
        ],
        filter: None,
        limit: 10,
    };
    let result = reader
        .aggregate_spans(TENANT, SUPPORT_NS, &aggregate)
        .await?;
    assert_eq!(result.rows.len(), 3, "support region oracle");
    let (p50, p95) = bench_span_aggregate(reader, SUPPORT_NS, &aggregate, 3).await?;
    rows.push(BenchRow::new(
        "support-agent",
        "aggregate by region",
        p50,
        p95,
        "3 regions".to_string(),
    ));

    Ok(4)
}

async fn coding_workload(
    reader: &TraceLakeReader,
    coding: &[Span],
    rows: &mut Vec<BenchRow>,
) -> Result<usize, Box<dyn Error>> {
    let repo_filter = predicate(
        "attributes.repo",
        PathOperator::Eq,
        Some(json!("tracelake")),
    );
    let repo_expected = count_traces(coding, |span| {
        span.attributes.get("repo").and_then(Value::as_str) == Some("tracelake")
    });
    let repo_search = TraceSearch {
        filter: Some(repo_filter),
        include_paths: vec!["trace.total_lines".to_string()],
        limit: 500,
        ..TraceSearch::default()
    };
    let summaries = reader
        .search_traces(TENANT, CODING_NS, &repo_search)
        .await?;
    assert_eq!(summaries.len(), repo_expected, "coding repo oracle");
    assert!(
        summaries
            .iter()
            .all(|summary| summary.paths.contains_key("trace.total_lines"))
    );
    let (p50, p95) = bench_search(reader, CODING_NS, &repo_search, repo_expected).await?;
    rows.push(BenchRow::new(
        "coding-agent",
        "repo filter + sum rollup",
        p50,
        p95,
        format!("{repo_expected} traces"),
    ));

    let language_filter = predicate(
        "attributes.language",
        PathOperator::Text,
        Some(json!("python")),
    );
    let language_expected = count_traces(coding, |span| {
        span.attributes.get("language").and_then(Value::as_str) == Some("python")
    });
    let language_search = TraceSearch {
        filter: Some(language_filter),
        limit: 500,
        ..TraceSearch::default()
    };
    let (p50, p95) = bench_search(reader, CODING_NS, &language_search, language_expected).await?;
    rows.push(BenchRow::new(
        "coding-agent",
        "declared text path",
        p50,
        p95,
        format!("{language_expected} traces"),
    ));

    let aggregate = AggregateRequest {
        group_by: vec!["attributes.repo".to_string()],
        metrics: vec![
            AggregateMetric::Count,
            AggregateMetric::Sum {
                field: "attributes.lines_changed".to_string(),
            },
        ],
        filter: None,
        limit: 10,
    };
    let result = reader
        .aggregate_spans(TENANT, CODING_NS, &aggregate)
        .await?;
    assert_eq!(result.rows.len(), 3, "coding repo aggregate oracle");
    let (p50, p95) = bench_span_aggregate(reader, CODING_NS, &aggregate, 3).await?;
    rows.push(BenchRow::new(
        "coding-agent",
        "aggregate lines by repo",
        p50,
        p95,
        "3 repositories".to_string(),
    ));

    Ok(3)
}

async fn record_workload(
    reader: &TraceLakeReader,
    rag: &[Record],
    reviews: &[Record],
    rows: &mut Vec<BenchRow>,
) -> Result<usize, Box<dyn Error>> {
    let relevance_expected = count_records(rag, |record| {
        record.get("relevance").and_then(Value::as_f64) >= Some(0.9)
    });
    let relevance_query = RecordQuery {
        filter: Some(RecordFilter::ge("relevance", json!(0.9))),
        projection: vec!["source".to_string(), "relevance".to_string()],
        limit: 500,
    };
    let result = reader
        .query_records(TENANT, SUPPORT_NS, "rag_documents", &relevance_query)
        .await?;
    assert_eq!(
        result.records.len(),
        relevance_expected,
        "rag relevance oracle"
    );
    let (p50, p95) = bench_record_query(
        reader,
        SUPPORT_NS,
        "rag_documents",
        &relevance_query,
        relevance_expected,
    )
    .await?;
    rows.push(BenchRow::new(
        "rag-documents",
        "typed range query",
        p50,
        p95,
        format!("{relevance_expected} records"),
    ));

    let approved_expected = count_records(reviews, |record| {
        record.get("approved").and_then(Value::as_bool) == Some(true)
    });
    let approved_query = RecordQuery {
        filter: Some(RecordFilter::eq("approved", json!(true))),
        projection: vec!["repo".to_string(), "score".to_string()],
        limit: 500,
    };
    let (p50, p95) = bench_record_query(
        reader,
        CODING_NS,
        "code_reviews",
        &approved_query,
        approved_expected,
    )
    .await?;
    rows.push(BenchRow::new(
        "code-reviews",
        "typed boolean query",
        p50,
        p95,
        format!("{approved_expected} records"),
    ));

    let aggregate = AggregateRequest {
        group_by: vec!["source".to_string()],
        metrics: vec![
            AggregateMetric::Count,
            AggregateMetric::Avg {
                field: "relevance".to_string(),
            },
        ],
        filter: None,
        limit: 10,
    };
    let result = reader
        .aggregate_records(TENANT, SUPPORT_NS, "rag_documents", &aggregate)
        .await?;
    assert_eq!(result.rows.len(), 3, "rag source aggregate oracle");
    let (p50, p95) =
        bench_record_aggregate(reader, SUPPORT_NS, "rag_documents", &aggregate, 3).await?;
    rows.push(BenchRow::new(
        "rag-documents",
        "aggregate by source",
        p50,
        p95,
        "3 sources".to_string(),
    ));

    Ok(3)
}

async fn declare_support_paths(catalog: &PathSchemaCatalog) -> Result<(), Box<dyn Error>> {
    let mut paths = BTreeMap::new();
    paths.insert(
        "attributes.user_id".to_string(),
        PathDeclaration {
            field_type: Some(PathType::String),
            filterable: Some(true),
            sortable: Some(true),
            group_by: Some(true),
            ..PathDeclaration::default()
        },
    );
    paths.insert(
        "attributes.region".to_string(),
        PathDeclaration {
            field_type: Some(PathType::String),
            filterable: Some(true),
            group_by: Some(true),
            materialize: Some(true),
            ..PathDeclaration::default()
        },
    );
    paths.insert(
        "attributes.latency_ms".to_string(),
        PathDeclaration {
            field_type: Some(PathType::I64),
            filterable: Some(true),
            group_by: Some(true),
            materialize: Some(true),
            ..PathDeclaration::default()
        },
    );
    paths.insert(
        "attributes.score".to_string(),
        PathDeclaration {
            field_type: Some(PathType::F64),
            filterable: Some(true),
            materialize: Some(true),
            ..PathDeclaration::default()
        },
    );
    paths.insert(
        "attributes.tool_output".to_string(),
        PathDeclaration {
            field_type: Some(PathType::String),
            full_text_search: Some(true),
            ..PathDeclaration::default()
        },
    );
    paths.insert(
        "trace.max_latency".to_string(),
        PathDeclaration {
            field_type: Some(PathType::I64),
            rollup: Some(Rollup::Max {
                source: "attributes.latency_ms".to_string(),
            }),
            ..PathDeclaration::default()
        },
    );

    catalog.declare_paths(TENANT, SUPPORT_NS, &paths).await?;
    Ok(())
}

async fn declare_coding_paths(catalog: &PathSchemaCatalog) -> Result<(), Box<dyn Error>> {
    let mut paths = BTreeMap::new();
    paths.insert(
        "attributes.repo".to_string(),
        PathDeclaration {
            field_type: Some(PathType::String),
            filterable: Some(true),
            group_by: Some(true),
            materialize: Some(true),
            ..PathDeclaration::default()
        },
    );
    paths.insert(
        "attributes.language".to_string(),
        PathDeclaration {
            field_type: Some(PathType::String),
            filterable: Some(true),
            full_text_search: Some(true),
            ..PathDeclaration::default()
        },
    );
    paths.insert(
        "attributes.lines_changed".to_string(),
        PathDeclaration {
            field_type: Some(PathType::I64),
            filterable: Some(true),
            group_by: Some(true),
            materialize: Some(true),
            ..PathDeclaration::default()
        },
    );
    paths.insert(
        "attributes.quality".to_string(),
        PathDeclaration {
            field_type: Some(PathType::F64),
            filterable: Some(true),
            materialize: Some(true),
            ..PathDeclaration::default()
        },
    );
    paths.insert(
        "attributes.tests_passed".to_string(),
        PathDeclaration {
            field_type: Some(PathType::Bool),
            filterable: Some(true),
            ..PathDeclaration::default()
        },
    );
    paths.insert(
        "trace.total_lines".to_string(),
        PathDeclaration {
            field_type: Some(PathType::F64),
            rollup: Some(Rollup::Sum {
                source: "attributes.lines_changed".to_string(),
            }),
            ..PathDeclaration::default()
        },
    );

    catalog.declare_paths(TENANT, CODING_NS, &paths).await?;
    Ok(())
}

fn support_spans() -> Vec<Span> {
    let base = Utc
        .with_ymd_and_hms(2026, 10, 1, 12, 0, 0)
        .single()
        .expect("base timestamp");
    let mut spans = Vec::new();

    for trace in 0..300usize {
        for step in 0..6usize {
            let failed = trace.is_multiple_of(13) && step == 1;
            let timeout = (trace * 7 + step * 11) % 41 == 0;
            let region = ["us", "eu", "apac"][trace % 3];
            let start = base + Duration::milliseconds((trace * 10 + step) as i64);
            spans.push(Span {
                tenant_id: TENANT.to_string(),
                namespace: SUPPORT_NS.to_string(),
                trace_id: format!("support-{trace:05}"),
                span_id: format!("s-{step:02}"),
                parent_span_id: (step > 0).then(|| "s-00".to_string()),
                span_type: if step == 0 {
                    SpanType::Agent
                } else if step == 1 {
                    SpanType::Tool
                } else {
                    SpanType::Llm
                },
                name: format!("step-{step}"),
                start_time: start,
                end_time: Some(start + Duration::milliseconds(80 + step as i64)),
                status: if failed {
                    SpanStatus::Error
                } else {
                    SpanStatus::Ok
                },
                attributes: json!({
                    "user_id": format!("user-{}", trace % 20),
                    "region": region,
                    "latency_ms": 80 + ((trace * 7 + step * 13) % 900) as i64,
                    "score": 0.55 + (trace % 5) as f64 * 0.09,
                    "tool_output": if failed || timeout {
                        "Tool timeout after 30s"
                    } else {
                        "search returned 3 documents"
                    },
                }),
                input: Some(json!({ "prompt": format!("support question {trace}-{step}") })),
                output: Some(json!({ "text": format!("answer {trace}-{step}") })),
                tokens: Some(TokenUsage {
                    prompt: 100,
                    completion: 40,
                    total: 140,
                }),
                cost_usd: Some(0.001),
                model: Some(
                    if trace.is_multiple_of(2) {
                        "gpt-4o"
                    } else {
                        "claude-sonnet"
                    }
                    .to_string(),
                ),
                provider: Some("openai".to_string()),
                error: failed.then(|| "tool timeout after 30s".to_string()),
                tags: vec!["support".to_string()],
                scores: vec![EvalScore {
                    name: "quality".to_string(),
                    value: 0.8,
                }],
            });
        }
    }

    spans
}

fn coding_spans() -> Vec<Span> {
    let base = Utc
        .with_ymd_and_hms(2026, 10, 2, 9, 0, 0)
        .single()
        .expect("base timestamp");
    let mut spans = Vec::new();

    for trace in 0..150usize {
        for step in 0..8usize {
            let start = base + Duration::milliseconds((trace * 12 + step) as i64);
            let tests_passed = step != 7 || !trace.is_multiple_of(5);
            let repo = ["tracelake", "langsmith", "braintrust"][trace % 3];
            spans.push(Span {
                tenant_id: TENANT.to_string(),
                namespace: CODING_NS.to_string(),
                trace_id: format!("coding-{trace:05}"),
                span_id: format!("c-{step:02}"),
                parent_span_id: (step > 0).then(|| "c-00".to_string()),
                span_type: if step == 0 {
                    SpanType::Agent
                } else if step == 7 {
                    SpanType::Eval
                } else {
                    SpanType::Tool
                },
                name: format!("edit-{step}"),
                start_time: start,
                end_time: Some(start + Duration::milliseconds(150 + step as i64)),
                status: if trace.is_multiple_of(17) && step == 7 {
                    SpanStatus::Error
                } else {
                    SpanStatus::Ok
                },
                attributes: json!({
                    "repo": repo,
                    "language": if trace.is_multiple_of(2) { "rust" } else { "python" },
                    "file_path": format!("src/module_{step}.rs"),
                    "lines_changed": ((trace * 3 + step) % 200) as i64,
                    "quality": 0.5 + (trace % 5) as f64 * 0.1,
                    "tests_passed": tests_passed,
                }),
                input: Some(json!({ "prompt": format!("edit module {step}") })),
                output: Some(json!({ "text": format!("changed module {step}") })),
                tokens: Some(TokenUsage {
                    prompt: 300,
                    completion: 80,
                    total: 380,
                }),
                cost_usd: Some(0.0015),
                model: None,
                provider: Some("local".to_string()),
                error: (trace.is_multiple_of(17) && step == 7)
                    .then(|| "tests failed after 3 attempts".to_string()),
                tags: vec!["coding".to_string()],
                scores: Vec::new(),
            });
        }
    }

    spans
}

fn rag_schema() -> TableSchema {
    TableSchema::builder("rag_documents")
        .required_field("doc_id", FieldType::String)
        .field("source", FieldType::String)
        .field("tokens", FieldType::I64)
        .field("relevance", FieldType::F64)
        .field("grounded", FieldType::Bool)
        .field("citation", FieldType::Json)
        .primary_key("doc_id")
        .build()
        .expect("rag schema is valid")
}

fn review_schema() -> TableSchema {
    TableSchema::builder("code_reviews")
        .required_field("review_id", FieldType::String)
        .field("repo", FieldType::String)
        .field("score", FieldType::F64)
        .field("approved", FieldType::Bool)
        .field("comments", FieldType::String)
        .primary_key("review_id")
        .build()
        .expect("review schema is valid")
}

fn rag_records() -> Vec<Record> {
    (0..400)
        .map(|index| {
            Record::new()
                .set("doc_id", json!(format!("doc-{index:04}")))
                .set("source", json!(["wiki", "arxiv", "internal"][index % 3]))
                .set("tokens", json!(100 + index % 900))
                .set("relevance", json!((index % 100) as f64 / 100.0))
                .set("grounded", json!(!index.is_multiple_of(4)))
                .set("citation", json!({ "page": index % 50 }))
        })
        .collect()
}

fn review_records() -> Vec<Record> {
    (0..120)
        .map(|index| {
            Record::new()
                .set("review_id", json!(format!("review-{index:04}")))
                .set(
                    "repo",
                    json!(["tracelake", "langsmith", "braintrust"][index % 3]),
                )
                .set("score", json!(0.4 + (index % 6) as f64 * 0.1))
                .set("approved", json!(!index.is_multiple_of(3)))
                .set(
                    "comments",
                    json!(format!("review comment {index} about tests")),
                )
        })
        .collect()
}

fn failed_search() -> TraceSearch {
    TraceSearch {
        status: Some(SpanStatus::Error),
        limit: 500,
        ..TraceSearch::default()
    }
}

fn predicate(path: &str, op: PathOperator, value: Option<Value>) -> PathFilter {
    PathFilter::Predicate(PathPredicate {
        scope: FilterScope::Any,
        path: path.to_string(),
        op,
        value,
    })
}

fn count_traces<F>(spans: &[Span], predicate: F) -> usize
where
    F: Fn(&Span) -> bool,
{
    spans
        .iter()
        .filter(|span| predicate(span))
        .map(|span| span.trace_id.as_str())
        .collect::<BTreeSet<_>>()
        .len()
}

fn count_records<F>(records: &[Record], predicate: F) -> usize
where
    F: Fn(&Record) -> bool,
{
    records.iter().filter(|record| predicate(record)).count()
}

async fn bench_search(
    reader: &TraceLakeReader,
    namespace: &str,
    search: &TraceSearch,
    expected: usize,
) -> Result<(f64, f64), Box<dyn Error>> {
    let mut durations = Vec::with_capacity(ITERATIONS);
    for _ in 0..ITERATIONS {
        let started = Instant::now();
        let summaries = reader.search_traces(TENANT, namespace, search).await?;
        durations.push(started.elapsed());
        if summaries.len() != expected {
            return Err(format!(
                "search oracle: expected {expected} traces, found {}",
                summaries.len()
            )
            .into());
        }
    }
    Ok(percentiles(&mut durations))
}

async fn bench_record_query(
    reader: &TraceLakeReader,
    namespace: &str,
    table: &str,
    query: &RecordQuery,
    expected: usize,
) -> Result<(f64, f64), Box<dyn Error>> {
    let mut durations = Vec::with_capacity(ITERATIONS);
    for _ in 0..ITERATIONS {
        let started = Instant::now();
        let result = reader
            .query_records(TENANT, namespace, table, query)
            .await?;
        durations.push(started.elapsed());
        if result.records.len() != expected {
            return Err(format!(
                "{table} oracle: expected {expected} records, found {}",
                result.records.len()
            )
            .into());
        }
    }
    Ok(percentiles(&mut durations))
}

async fn bench_span_aggregate(
    reader: &TraceLakeReader,
    namespace: &str,
    request: &AggregateRequest,
    expected_rows: usize,
) -> Result<(f64, f64), Box<dyn Error>> {
    let mut durations = Vec::with_capacity(ITERATIONS);
    for _ in 0..ITERATIONS {
        let started = Instant::now();
        let result = reader.aggregate_spans(TENANT, namespace, request).await?;
        durations.push(started.elapsed());
        if result.rows.len() != expected_rows {
            return Err(format!(
                "span aggregate oracle: expected {expected_rows} rows, found {}",
                result.rows.len()
            )
            .into());
        }
    }
    Ok(percentiles(&mut durations))
}

async fn bench_record_aggregate(
    reader: &TraceLakeReader,
    namespace: &str,
    table: &str,
    request: &AggregateRequest,
    expected_rows: usize,
) -> Result<(f64, f64), Box<dyn Error>> {
    let mut durations = Vec::with_capacity(ITERATIONS);
    for _ in 0..ITERATIONS {
        let started = Instant::now();
        let result = reader
            .aggregate_records(TENANT, namespace, table, request)
            .await?;
        durations.push(started.elapsed());
        if result.rows.len() != expected_rows {
            return Err(format!(
                "{table} aggregate oracle: expected {expected_rows} rows, found {}",
                result.rows.len()
            )
            .into());
        }
    }
    Ok(percentiles(&mut durations))
}

fn percentiles(durations: &mut [StdDuration]) -> (f64, f64) {
    durations.sort();
    let count = durations.len().max(1);
    let pick = |percent: f64| {
        durations[((count - 1) as f64 * percent).round() as usize].as_secs_f64() * 1000.0
    };
    (pick(0.50), pick(0.95))
}

struct BenchRow {
    scenario: &'static str,
    phase: &'static str,
    p50_ms: f64,
    p95_ms: f64,
    oracle: String,
}

impl BenchRow {
    fn new(
        scenario: &'static str,
        phase: &'static str,
        p50_ms: f64,
        p95_ms: f64,
        oracle: String,
    ) -> Self {
        Self {
            scenario,
            phase,
            p50_ms,
            p95_ms,
            oracle,
        }
    }

    fn single(
        scenario: &'static str,
        phase: &'static str,
        elapsed: StdDuration,
        oracle: String,
    ) -> Self {
        let ms = elapsed.as_secs_f64() * 1000.0;
        Self::new(scenario, phase, ms, ms, oracle)
    }
}

fn print_report(rows: &[BenchRow]) {
    println!();
    println!("| Scenario | Phase | p50 | p95 | Oracle |");
    println!("|---|---|---|---|---|");
    for row in rows {
        println!(
            "| {} | {} | {:.2} ms | {:.2} ms | {} |",
            row.scenario, row.phase, row.p50_ms, row.p95_ms, row.oracle
        );
    }
}

fn write_scorecard(rows: &[BenchRow]) -> Result<(), Box<dyn Error>> {
    let scorecard = json!({
        "example": "schema-tour",
        "tenant": TENANT,
        "namespaces": [SUPPORT_NS, CODING_NS],
        "span_schemas": {
            SUPPORT_NS: {
                "declared": [
                    "attributes.user_id",
                    "attributes.region",
                    "attributes.latency_ms",
                    "attributes.score",
                    "attributes.tool_output",
                    "trace.max_latency"
                ],
                "materialized": ["attributes.region", "attributes.latency_ms", "attributes.score"],
                "full_text_search": ["attributes.tool_output"],
                "rollups": {"trace.max_latency": "max(attributes.latency_ms)"}
            },
            CODING_NS: {
                "declared": [
                    "attributes.repo",
                    "attributes.language",
                    "attributes.lines_changed",
                    "attributes.quality",
                    "attributes.tests_passed",
                    "trace.total_lines"
                ],
                "materialized": ["attributes.repo", "attributes.lines_changed", "attributes.quality"],
                "full_text_search": ["attributes.language"],
                "rollups": {"trace.total_lines": "sum(attributes.lines_changed)"}
            }
        },
        "record_tables": {
            "rag_documents": {
                "primary_key": "doc_id",
                "fields": ["doc_id", "source", "tokens", "relevance", "grounded", "citation"]
            },
            "code_reviews": {
                "primary_key": "review_id",
                "fields": ["review_id", "repo", "score", "approved", "comments"]
            }
        },
        "results": rows
            .iter()
            .map(|row| json!({
                "scenario": row.scenario,
                "phase": row.phase,
                "p50_ms": row.p50_ms,
                "p95_ms": row.p95_ms,
                "oracle": row.oracle,
            }))
            .collect::<Vec<_>>()
    });

    let path = std::path::Path::new("target/schema-tour-benchmark.json");
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, serde_json::to_vec_pretty(&scorecard)?)?;
    println!("scorecard: {}", path.display());
    Ok(())
}

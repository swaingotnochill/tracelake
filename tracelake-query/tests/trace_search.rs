//! End-to-end tests of the trace search engine: spans are written to hot
//! stores, compacted into several segments, partly re-sent or extended in
//! later layers, and every search is checked against a straightforward
//! reference computed from the merged spans.

use chrono::{DateTime, Duration, TimeZone, Utc};
use serde_json::{Value, json};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use tracelake_compact::{Compactor, read_manifest};
use tracelake_core::{EvalScore, SegmentFileKind, Span, SpanStatus, SpanType, TokenUsage};
use tracelake_ingest::TraceLakeDb;
use tracelake_query::trace_search::{SearchRequest, SearchResponse};
use tracelake_query::{PathFilter, TraceLakeReader, merge_spans};

const BASE_PATH: &str = "tracelake/segments";
const TENANT: &str = "tenant-1";
const NAMESPACE: &str = "default";
const WORDS: [&str; 6] = ["alpha", "beta", "gamma", "delta", "omega", "sigma"];
const MODELS: [&str; 3] = ["model-a", "model-b", "model-c"];
const TAGS: [&str; 3] = ["tag-x", "tag-y", "tag-z"];

/// A small deterministic generator (64-bit LCG).
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 1, 12, 0, 0).unwrap()
}

fn span(trace: usize, span: usize, rng: &mut Lcg) -> Span {
    let start = base_time()
        + Duration::seconds(trace as i64 * 10)
        + Duration::milliseconds(span as i64 * 7);
    let status = match rng.below(10) {
        0 => SpanStatus::Error,
        1 => SpanStatus::Timeout,
        _ => SpanStatus::Ok,
    };
    let words: Vec<&str> = (0..2).map(|_| WORDS[rng.below(6) as usize]).collect();
    Span {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        trace_id: format!("trace-{trace:03}"),
        span_id: format!("span-{span}"),
        parent_span_id: (span > 0).then(|| "span-0".to_string()),
        span_type: if span == 0 {
            SpanType::Agent
        } else if rng.chance(50) {
            SpanType::Tool
        } else {
            SpanType::Llm
        },
        name: if span == 0 {
            format!("root-{}", ["a", "b"][rng.below(2) as usize])
        } else {
            "step".to_string()
        },
        start_time: start,
        end_time: rng
            .chance(85)
            .then(|| start + Duration::milliseconds(rng.below(1_000) as i64)),
        status: status.clone(),
        attributes: json!({
            "user": format!("u{}", rng.below(4)),
            "n": rng.below(10),
            "note": format!("note {}", WORDS[rng.below(6) as usize]),
            "labels": (0..rng.below(3)).map(|_| TAGS[rng.below(3) as usize]).collect::<Vec<_>>(),
        }),
        input: Some(Value::String(words.join(" "))),
        output: rng.chance(50).then(|| json!({ "text": "done" })),
        tokens: rng.chance(60).then(|| TokenUsage {
            prompt: 1,
            completion: 1,
            total: rng.below(500) as u32,
        }),
        cost_usd: rng.chance(60).then(|| rng.below(100) as f64 / 1000.0),
        model: rng
            .chance(60)
            .then(|| MODELS[rng.below(3) as usize].to_string()),
        provider: None,
        error: (status == SpanStatus::Error).then(|| "boom".to_string()),
        tags: if rng.chance(30) {
            vec![TAGS[rng.below(3) as usize].to_string()]
        } else {
            Vec::new()
        },
        scores: if rng.chance(30) {
            vec![EvalScore {
                name: "quality".to_string(),
                value: rng.below(100) as f64 / 100.0,
            }]
        } else {
            Vec::new()
        },
    }
}

/// Layers of spans, oldest first; the last layer stays hot.
fn corpus(seed: u64) -> Vec<Vec<Span>> {
    let mut rng = Lcg(seed);
    let mut layers: Vec<Vec<Span>> = vec![Vec::new(); 4];
    for trace in 0..60 {
        let spans = 1 + rng.below(5) as usize;
        let home = rng.below(4) as usize;
        for index in 0..spans {
            // Most spans sit with their trace; some arrive in a later layer.
            let layer = if rng.chance(15) {
                (home + 1 + rng.below(2) as usize).min(3)
            } else {
                home
            };
            layers[layer].push(span(trace, index, &mut rng));
        }
        if rng.chance(10) {
            // A span re-sent in the last layer with new values.
            let mut resent = span(trace, 0, &mut rng);
            resent.status = SpanStatus::Error;
            resent.error = Some("resent".to_string());
            layers[3].push(resent);
        }
    }
    layers
}

async fn compact_layer(store: &Arc<dyn ObjectStore>, spans: &[Span]) {
    let db = TraceLakeDb::open_in_memory("/trace-search-source")
        .await
        .expect("db opens");
    db.put_spans(spans).await.expect("spans write");
    Compactor::new(Arc::clone(store), BASE_PATH)
        .compact(&db)
        .await
        .expect("compaction succeeds");
}

/// A reader whose segments hold every layer but the last, which is hot.
async fn reader(layers: &[Vec<Span>], deleted: &[&str]) -> TraceLakeReader {
    reader_and_db(layers, deleted).await.0
}

/// Like [`reader`], also returning the hot store for later writes.
async fn reader_and_db(layers: &[Vec<Span>], deleted: &[&str]) -> (TraceLakeReader, TraceLakeDb) {
    let (store, db) = layered_store(layers, deleted).await;
    (TraceLakeReader::new(db.clone(), store, BASE_PATH), db)
}

/// The segment store and hot store behind [`reader`].
async fn layered_store(
    layers: &[Vec<Span>],
    deleted: &[&str],
) -> (Arc<dyn ObjectStore>, TraceLakeDb) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for layer in &layers[..layers.len() - 1] {
        if !layer.is_empty() {
            compact_layer(&store, layer).await;
        }
    }
    let db = TraceLakeDb::open_in_memory("/trace-search-hot")
        .await
        .expect("db opens");
    if let Some(hot) = layers.last().filter(|hot| !hot.is_empty()) {
        db.put_spans(hot).await.expect("hot spans write");
    }
    for trace_id in deleted {
        db.delete_trace(TENANT, NAMESPACE, trace_id)
            .await
            .expect("delete");
    }
    (store, db)
}

async fn search(reader: &TraceLakeReader, body: Value) -> SearchResponse {
    let mut full = json!({ "tenant_id": TENANT, "namespace": NAMESPACE });
    if let (Value::Object(full), Value::Object(body)) = (&mut full, body) {
        full.extend(body);
    }
    let request =
        SearchRequest::from_json(&serde_json::to_vec(&full).unwrap()).expect("request parses");
    reader.search_page(request).await.expect("search succeeds")
}

/// Walks every page of a search with a small page size.
async fn walk(
    reader: &TraceLakeReader,
    body: &Value,
    limit: usize,
) -> (Vec<String>, SearchResponse) {
    let mut ids = Vec::new();
    let mut cursor: Option<String> = None;
    let first = loop {
        let mut page_body = body.clone();
        page_body["limit"] = json!(limit);
        if let Some(cursor) = &cursor {
            page_body["cursor"] = json!(cursor);
        }
        let page = search(reader, page_body).await;
        ids.extend(page.traces.iter().map(|trace| trace.trace_id.clone()));
        match page.next_cursor.clone() {
            Some(next) => cursor = Some(next),
            None => break page,
        }
    };
    (ids, first)
}

/// Merged spans per trace, deleted traces left out.
fn merged(layers: &[Vec<Span>], deleted: &[&str]) -> BTreeMap<String, Vec<Span>> {
    let ids: BTreeSet<String> = layers
        .iter()
        .flatten()
        .map(|span| span.trace_id.clone())
        .collect();
    ids.into_iter()
        .filter(|id| !deleted.contains(&id.as_str()))
        .map(|id| {
            let parts: Vec<Vec<Span>> = layers
                .iter()
                .map(|layer| {
                    layer
                        .iter()
                        .filter(|span| span.trace_id == id)
                        .cloned()
                        .collect()
                })
                .collect();
            (id, merge_spans(&parts))
        })
        .collect()
}

fn rank(status: &SpanStatus) -> u8 {
    match status {
        SpanStatus::Ok => 0,
        SpanStatus::Timeout => 1,
        SpanStatus::Error => 2,
    }
}

fn status_name(spans: &[Span]) -> &'static str {
    match spans
        .iter()
        .map(|span| rank(&span.status))
        .max()
        .unwrap_or(0)
    {
        2 => "error",
        1 => "timeout",
        _ => "ok",
    }
}

fn root(spans: &[Span]) -> &Span {
    let ids: HashSet<&str> = spans.iter().map(|span| span.span_id.as_str()).collect();
    let earliest = |pick: &dyn Fn(&Span) -> bool| {
        spans.iter().filter(|span| pick(span)).min_by(|a, b| {
            a.start_time
                .cmp(&b.start_time)
                .then_with(|| a.span_id.cmp(&b.span_id))
        })
    };
    earliest(&|span| span.parent_span_id.is_none())
        .or_else(|| {
            earliest(&|span| {
                span.parent_span_id
                    .as_deref()
                    .is_some_and(|p| !ids.contains(p))
            })
        })
        .or_else(|| earliest(&|_| true))
        .expect("trace has spans")
}

fn duration_ms(start: DateTime<Utc>, end: DateTime<Utc>) -> f64 {
    (end - start).num_nanoseconds().unwrap() as f64 / 1e6
}

fn trace_duration(spans: &[Span]) -> Option<f64> {
    let start = spans.iter().map(|span| span.start_time).min()?;
    let end = spans.iter().filter_map(|span| span.end_time).max()?;
    Some(duration_ms(start, end))
}

fn sum_cost(spans: &[Span]) -> Option<f64> {
    let mut sorted: Vec<&Span> = spans.iter().collect();
    sorted.sort_by(|a, b| {
        a.start_time
            .cmp(&b.start_time)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    let costs: Vec<f64> = sorted.iter().filter_map(|span| span.cost_usd).collect();
    (!costs.is_empty()).then(|| costs.iter().sum())
}

fn error_spans(spans: &[Span]) -> Option<f64> {
    let errors = spans
        .iter()
        .filter(|span| span.status == SpanStatus::Error)
        .count();
    Some(errors as f64)
}

fn tokens(spans: &[Span]) -> Option<f64> {
    let all: Vec<u64> = spans
        .iter()
        .filter_map(|span| span.tokens.as_ref().map(|t| u64::from(t.total)))
        .collect();
    (!all.is_empty()).then(|| all.iter().sum::<u64>() as f64)
}

fn score(spans: &[Span], name: Option<&str>) -> Option<f64> {
    spans
        .iter()
        .flat_map(|span| span.scores.iter())
        .filter(|score| name.is_none_or(|name| score.name == name))
        .map(|score| score.value)
        .reduce(f64::max)
}

fn text_tokens(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(str::to_lowercase)
        .collect()
}

fn span_text(span: &Span) -> Vec<String> {
    let mut tokens = text_tokens(&span.name);
    for value in [&span.input, &span.output].into_iter().flatten() {
        tokens.extend(text_tokens(&value.to_string()));
    }
    tokens.extend(span.error.iter().flat_map(|error| text_tokens(error)));
    tokens
}

/// A reference predicate over one trace's merged spans.
type Reference = Box<dyn Fn(&[Span]) -> bool>;

/// A reference sort value over one trace's merged spans.
type SortRef = Box<dyn Fn(&[Span]) -> Option<f64>>;

/// Expected trace ids in order for a search.
fn expected(
    traces: &BTreeMap<String, Vec<Span>>,
    keep: &Reference,
    value: &SortRef,
    desc: bool,
) -> Vec<String> {
    let mut rows: Vec<(Option<f64>, &String)> = traces
        .iter()
        .filter(|(_, spans)| keep(spans))
        .map(|(id, spans)| (value(spans), id))
        .collect();
    rows.sort_by(|(a, a_id), (b, b_id)| {
        let by_value = match (a, b) {
            (Some(a), Some(b)) => {
                if desc {
                    b.total_cmp(a)
                } else {
                    a.total_cmp(b)
                }
            }
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        };
        by_value.then_with(|| a_id.cmp(b_id))
    });
    rows.into_iter().map(|(_, id)| id.clone()).collect()
}

fn start_value() -> SortRef {
    Box::new(|spans: &[Span]| {
        spans
            .iter()
            .map(|span| span.start_time.timestamp_nanos_opt().unwrap() as f64)
            .reduce(f64::min)
    })
}

fn filter_cases() -> Vec<(Value, Reference)> {
    let t0 = base_time() + Duration::seconds(150);
    let t1 = base_time() + Duration::seconds(420);
    let path = |filter: Value| -> Reference {
        let filter: PathFilter = serde_json::from_value(filter).unwrap();
        Box::new(move |spans: &[Span]| {
            filter.matches_trace_spans(&spans.iter().collect::<Vec<_>>())
        })
    };
    vec![
        (json!({}), Box::new(|_: &[Span]| true)),
        (
            json!({ "status": "error" }),
            Box::new(|spans: &[Span]| status_name(spans) == "error"),
        ),
        (
            json!({ "status": ["ok", "timeout"] }),
            Box::new(|spans: &[Span]| status_name(spans) != "error"),
        ),
        (
            json!({ "model": "model-a" }),
            Box::new(|spans: &[Span]| spans.iter().any(|s| s.model.as_deref() == Some("model-a"))),
        ),
        (
            json!({ "models": ["model-b", "model-c"] }),
            Box::new(|spans: &[Span]| {
                spans
                    .iter()
                    .any(|s| matches!(s.model.as_deref(), Some("model-b" | "model-c")))
            }),
        ),
        (
            json!({ "tags": ["tag-y"] }),
            Box::new(|spans: &[Span]| spans.iter().any(|s| s.tags.iter().any(|t| t == "tag-y"))),
        ),
        (
            json!({ "span_type": "tool" }),
            Box::new(|spans: &[Span]| spans.iter().any(|s| s.span_type == SpanType::Tool)),
        ),
        (
            json!({ "root_name_prefix": "root-a" }),
            Box::new(|spans: &[Span]| root(spans).name.starts_with("root-a")),
        ),
        (
            json!({ "time_start": t0, "time_end": t1 }),
            Box::new(move |spans: &[Span]| {
                let start = spans.iter().map(|s| s.start_time).min().unwrap();
                start >= t0 && start <= t1
            }),
        ),
        (
            json!({ "span_latency_ms": { "min": 100, "max": 400 } }),
            Box::new(|spans: &[Span]| {
                spans.iter().any(|s| {
                    s.end_time
                        .is_some_and(|e| (100.0..=400.0).contains(&duration_ms(s.start_time, e)))
                })
            }),
        ),
        (
            json!({ "trace_latency_ms": { "min": 500 } }),
            Box::new(|spans: &[Span]| trace_duration(spans).is_some_and(|d| d >= 500.0)),
        ),
        (
            json!({ "span_cost_usd": { "min": 0.05 } }),
            Box::new(|spans: &[Span]| spans.iter().any(|s| s.cost_usd.is_some_and(|c| c >= 0.05))),
        ),
        (
            json!({ "trace_cost_usd": { "max": 0.08 } }),
            Box::new(|spans: &[Span]| sum_cost(spans).is_some_and(|c| c <= 0.08)),
        ),
        (
            json!({ "scores": [{ "name": "quality", "scope": "span", "min": 0.5 }] }),
            Box::new(|spans: &[Span]| {
                spans
                    .iter()
                    .flat_map(|s| &s.scores)
                    .any(|s| s.name == "quality" && s.value >= 0.5)
            }),
        ),
        (
            json!({ "scores": [{ "name": "quality", "scope": "trace", "max": 0.4 }] }),
            Box::new(|spans: &[Span]| score(spans, Some("quality")).is_some_and(|v| v <= 0.4)),
        ),
        (
            json!({ "text_query": "alpha" }),
            Box::new(|spans: &[Span]| {
                spans
                    .iter()
                    .any(|s| span_text(s).contains(&"alpha".to_string()))
            }),
        ),
        (
            json!({ "text_query": "beta AND gamma" }),
            Box::new(|spans: &[Span]| {
                spans.iter().any(|s| {
                    let t = span_text(s);
                    t.contains(&"beta".to_string()) && t.contains(&"gamma".to_string())
                })
            }),
        ),
        (
            json!({ "text_query": "alpha AND NOT beta" }),
            alpha_without_beta(),
        ),
        (json!({ "text_query": "alpha -beta" }), alpha_without_beta()),
        (
            json!({ "text_query": "alpha NOT beta" }),
            alpha_without_beta(),
        ),
        (
            json!({ "text_query": "\"delta omega\"" }),
            Box::new(|spans: &[Span]| {
                spans.iter().any(|s| {
                    span_text(s)
                        .windows(2)
                        .any(|w| w[0] == "delta" && w[1] == "omega")
                })
            }),
        ),
        (
            json!({ "filter": { "predicate": { "scope": "any", "path": "attributes.user", "op": "eq", "value": "u1" } } }),
            path(
                json!({ "predicate": { "scope": "any", "path": "attributes.user", "op": "eq", "value": "u1" } }),
            ),
        ),
        (
            json!({ "filter": { "predicate": { "scope": "all", "path": "attributes.n", "op": "lt", "value": 7 } } }),
            path(
                json!({ "predicate": { "scope": "all", "path": "attributes.n", "op": "lt", "value": 7 } }),
            ),
        ),
        (
            json!({ "filter": { "predicate": { "scope": "root", "path": "attributes.n", "op": "ge", "value": 5 } } }),
            path(
                json!({ "predicate": { "scope": "root", "path": "attributes.n", "op": "ge", "value": 5 } }),
            ),
        ),
        (
            json!({ "filter": { "predicate": { "scope": "any", "path": "attributes.note", "op": "contains", "value": "te sig" } } }),
            path(
                json!({ "predicate": { "scope": "any", "path": "attributes.note", "op": "contains", "value": "te sig" } }),
            ),
        ),
        (
            json!({ "filter": { "not": { "predicate": { "scope": "any", "path": "attributes.user", "op": "ne", "value": "u0" } } } }),
            path(
                json!({ "not": { "predicate": { "scope": "any", "path": "attributes.user", "op": "ne", "value": "u0" } } }),
            ),
        ),
        (
            json!({ "filter": { "predicate": { "scope": "trace", "path": "trace.status", "op": "eq", "value": "timeout" } } }),
            path(
                json!({ "predicate": { "scope": "trace", "path": "trace.status", "op": "eq", "value": "timeout" } }),
            ),
        ),
        (
            json!({ "filter": { "predicate": { "scope": "any", "path": "attributes.missing", "op": "exists" } } }),
            Box::new(|_: &[Span]| false),
        ),
    ]
}

/// Custom filters checked against the span-by-span evaluator.
fn more_path_cases() -> Vec<Value> {
    let p = |scope: &str, path: &str, op: &str, value: Value| json!({ "predicate": { "scope": scope, "path": path, "op": op, "value": value } });
    let e = |scope: &str, path: &str| json!({ "predicate": { "scope": scope, "path": path, "op": "exists" } });
    vec![
        p("any", "attributes.labels", "contains", json!("tag-x")),
        p("all", "attributes.labels", "contains", json!("tag-y")),
        p("any", "attributes.labels", "contains_any", json!(["tag-x", "tag-z"])),
        p("root", "attributes.labels", "contains_all", json!(["tag-x", "tag-y"])),
        e("any", "attributes.labels"),
        p("any", "attributes.note", "text", json!("Gamma")),
        p("any", "attributes.user", "in", json!(["u0", "u3"])),
        p("trace", "trace.span_count", "ge", json!(3)),
        p("trace", "trace.error_count", "gt", json!(0)),
        p("trace", "trace.has_error", "eq", json!(false)),
        p("trace", "trace.status", "ne", json!("ok")),
        p("trace", "trace.duration_ms", "gt", json!(500)),
        p("trace", "trace.max_latency_ms", "le", json!(300)),
        p("trace", "trace.total_cost", "gt", json!(0.05)),
        p("trace", "trace.total_tokens", "lt", json!(400)),
        p("trace", "trace.models", "contains", json!("model-b")),
        p("trace", "trace.span_types", "contains_any", json!(["tool"])),
        p("trace", "trace.tool_calls", "ge", json!(2)),
        p("trace", "trace.max_score", "ge", json!(0.5)),
        p("trace", "trace.min_score", "lt", json!(0.3)),
        p("trace", "trace.error", "exists", Value::Null),
        p("trace", "trace.trace_id", "eq", json!("trace-012")),
        p("trace", "trace.attributes.user", "eq", json!("u2")),
        json!({ "and": [e("any", "attributes.labels"), { "or": [p("trace", "trace.span_count", "lt", json!(2)), { "not": p("root", "attributes.n", "gt", json!(4)) }] }] }),
    ]
    .into_iter()
    .map(|filter| match filter["predicate"]["op"] == "exists" {
        true => {
            let mut filter = filter;
            if let Some(predicate) = filter["predicate"].as_object_mut() {
                predicate.remove("value");
            }
            filter
        }
        false => filter,
    })
    .collect()
}

fn alpha_without_beta() -> Reference {
    Box::new(|spans: &[Span]| {
        spans.iter().any(|s| {
            let t = span_text(s);
            t.contains(&"alpha".to_string()) && !t.contains(&"beta".to_string())
        })
    })
}

fn sort_cases() -> Vec<(Value, SortRef, bool)> {
    vec![
        (
            json!({ "by": "date", "order": "desc" }),
            start_value(),
            true,
        ),
        (
            json!({ "by": "date", "order": "asc" }),
            start_value(),
            false,
        ),
        (
            json!({ "by": "duration", "order": "desc" }),
            Box::new(trace_duration),
            true,
        ),
        (
            json!({ "by": "cost", "order": "asc" }),
            Box::new(sum_cost),
            false,
        ),
        (
            json!({ "by": "tokens", "order": "desc" }),
            Box::new(tokens),
            true,
        ),
        (
            json!({ "by": "errors", "order": "desc" }),
            Box::new(error_spans),
            true,
        ),
        (
            json!({ "by": "errors", "order": "asc" }),
            Box::new(error_spans),
            false,
        ),
        (
            json!({ "by": "score", "order": "desc", "score_name": "quality" }),
            Box::new(|s: &[Span]| score(s, Some("quality"))),
            true,
        ),
        (
            json!({ "by": "score", "order": "asc" }),
            Box::new(|s: &[Span]| score(s, None)),
            false,
        ),
    ]
}

#[tokio::test]
async fn every_filter_and_sort_matches_the_reference_across_layers() {
    let deleted = ["trace-007", "trace-031"];
    for seed in [1_u64, 2, 3] {
        let layers = corpus(seed);
        let reader = reader(&layers, &deleted).await;
        let traces = merged(&layers, &deleted);
        for (filters, keep) in filter_cases() {
            let want = expected(&traces, &keep, &start_value(), true);
            let (got, last) = walk(&reader, &filters, 7).await;
            assert_eq!(got, want, "seed {seed} filters {filters}");
            assert_eq!(last.total, want.len(), "seed {seed} total for {filters}");
        }
        for filter in more_path_cases() {
            let parsed: PathFilter = serde_json::from_value(filter.clone()).unwrap();
            let keep: Reference = Box::new(move |spans: &[Span]| {
                parsed.matches_trace_spans(&spans.iter().collect::<Vec<_>>())
            });
            let want = expected(&traces, &keep, &start_value(), true);
            let (got, _) = walk(&reader, &json!({ "filter": filter }), 11).await;
            assert_eq!(got, want, "seed {seed} filter {filter}");
        }
        for (sort, value, desc) in sort_cases() {
            let keep: Reference = Box::new(|_: &[Span]| true);
            let want = expected(&traces, &keep, &value, desc);
            let (got, _) = walk(&reader, &json!({ "sort": sort }), 9).await;
            assert_eq!(got, want, "seed {seed} sort {sort}");
        }
    }
}

#[tokio::test]
async fn summaries_carry_the_merged_trace_values() {
    let layers = corpus(5);
    let reader = reader(&layers, &[]).await;
    let traces = merged(&layers, &[]);
    let (ids, _) = walk(&reader, &json!({}), 1000).await;
    let page = search(&reader, json!({ "limit": 1000 })).await;
    assert_eq!(ids.len(), traces.len());
    for row in &page.traces {
        let spans = &traces[&row.trace_id];
        assert_eq!(row.span_count as usize, spans.len(), "{}", row.trace_id);
        assert_eq!(row.status, status_name(spans), "{}", row.trace_id);
        assert_eq!(
            row.error_count as usize,
            spans
                .iter()
                .filter(|s| s.status == SpanStatus::Error)
                .count()
        );
        assert_eq!(row.root.span_id, root(spans).span_id);
        let models: BTreeSet<String> = spans.iter().filter_map(|s| s.model.clone()).collect();
        assert_eq!(row.models, models.into_iter().collect::<Vec<_>>());
        assert_eq!(row.tokens.map(|t| t as f64), tokens(spans));
        match (row.cost_usd, sum_cost(spans)) {
            (Some(a), Some(b)) => assert!((a - b).abs() < 1e-9),
            (a, b) => assert_eq!(a, b),
        }
        let input = root(spans)
            .input
            .as_ref()
            .and_then(Value::as_str)
            .map(str::to_string);
        assert_eq!(row.root.input_preview, input, "{}", row.trace_id);
    }
}

fn one_span(trace_id: &str, span_id: &str, seconds: i64, model: &str) -> Span {
    let mut rng = Lcg(9);
    let mut span = span(0, 0, &mut rng);
    span.trace_id = trace_id.to_string();
    span.span_id = span_id.to_string();
    span.parent_span_id = (span_id != "root").then(|| "root".to_string());
    span.start_time = base_time() + Duration::seconds(seconds);
    span.end_time = Some(span.start_time + Duration::milliseconds(5));
    span.model = Some(model.to_string());
    span.status = SpanStatus::Ok;
    span.error = None;
    span
}

#[tokio::test]
async fn a_late_span_in_a_pruned_segment_still_counts() {
    // Segment 1: the trace's root, early, with model-a. Segment 2: a late,
    // failing span of the same trace with model-b, a day later, plus an
    // unrelated trace. A search for model-a in the first hour prunes segment
    // 2 but must still report the whole trace.
    let mut late = one_span("trace-late", "late", 86_400, "model-b");
    late.status = SpanStatus::Error;
    let layers = vec![
        vec![one_span("trace-late", "root", 0, "model-a")],
        vec![late, one_span("trace-other", "root", 86_400, "model-b")],
        vec![],
    ];
    let reader = reader(&layers, &[]).await;
    let page = search(
        &reader,
        json!({
            "model": "model-a",
            "time_end": base_time() + Duration::seconds(3_600),
        }),
    )
    .await;
    assert_eq!(page.segments_total, 2);
    assert_eq!(page.segments_pruned, 1);
    assert_eq!(page.segments_examined, 1);
    assert_eq!(page.traces.len(), 1);
    assert_eq!(page.traces[0].span_count, 2);
    assert_eq!(page.traces[0].status, "error");
    assert_eq!(page.traces[0].models, vec!["model-a", "model-b"]);

    let none = search(&reader, json!({ "model": "model-c" })).await;
    assert_eq!(none.segments_pruned, 2);
    assert!(none.traces.is_empty());
    assert_eq!(none.total, 0);
    assert_eq!(none.next_cursor, None);
}

#[tokio::test]
async fn text_on_a_replaced_span_copy_does_not_match() {
    let mut old = one_span("trace-1", "root", 0, "model-a");
    old.input = Some(json!("ancient words"));
    let mut new = old.clone();
    new.input = Some(json!("fresh words"));
    // Re-sent while hot, and re-sent after both copies were compacted.
    let cases = [
        vec![vec![old.clone()], vec![new.clone()]],
        vec![vec![old.clone()], vec![new.clone()], vec![]],
    ];
    for layers in cases {
        let reader = reader_with_extra(&layers, one_span("trace-2", "root", 5, "model-a")).await;
        let count = |text: &'static str| {
            let reader = reader.clone();
            async move {
                search(&reader, json!({ "text_query": text }))
                    .await
                    .traces
                    .len()
            }
        };
        assert_eq!(count("ancient").await, 0, "{} layers", layers.len());
        assert_eq!(count("fresh").await, 1);
        assert_eq!(count("words").await, 1);
    }
}

/// A cached merged trace must not be reused after an earlier segment leaves
/// the manifest: its spans' segment positions shift.
#[tokio::test]
async fn layered_traces_stay_right_when_an_earlier_segment_is_removed() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = TraceLakeDb::open_in_memory("/trace-search-shift")
        .await
        .expect("db opens");
    let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
    let reader = TraceLakeReader::new(db.clone(), Arc::clone(&store), BASE_PATH);
    let mut b1 = one_span("trace-b", "b1", 10, "model-a");
    b1.input = Some(json!("needle"));
    let mut b2 = one_span("trace-b", "b2", 11, "model-a");
    b2.input = Some(json!("other"));
    for batch in [
        vec![one_span("trace-a", "a1", 0, "model-a")],
        vec![b1],
        vec![b2],
    ] {
        db.put_spans(&batch).await.expect("write");
        compactor.compact(&db).await.expect("compact");
    }
    let ids = |page: SearchResponse| -> Vec<String> {
        page.traces
            .into_iter()
            .map(|trace| trace.trace_id)
            .collect()
    };
    let needle = json!({ "text_query": "needle" });
    assert_eq!(ids(search(&reader, needle.clone()).await), ["trace-b"]);
    db.delete_trace(TENANT, NAMESPACE, "trace-a")
        .await
        .expect("delete");
    compactor.compact(&db).await.expect("compact");
    let manifest = tracelake_compact::read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
        .await
        .expect("manifest reads")
        .expect("manifest exists");
    assert_eq!(
        manifest.segments.len(),
        2,
        "the emptied segment left the manifest"
    );
    assert_eq!(ids(search(&reader, needle).await), ["trace-b"]);
    let other = search(&reader, json!({ "text_query": "other" })).await;
    assert_eq!(ids(other), ["trace-b"]);
}

#[tokio::test]
async fn hot_text_search_sees_every_write() {
    let (reader, db) = reader_and_db(&[vec![], vec![]], &[]).await;
    for round in 0..4 {
        let mut span = one_span(&format!("trace-{round}"), "root", round, "model-a");
        span.input = Some(json!(format!("marker{round} shared")));
        db.put_spans(&[span]).await.expect("write");
        let found = search(&reader, json!({ "text_query": format!("marker{round}") })).await;
        assert_eq!(
            found.traces.len(),
            1,
            "round {round}: the newest write is searchable"
        );
        let shared = search(&reader, json!({ "text_query": "shared" })).await;
        assert_eq!(shared.total, round as usize + 1, "round {round}");
    }
}

/// A reader over `layers` with one more span written hot.
async fn reader_with_extra(layers: &[Vec<Span>], extra: Span) -> TraceLakeReader {
    let (reader, db) = reader_and_db(layers, &[]).await;
    db.put_spans(&[extra]).await.expect("write");
    reader
}

#[tokio::test]
async fn paging_during_ingestion_neither_repeats_nor_skips() {
    let layers = corpus(11);
    let (reader, db) = reader_and_db(&layers, &[]).await;
    let before: BTreeSet<String> = merged(&layers, &[]).keys().cloned().collect();
    let body = json!({ "sort": { "by": "date", "order": "asc" }, "limit": 5 });
    let mut seen = Vec::new();
    let mut cursor: Option<String> = None;
    let mut rng = Lcg(77);
    let mut added = 0;
    loop {
        let mut page_body = body.clone();
        if let Some(cursor) = &cursor {
            page_body["cursor"] = json!(cursor);
        }
        let page = search(&reader, page_body).await;
        seen.extend(page.traces.iter().map(|t| t.trace_id.clone()));
        // New traces arrive between pages, before and after the cursor.
        let mut fresh = span(500 + added, 0, &mut rng);
        fresh.start_time =
            base_time() + Duration::seconds(if added % 2 == 0 { -100 } else { 100_000 });
        fresh.end_time = None;
        db.put_spans(&[fresh]).await.expect("write");
        added += 1;
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    let unique: BTreeSet<String> = seen.iter().cloned().collect();
    assert_eq!(unique.len(), seen.len(), "no trace is listed twice");
    assert!(
        before.is_subset(&unique),
        "every trace present at the start is listed"
    );
}

#[tokio::test]
async fn totals_are_capped_and_cursors_are_tied_to_their_search() {
    let spans: Vec<Span> = (0..10_050)
        .map(|n| one_span(&format!("t{n:05}"), "root", n as i64, "model-a"))
        .collect();
    let reader = reader(&[spans, vec![]], &[]).await;
    let page = search(&reader, json!({ "limit": 3 })).await;
    assert_eq!(page.total, 10_000);
    assert!(page.total_capped);
    let cursor = page.next_cursor.expect("more pages");
    let again = search(&reader, json!({ "limit": 3 })).await;
    assert_eq!(
        again.next_cursor.as_deref(),
        Some(cursor.as_str()),
        "cursors are deterministic"
    );
    let request = SearchRequest::from_json(
        &serde_json::to_vec(&json!({ "tenant_id": TENANT, "namespace": NAMESPACE, "model": "model-a", "cursor": cursor }))
            .unwrap(),
    )
    .unwrap();
    let error = reader
        .search_page(request)
        .await
        .expect_err("cursor of another search");
    assert!(error.to_string().contains("different filters or sort"));
}

#[tokio::test]
async fn payloads_come_from_the_newest_copy() {
    let mut old = one_span("trace-1", "root", 0, "model-a");
    old.input = Some(json!({ "prompt": "old" }));
    let mut hot = old.clone();
    hot.input = Some(json!({ "prompt": "new", "long": "x".repeat(2000) }));
    let child = one_span("trace-1", "child", 1, "model-a");
    let reader = reader(&[vec![old, child], vec![hot]], &[]).await;
    let payload = reader
        .get_span_payload(TENANT, NAMESPACE, "trace-1", "root")
        .await
        .unwrap()
        .expect("span exists");
    let value = serde_json::to_value(&payload).unwrap();
    assert_eq!(value["input"]["prompt"], "new");
    let child = reader
        .get_span_payload(TENANT, NAMESPACE, "trace-1", "child")
        .await
        .unwrap()
        .expect("child");
    let value = serde_json::to_value(&child).unwrap();
    assert_eq!(value["input"], json!(child_input()));
    assert!(
        reader
            .get_span_payload(TENANT, NAMESPACE, "trace-1", "nope")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        reader
            .get_span_payload(TENANT, NAMESPACE, "trace-x", "root")
            .await
            .unwrap()
            .is_none()
    );
}

fn child_input() -> Value {
    one_span("trace-1", "child", 1, "model-a").input.unwrap()
}

#[tokio::test]
async fn namespace_values_cover_hot_and_compacted_spans() {
    let layers = corpus(3);
    let reader = reader(&layers, &[]).await;
    let values = reader.namespace_values(TENANT, NAMESPACE).await.unwrap();
    let all: Vec<&Span> = layers.iter().flatten().collect();
    let models: BTreeSet<String> = all.iter().filter_map(|s| s.model.clone()).collect();
    let tags: BTreeSet<String> = all.iter().flat_map(|s| s.tags.clone()).collect();
    assert_eq!(values.models, models.into_iter().collect::<Vec<_>>());
    assert_eq!(values.tags, tags.into_iter().collect::<Vec<_>>());
    assert_eq!(values.score_names, vec!["quality"]);
    assert!(values.span_types.contains(&"agent".to_string()));
    assert!(values.has_spans);
    let empty = reader.namespace_values(TENANT, "empty").await.unwrap();
    assert!(!empty.has_spans);
}

/// Rewrites every manifest as a version before summary files wrote it: no
/// summary file and none of the statistics a summary gives.
async fn strip_summaries(store: &Arc<dyn ObjectStore>) {
    let mut manifest = tracelake_compact::read_manifest(store, BASE_PATH, TENANT, NAMESPACE)
        .await
        .expect("manifest reads")
        .expect("manifest exists");
    for entry in &mut manifest.segments {
        entry
            .files
            .retain(|file| file.kind != tracelake_core::SegmentFileKind::Summary);
        entry.stats.trace_start_min = None;
        entry.stats.trace_start_max = None;
        entry.stats.models = None;
        entry.stats.statuses = None;
        entry.stats.span_types = None;
        entry.stats.tags = None;
        entry.stats.score_names = None;
    }
    tracelake_compact::publish_manifest(store, BASE_PATH, &manifest)
        .await
        .expect("manifest publishes");
}

/// Every filter case against the reference.
async fn check_filters(
    reader: &TraceLakeReader,
    traces: &BTreeMap<String, Vec<Span>>,
    label: &str,
) {
    for (filters, keep) in filter_cases() {
        let want = expected(traces, &keep, &start_value(), true);
        let (got, last) = walk(reader, &filters, 7).await;
        assert_eq!(got, want, "{label}: filters {filters}");
        assert_eq!(last.total, want.len(), "{label}: total for {filters}");
    }
}

#[tokio::test]
async fn segments_written_before_summaries_search_the_same_before_and_after_backfill() {
    let deleted = ["trace-007"];
    let layers = corpus(4);
    let traces = merged(&layers, &deleted);
    let (store, db) = layered_store(&layers, &deleted).await;
    strip_summaries(&store).await;
    let legacy = TraceLakeReader::new(db.clone(), Arc::clone(&store), BASE_PATH);
    check_filters(&legacy, &traces, "built from packs").await;

    let written = Compactor::new(Arc::clone(&store), BASE_PATH)
        .backfill_summaries()
        .await
        .expect("backfill runs");
    assert_eq!(written, layers.len() - 1);
    check_filters(&legacy, &traces, "same reader after backfill").await;
    let fresh = TraceLakeReader::new(db, store, BASE_PATH);
    check_filters(&fresh, &traces, "fresh reader after backfill").await;
}

#[tokio::test]
async fn status_and_model_search_do_not_read_trace_packs() {
    let mut rng = Lcg(91);
    let mut error = span(0, 0, &mut rng);
    error.status = SpanStatus::Error;
    error.error = Some("failed".into());
    error.model = Some("model-error".into());
    let mut ok = span(1, 0, &mut rng);
    ok.status = SpanStatus::Ok;
    ok.error = None;
    ok.model = Some("model-ok".into());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    compact_layer(&store, &[error, ok]).await;

    let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
        .await
        .expect("manifest reads")
        .expect("manifest exists");
    for entry in &manifest.segments {
        let pack = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .expect("trace pack exists");
        store
            .delete(&slatedb::object_store::path::Path::from(pack.path.as_str()))
            .await
            .expect("trace pack deleted");
    }
    let db = TraceLakeDb::open_in_memory("/trace-search-no-packs")
        .await
        .expect("db opens");
    let reader = TraceLakeReader::new(db, store, BASE_PATH);

    let failed = search(&reader, json!({ "status": "error" })).await;
    assert_eq!(failed.total, 1);
    assert_eq!(failed.traces[0].trace_id, "trace-000");
    let modelled = search(&reader, json!({ "model": "model-ok" })).await;
    assert_eq!(modelled.total, 1);
    assert_eq!(modelled.traces[0].trace_id, "trace-001");
}

#[tokio::test]
async fn layered_searches_do_not_read_trace_packs() {
    let layers = corpus(5);
    let traces = merged(&layers, &[]);
    let (store, db) = layered_store(&layers, &[]).await;
    let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
        .await
        .expect("manifest reads")
        .expect("manifest exists");
    for entry in &manifest.segments {
        let pack = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .expect("trace pack exists");
        store
            .delete(&slatedb::object_store::path::Path::from(pack.path.as_str()))
            .await
            .expect("trace pack deleted");
    }
    let reader = TraceLakeReader::new(db, store, BASE_PATH);
    for (filters, keep) in filter_cases() {
        let indexed_path = filters["filter"]["predicate"]["op"] != "text";
        let text_query = filters["text_query"].is_null();
        if !indexed_path || !text_query {
            continue;
        }
        let want = expected(&traces, &keep, &start_value(), true);
        let (got, last) = walk(&reader, &filters, 7).await;
        assert_eq!(got, want, "filters {filters}");
        assert_eq!(last.total, want.len(), "total for {filters}");
    }
}

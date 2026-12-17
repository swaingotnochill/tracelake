//! Differential tests for the search read paths. `PackRead::Needed` decodes
//! only what a search uses; `PackRead::Everything` decodes every span in
//! full, as search always did. Over generated corpora in every storage state
//! the two must return the same summaries for every search.

use super::{PackRead, TraceSearch, TraceSummary};
use crate::path_filter::{FilterScope, PathFilter, PathOperator, PathPredicate};
use crate::trace_fetch::TraceLakeReader;
use chrono::{DateTime, Duration, TimeZone, Utc};
use serde_json::json;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use std::sync::Arc;
use tracelake_compact::Compactor;
use tracelake_core::{Span, SpanStatus, SpanType};
use tracelake_ingest::TraceLakeDb;

const BASE_PATH: &str = "tracelake/segments";
const TENANT: &str = "tenantid-1";
const NAMESPACE: &str = "default";

/// Corpus seeds. Each gives different span counts, times, statuses, models,
/// and texts.
const SEEDS: [u64; 2] = [42, 20_261_123];

/// Traces per corpus, split into two compaction batches by trace id.
const TRACES: usize = 36;

/// Spans start within this many seconds of the corpus base time.
const WINDOW_SECONDS: i64 = 1_000;

const MODELS: [Option<&str>; 3] = [Some("gpt-4o"), Some("claude-sonnet-4-5"), None];
const WORDS: [&str; 6] = [
    "refund",
    "invoice",
    "shipping",
    "timeout",
    "weather",
    "hallucination",
];

/// SplitMix64: a small deterministic generator, so a failure names its seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize]
    }
}

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 1, 0, 0, 0).unwrap()
}

fn random_span(rng: &mut Rng, trace_id: &str, span_id: &str) -> Span {
    let status = match rng.below(20) {
        0..=11 => SpanStatus::Ok,
        12..=16 => SpanStatus::Error,
        _ => SpanStatus::Timeout,
    };
    let error = (status == SpanStatus::Error && rng.below(4) > 0)
        .then(|| format!("{} failed after {}s", rng.pick(&WORDS), rng.below(60)));
    let text =
        |rng: &mut Rng| format!("{} {} {}", rng.pick(&WORDS), rng.pick(&WORDS), rng.below(9));

    Span {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        trace_id: trace_id.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        span_type: SpanType::Llm,
        name: format!("step {}", rng.pick(&WORDS)),
        start_time: base_time()
            + Duration::nanoseconds(rng.below(WINDOW_SECONDS as u64 * 1_000_000_000) as i64),
        end_time: None,
        status,
        attributes: json!({ "user_id": format!("u{}", rng.below(4)) }),
        input: Some(json!({ "prompt": text(rng) })),
        output: (rng.below(3) > 0).then(|| json!({ "text": text(rng) })),
        tokens: None,
        cost_usd: None,
        model: rng.pick(&MODELS).map(str::to_string),
        provider: None,
        error,
        tags: Vec::new(),
        scores: Vec::new(),
    }
}

/// One generated corpus: two batches to compact, in trace id order, and the
/// writes that follow compaction.
struct Corpus {
    batches: [Vec<Span>; 2],
    /// Hot copies of compacted spans with changed fields, new spans in
    /// compacted traces, and traces that only ever exist hot.
    later: Vec<Span>,
    /// Traces to delete, some compacted, some with hot spans.
    deleted: Vec<String>,
}

fn corpus(seed: u64) -> Corpus {
    let mut rng = Rng(seed);
    let mut batches = [Vec::new(), Vec::new()];
    let mut later = Vec::new();
    let mut deleted = Vec::new();

    for trace in 0..TRACES {
        let trace_id = format!("trace-{trace:03}");
        let spans: Vec<Span> = (0..1 + rng.below(5))
            .map(|span| random_span(&mut rng, &trace_id, &format!("span-{span}")))
            .collect();

        match rng.below(6) {
            // A hot copy of a compacted span: same id, other fields.
            0 => {
                let mut changed = random_span(&mut rng, &trace_id, &spans[0].span_id);
                if rng.below(2) == 0 {
                    changed.start_time = spans[0].start_time;
                }
                later.push(changed);
            }
            // A span that arrives after its trace was compacted.
            1 => later.push(random_span(&mut rng, &trace_id, "span-late")),
            2 => deleted.push(trace_id.clone()),
            _ => {}
        }
        batches[usize::from(trace >= TRACES / 2)].extend(spans);
    }
    for trace in 0..4 {
        let trace_id = format!("trace-hot-{trace}");
        later.push(random_span(&mut rng, &trace_id, "span-0"));
        if trace == 0 {
            deleted.push(trace_id);
        }
    }

    Corpus {
        batches,
        later,
        deleted,
    }
}

/// The storage states a corpus is searched in.
#[derive(Debug, Clone, Copy)]
enum State {
    /// Nothing compacted; later writes and deletes applied.
    HotOnly,
    /// Two segments, an empty hot store.
    CompactedOnly,
    /// Two segments under hot overrides, late spans, hot-only traces, and
    /// hot tombstones.
    Mixed,
    /// `Mixed` compacted once more: tombstones folded into the manifest and
    /// segments rewritten, then one more hot write.
    Recompacted,
}

async fn reader_in(state: State, corpus: &Corpus) -> TraceLakeReader {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = TraceLakeDb::open_in_memory("/search-differential")
        .await
        .expect("db should open");
    let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);

    for batch in &corpus.batches {
        db.put_spans(batch).await.expect("batch should write");
        if !matches!(state, State::HotOnly) {
            compact(&compactor, &db).await;
        }
    }
    if !matches!(state, State::CompactedOnly) {
        if !corpus.later.is_empty() {
            db.put_spans(&corpus.later)
                .await
                .expect("later spans should write");
        }
        for trace_id in &corpus.deleted {
            db.delete_trace(TENANT, NAMESPACE, trace_id)
                .await
                .expect("trace should delete");
        }
    }
    if matches!(state, State::Recompacted) {
        compact(&compactor, &db).await;
        let mut fresh = corpus.later[0].clone();
        fresh.span_id = "span-fresh".to_string();
        db.put_spans(&[fresh])
            .await
            .expect("fresh span should write");
    }

    TraceLakeReader::new(db, store, BASE_PATH)
}

/// One compaction pass as the server runs it: compact, then recount the hot
/// span statistics.
async fn compact(compactor: &Compactor, db: &TraceLakeDb) {
    compactor.compact(db).await.expect("pass should compact");
    db.recount_hot_spans().await.expect("recount should run");
}

/// Every combination of the filters the viewer sends, plus searches with a
/// path filter or a projection, which must keep reading payloads.
fn searches() -> Vec<TraceSearch> {
    let tenth = (
        base_time() + Duration::seconds(3 * WINDOW_SECONDS / 10),
        base_time() + Duration::seconds(4 * WINDOW_SECONDS / 10),
    );
    let statuses = [None, Some(SpanStatus::Ok), Some(SpanStatus::Error)];
    let models = [None, Some("gpt-4o")];
    let times = [(None, None), (Some(tenth.0), Some(tenth.1))];
    let texts = [None, Some("refund"), Some("nomatchword")];
    let limits = [3, 1_000];

    let mut all = Vec::new();
    for status in &statuses {
        for model in models {
            for (time_start, time_end) in times {
                for text in texts {
                    for limit in limits {
                        all.push(TraceSearch {
                            time_start,
                            time_end,
                            status: status.clone(),
                            model: model.map(str::to_string),
                            text_query: text.map(str::to_string),
                            limit,
                            ..TraceSearch::default()
                        });
                    }
                }
            }
        }
    }

    // Values the grid leaves out, one at a time.
    let single = |change: fn(&mut TraceSearch)| {
        let mut search = TraceSearch::default();
        change(&mut search);
        search
    };
    all.push(single(|search| search.status = Some(SpanStatus::Timeout)));
    all.push(single(|search| {
        search.model = Some("no-such-model".to_string())
    }));
    all.push(single(|search| {
        search.model = Some("claude-sonnet-4-5".to_string())
    }));
    all.push(single(|search| {
        search.text_query = Some("timeout".to_string())
    }));
    all.push(single(|search| search.limit = 1));
    all.push(TraceSearch {
        time_start: Some(tenth.1),
        ..TraceSearch::default()
    });
    all.push(TraceSearch {
        time_end: Some(tenth.0),
        text_query: Some("hallucination".to_string()),
        ..TraceSearch::default()
    });

    let by_user = PathFilter::Predicate(PathPredicate {
        scope: FilterScope::Any,
        path: "attributes.user_id".to_string(),
        op: PathOperator::Eq,
        value: Some(json!("u1")),
    });
    for text in [None, Some("refund")] {
        all.push(TraceSearch {
            filter: Some(by_user.clone()),
            text_query: text.map(str::to_string),
            ..TraceSearch::default()
        });
        all.push(TraceSearch {
            include_paths: vec!["attributes.user_id".to_string()],
            status: Some(SpanStatus::Error),
            text_query: text.map(str::to_string),
            ..TraceSearch::default()
        });
    }
    all
}

async fn search(
    reader: &TraceLakeReader,
    search: &TraceSearch,
    read: PackRead,
) -> Vec<TraceSummary> {
    reader
        .search_traces_reading(TENANT, NAMESPACE, search, read)
        .await
        .expect("search should succeed")
}

/// Runs every search both ways over every corpus in one storage state and
/// requires identical summaries.
async fn compare_read_paths_in(state: State) {
    let searches = searches();
    let mut non_empty = 0;
    let mut truncated = 0;

    for seed in SEEDS {
        let reader = reader_in(state, &corpus(seed)).await;
        // Only a fully compacted namespace lets a search skip the hot scan;
        // every state with hot spans must still scan.
        assert_eq!(
            reader
                .db
                .may_hold_hot_spans(TENANT, NAMESPACE)
                .await
                .expect("ceiling should read"),
            !matches!(state, State::CompactedOnly),
            "seed {seed}, {state:?}"
        );

        for query in &searches {
            let needed = search(&reader, query, PackRead::Needed).await;
            let everything = search(&reader, query, PackRead::Everything).await;
            assert_eq!(
                needed, everything,
                "seed {seed}, {state:?}, search {query:?}"
            );

            non_empty += usize::from(!needed.is_empty());
            truncated += usize::from(needed.len() == query.limit);
        }
    }

    // The comparison only means something if searches find traces and the
    // limit cuts some of them off.
    assert!(
        non_empty > searches.len() / 2,
        "{non_empty} searches found traces"
    );
    assert!(
        truncated > SEEDS.len(),
        "{truncated} searches hit the limit"
    );
}

#[tokio::test]
async fn read_paths_agree_on_hot_spans() {
    compare_read_paths_in(State::HotOnly).await;
}

#[tokio::test]
async fn read_paths_agree_on_compacted_segments() {
    compare_read_paths_in(State::CompactedOnly).await;
}

#[tokio::test]
async fn read_paths_agree_on_segments_under_hot_overrides_and_deletes() {
    compare_read_paths_in(State::Mixed).await;
}

#[tokio::test]
async fn read_paths_agree_after_deletes_are_compacted() {
    compare_read_paths_in(State::Recompacted).await;
}

/// Trace ids of every trace a text query should find, most recent match
/// first, computed from the spans alone.
fn expected_text_matches(spans: &[Span], word: &str) -> Vec<String> {
    let mut latest: std::collections::HashMap<&str, DateTime<Utc>> =
        std::collections::HashMap::new();
    let mut matching: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for span in spans {
        let seen = latest.entry(&span.trace_id).or_insert(span.start_time);
        *seen = (*seen).max(span.start_time);
        let text = format!("{:?} {:?} {:?}", span.input, span.output, span.error);
        if text.contains(word) || span.name.contains(word) {
            matching.insert(&span.trace_id);
        }
    }

    let mut ids: Vec<&str> = matching.into_iter().collect();
    ids.sort_by(|a, b| latest[b].cmp(&latest[a]).then_with(|| a.cmp(b)));
    ids.into_iter().map(str::to_string).collect()
}

#[tokio::test]
async fn a_text_search_returns_its_most_recent_matches_every_time() {
    const LIMIT: usize = 5;
    let corpus = corpus(SEEDS[0]);
    let spans: Vec<Span> = corpus.batches.concat();
    let expected = expected_text_matches(&spans, "refund");
    assert!(
        expected.len() > 3 * LIMIT,
        "the corpus must hold many more matches than the limit"
    );
    let query = TraceSearch {
        text_query: Some("refund".to_string()),
        limit: LIMIT,
        ..TraceSearch::default()
    };

    for state in [State::CompactedOnly, State::HotOnly] {
        let only_batches = Corpus {
            batches: corpus.batches.clone(),
            later: Vec::new(),
            deleted: Vec::new(),
        };
        let reader = reader_in(state, &only_batches).await;

        for attempt in 0..3 {
            let found: Vec<String> = reader
                .search_traces(TENANT, NAMESPACE, &query)
                .await
                .expect("text search should succeed")
                .into_iter()
                .map(|summary| summary.trace_id)
                .collect();
            assert_eq!(found, expected[..LIMIT], "{state:?}, attempt {attempt}");
        }
    }
}

#[tokio::test]
async fn an_invalid_text_query_is_refused_the_same_hot_compacted_or_empty() {
    let corpus = corpus(SEEDS[0]);
    let only_batches = Corpus {
        batches: corpus.batches.clone(),
        later: Vec::new(),
        deleted: Vec::new(),
    };
    let empty = TraceLakeReader::new(
        TraceLakeDb::open_in_memory("/search-invalid-text")
            .await
            .expect("db should open"),
        Arc::new(InMemory::new()),
        BASE_PATH,
    );
    let readers = [
        reader_in(State::HotOnly, &only_batches).await,
        reader_in(State::CompactedOnly, &only_batches).await,
        reader_in(State::Mixed, &corpus).await,
        empty,
    ];
    let with_text = |text: &str| TraceSearch {
        text_query: Some(text.to_string()),
        ..TraceSearch::default()
    };

    for reader in &readers {
        for text in [
            "it's",
            "apply-patch: upstream",
            "\"refund",
            "(refund",
            "refund AND",
            "foo:",
            "[1]",
        ] {
            let error = reader
                .search_traces(TENANT, NAMESPACE, &with_text(text))
                .await
                .expect_err("a malformed text query should be refused");
            assert!(
                matches!(
                    &error,
                    crate::QueryError::InvalidQuery { reason } if reason.starts_with("invalid text_query: ")
                ),
                "{text:?}: {error}"
            );
        }
        for text in [
            "refund",
            "apply-patch",
            "\"refund failed\"",
            "refund AND (timeout OR invoice)",
            "foo\\:bar",
        ] {
            reader
                .search_traces(TENANT, NAMESPACE, &with_text(text))
                .await
                .expect("a well-formed text query should search");
        }
    }
}

/// A span `seconds` after the base time whose only searchable text is
/// `text`, with nothing random about it.
fn span_at(
    trace_id: &str,
    span_id: &str,
    seconds: i64,
    status: SpanStatus,
    model: Option<&str>,
    text: &str,
) -> Span {
    Span {
        name: "step".to_string(),
        start_time: base_time() + Duration::seconds(seconds),
        status,
        input: Some(json!({ "prompt": text })),
        output: None,
        model: model.map(str::to_string),
        error: None,
        ..random_span(&mut Rng(7), trace_id, span_id)
    }
}

/// One expected summary: trace id, span count, worst status, matched spans.
type ExpectedSummary = (String, u64, SpanStatus, u64);

/// What a search must list, computed from the raw spans alone. A trace is
/// listed when one of its spans satisfies the structural filters (time,
/// status, model) and, with a text query, one of its spans, not necessarily
/// the same, holds the word. Its span count and status cover ALL its spans;
/// its matched spans are the structurally matching ones.
fn expected_summaries(spans: &[Span], search: &TraceSearch) -> Vec<ExpectedSummary> {
    let mut traces: std::collections::BTreeMap<&str, Vec<&Span>> = Default::default();
    for span in spans {
        traces.entry(&span.trace_id).or_default().push(span);
    }
    let structural = |span: &Span| {
        search
            .time_start
            .is_none_or(|start| span.start_time >= start)
            && search.time_end.is_none_or(|end| span.start_time <= end)
            && search
                .status
                .as_ref()
                .is_none_or(|wanted| &span.status == wanted)
            && search
                .model
                .as_ref()
                .is_none_or(|wanted| span.model.as_ref() == Some(wanted))
    };
    let mentions = |span: &Span, word: &str| {
        let prompt = span
            .input
            .as_ref()
            .and_then(|input| input["prompt"].as_str());
        prompt.is_some_and(|prompt| prompt.split(' ').any(|token| token == word))
    };

    traces
        .into_iter()
        .filter(|(_, spans)| {
            spans.iter().any(|span| structural(span))
                && search
                    .text_query
                    .as_ref()
                    .is_none_or(|word| spans.iter().any(|span| mentions(span, word)))
        })
        .map(|(trace_id, spans)| {
            let has = |status: SpanStatus| spans.iter().any(|span| span.status == status);
            let worst = if has(SpanStatus::Error) {
                SpanStatus::Error
            } else if has(SpanStatus::Timeout) {
                SpanStatus::Timeout
            } else {
                SpanStatus::Ok
            };
            let matched = spans.iter().filter(|span| structural(span)).count();
            (
                trace_id.to_string(),
                spans.len() as u64,
                worst,
                matched as u64,
            )
        })
        .collect()
}

/// Three groups of spans written one after the other. Their times do not
/// overlap, so once each group has its own segment a time filter prunes
/// whole segments, while `trace-a`, `trace-b`, `trace-z`, and `trace-zz`
/// each have spans in more than one group, and the span that mentions a
/// word is often not the span that matches the other filters.
fn time_separated_groups() -> [Vec<Span>; 3] {
    let gpt = Some("gpt-4o");
    [
        vec![
            span_at("trace-a", "s1", 0, SpanStatus::Error, gpt, "refund please"),
            span_at("trace-b", "s1", 10, SpanStatus::Ok, None, "hello"),
            span_at("trace-z", "s1", 20, SpanStatus::Ok, gpt, "refund later"),
        ],
        vec![
            // Sorts above the first segment's watermark: compacted next.
            span_at("trace-z", "s2", 1_000, SpanStatus::Timeout, None, "nothing"),
            span_at("trace-zz", "s1", 1_020, SpanStatus::Ok, gpt, "invoice"),
            // Sort below it: these stay hot however often compaction runs.
            span_at("trace-a", "s2", 1_010, SpanStatus::Ok, None, "hello there"),
            span_at("trace-b", "s2", 1_030, SpanStatus::Error, gpt, "refund now"),
        ],
        vec![span_at(
            "trace-zz",
            "s2",
            2_000,
            SpanStatus::Ok,
            None,
            "refund again",
        )],
    ]
}

/// Every time window, status, model, and text combination over the groups.
fn whole_trace_searches() -> Vec<TraceSearch> {
    let at = |seconds: i64| Some(base_time() + Duration::seconds(seconds));
    let windows = [
        (None, None),
        (at(900), None),
        (None, at(100)),
        (at(900), at(1_500)),
        (at(1_900), None),
        (at(5), at(15)),
    ];

    let mut searches = Vec::new();
    for (time_start, time_end) in windows {
        for status in [None, Some(SpanStatus::Ok), Some(SpanStatus::Error)] {
            for model in [None, Some("gpt-4o")] {
                for text in [None, Some("refund"), Some("invoice"), Some("nomatchword")] {
                    searches.push(TraceSearch {
                        time_start,
                        time_end,
                        status: status.clone(),
                        model: model.map(str::to_string),
                        text_query: text.map(str::to_string),
                        ..TraceSearch::default()
                    });
                }
            }
        }
    }
    searches
}

#[tokio::test]
async fn summaries_match_an_oracle_whatever_is_compacted_or_pruned() {
    let groups = time_separated_groups();
    let all_spans: Vec<Span> = groups.concat();
    let searches = whole_trace_searches();

    // How many of the groups are compacted, each into its own segment,
    // before the next is written: none, one, two, or all three.
    for compacted_groups in 0..=groups.len() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/search-whole-trace")
            .await
            .expect("db should open");
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);
        for (index, group) in groups.iter().enumerate() {
            db.put_spans(group).await.expect("group should write");
            if index < compacted_groups {
                compact(&compactor, &db).await;
            }
        }
        let segments = tracelake_compact::read_manifest(&store, BASE_PATH, TENANT, NAMESPACE)
            .await
            .expect("manifest should read")
            .map_or(0, |manifest| manifest.segments.len());
        assert_eq!(
            segments, compacted_groups,
            "one segment per compacted group"
        );
        let reader = TraceLakeReader::new(db, store, BASE_PATH);

        for query in &searches {
            let expected = expected_summaries(&all_spans, query);
            for read in [PackRead::Needed, PackRead::Everything] {
                let mut found: Vec<ExpectedSummary> = search(&reader, query, read)
                    .await
                    .into_iter()
                    .map(|summary| {
                        (
                            summary.trace_id,
                            summary.span_count,
                            summary.status,
                            summary.matched_spans,
                        )
                    })
                    .collect();
                found.sort_by(|a, b| a.0.cmp(&b.0));
                assert_eq!(
                    found, expected,
                    "{compacted_groups} segments, {read:?}, search {query:?}"
                );
            }
        }
    }
}

//! RAG pipeline: embed the question, search several indexes in parallel,
//! rerank, and generate the answer.

use super::{common_root_attributes, maybe_eval};
use crate::builder::{Aborted, Completion, LlmCall, TraceBuilder};
use crate::text::{sentences, vocabulary};
use serde_json::{Value, json};
use tracelake_core::SpanType;

const INDEXES: &[&str] = &[
    "handbook",
    "policies",
    "product-docs",
    "support-articles",
    "engineering-wiki",
];
const CORPORA: &[&str] = &["internal-docs", "customer-kb", "legal"];
const ANSWER_PROMPT: &str = "Answer the question using only the numbered sources. Cite them.";
const QUESTION_BYTES: usize = 120;
const INDEX_VERSION: (u64, u64) = (1, 9);
const TOP_K: (u64, u64) = (5, 20);
const KEEP: (u64, u64) = (3, 5);
const DOC_ID: (u64, u64) = (1, 5_000);
const HIT_SCORE: (u64, u64) = (40, 99);
const SEARCH_MS: (u64, u64) = (15, 220);
const SNIPPET_DIVISOR: usize = 8;
const CONTEXT_MULTIPLIER: usize = 2;

/// Builds one RAG-pipeline trace.
pub fn run(builder: &mut TraceBuilder<'_>) -> Result<(), Aborted> {
    let mut attributes = common_root_attributes(builder);
    attributes.insert("corpus".to_string(), json!(builder.rng.pick(CORPORA)));
    let version = builder.rng.range(INDEX_VERSION.0, INDEX_VERSION.1);
    attributes.insert("index_version".to_string(), json!(format!("v{version}")));
    let root = builder.open_root(SpanType::Chain, "rag-pipeline", attributes);
    let words = vocabulary(builder.shape());
    let question = sentences(&mut builder.rng, words, QUESTION_BYTES);
    let input = Some(json!({ "question": question }));
    builder.set_io(root, input.clone(), None);

    builder.embed(root, "embed-query", &question)?;
    let retrieve = builder.group(root, SpanType::Chain, "retrieve");
    let candidates = parallel_search(builder, retrieve)?;
    let keep = builder
        .rng
        .range(KEEP.0, KEEP.1)
        .min(candidates.len() as u64) as usize;
    let kept: Vec<&String> = candidates.iter().take(keep).collect();
    let rerank_input = json!({ "query": question, "candidates": candidates.len() });
    builder.rerank(retrieve, "rerank", rerank_input, json!({ "top_ids": kept }))?;
    builder.end_group(retrieve, root);

    let payload = builder.config().payload_bytes;
    let answer = LlmCall {
        name: "generate-answer",
        system: ANSWER_PROMPT,
        user: question,
        context_bytes: payload * CONTEXT_MULTIPLIER,
        completion: Completion::Text(payload),
    };
    let answer = builder.llm(root, answer)?;
    maybe_eval(
        builder,
        root,
        answer,
        "groundedness-eval",
        &["groundedness", "relevance"],
    );
    builder.set_io(
        root,
        input,
        Some(json!({ "answered": true, "sources": keep })),
    );
    Ok(())
}

/// Searches 1..=branching indexes at the same time; the clock moves to the slowest.
fn parallel_search(builder: &mut TraceBuilder<'_>, parent: usize) -> Result<Vec<String>, Aborted> {
    let fork = builder.now();
    let mut joined = fork;
    let mut candidates = Vec::new();
    builder.set_parallel(true);
    for shard in 0..builder.fanout() {
        builder.set_now(fork);
        candidates.extend(search(builder, parent, shard as usize)?);
        joined = joined.max(builder.now());
    }
    builder.set_parallel(false);
    builder.set_now(joined);
    Ok(candidates)
}

fn search(
    builder: &mut TraceBuilder<'_>,
    parent: usize,
    shard: usize,
) -> Result<Vec<String>, Aborted> {
    let index = INDEXES[shard % INDEXES.len()];
    let top_k = builder.rng.range(TOP_K.0, TOP_K.1);
    let snippet_bytes = builder.config().payload_bytes / SNIPPET_DIVISOR;
    let words = vocabulary(builder.shape());
    let mut ids = Vec::new();
    let mut hits: Vec<Value> = Vec::new();
    for _ in 0..top_k {
        let id = format!("{index}-doc-{}", builder.rng.range(DOC_ID.0, DOC_ID.1));
        let score = builder.rng.percent(HIT_SCORE.0, HIT_SCORE.1);
        let snippet = sentences(&mut builder.rng, words, snippet_bytes);
        hits.push(json!({ "id": id, "score": score, "snippet": snippet }));
        ids.push(id);
    }
    let input = json!({ "index": index, "top_k": top_k });
    builder.retrieve(
        parent,
        "vector-search",
        input,
        json!({ "hits": hits }),
        SEARCH_MS,
    )?;
    Ok(ids)
}

//! Synthetic trace data with production-shaped payloads. Shared by every
//! benchmark phase so ingest, fetch, and search measure the same corpus.

use chrono::{Duration, TimeZone, Utc};
use serde_json::json;
use tracelake_core::{EvalScore, Span, SpanStatus, SpanType, TokenUsage};

const MODELS: [&str; 4] = ["gpt-4o", "claude-sonnet", "gemini-pro", "llama-70b"];
const PROVIDERS: [&str; 4] = ["openai", "anthropic", "google", "fireworks"];
const ACTORS: [&str; 8] = [
    "customer",
    "traveler",
    "subscriber",
    "merchant",
    "patient",
    "student",
    "operator",
    "member",
];
const SUBJECTS: [&str; 8] = [
    "refund policy",
    "delayed luggage",
    "invoice dispute",
    "shipping address",
    "account access",
    "course enrollment",
    "service outage",
    "membership renewal",
];
const ACTIONS: [&str; 8] = [
    "requests evidence for",
    "asks how to resolve",
    "reviews the options for",
    "explains the next step for",
    "summarizes a conversation about",
    "checks eligibility for",
    "records the decision about",
    "compares the charges for",
];

/// One corpus configuration. Sizes are per trace. Each input and output field
/// separately contains roughly `payload_bytes`, so their combined size is about
/// `trace_count * spans_per_trace * payload_bytes * 2` before JSON overhead.
#[derive(Debug, Clone, Copy)]
pub struct CorpusConfig {
    /// Number of traces to generate.
    pub trace_count: usize,
    /// Number of spans in every trace.
    pub spans_per_trace: usize,
    /// Target bytes in each input and output payload field.
    pub payload_bytes: usize,
    /// Every Nth trace contains one error span.
    pub failed_every: usize,
}

impl Default for CorpusConfig {
    fn default() -> Self {
        Self {
            trace_count: 2_000,
            spans_per_trace: 10,
            payload_bytes: 2_048,
            failed_every: 9,
        }
    }
}

impl CorpusConfig {
    /// Total number of spans in the generated corpus.
    pub fn span_count(&self) -> usize {
        self.trace_count * self.spans_per_trace
    }
}

/// Generates traces grouped by trace identifier in deterministic order.
pub fn traces(config: CorpusConfig) -> Vec<Vec<Span>> {
    (0..config.trace_count)
        .map(|trace| trace_spans(config, trace))
        .collect()
}

/// Generates one trace with deterministic varied payloads and span metadata.
pub fn trace_spans(config: CorpusConfig, trace: usize) -> Vec<Span> {
    let base = Utc
        .with_ymd_and_hms(2026, 10, 1, 12, 0, 0)
        .single()
        .expect("base timestamp is valid");
    let trace_id = format!("trace-{trace:07}");
    let failed = trace.is_multiple_of(config.failed_every);
    let user_id = (trace * 13 + trace / 50) % 50;

    (0..config.spans_per_trace)
        .map(|index| {
            let start = base + Duration::milliseconds((trace * 10 + index) as i64);
            Span {
                tenant_id: "tenant-bench".to_string(),
                namespace: "default".to_string(),
                trace_id: trace_id.clone(),
                span_id: format!("span-{index:04}"),
                parent_span_id: (index > 0).then(|| "span-0000".to_string()),
                span_type: match index {
                    0 => SpanType::Agent,
                    index if index % 4 == 1 => SpanType::Llm,
                    index if index % 4 == 2 => SpanType::Tool,
                    index if index % 4 == 3 => SpanType::Retriever,
                    _ => SpanType::Chain,
                },
                name: format!("step-{index}"),
                start_time: start,
                end_time: Some(
                    start
                        + Duration::milliseconds(120_i64 + ((trace * 3 + index * 7) % 180) as i64),
                ),
                status: if failed && index == 1 {
                    SpanStatus::Error
                } else {
                    SpanStatus::Ok
                },
                attributes: json!({
                    "tenant": "bench",
                    "topic": "support",
                    "user_id": format!("user-{user_id}"),
                    "experiment": { "variant": trace % 4 },
                    "score": 0.5 + (trace % 10) as f64 / 20.0
                }),
                input: Some(json!({
                    "prompt": payload(payload_seed(trace, index, false), config.payload_bytes)
                })),
                output: Some(json!({
                    "text": payload(payload_seed(trace, index, true), config.payload_bytes)
                })),
                tokens: Some(TokenUsage {
                    prompt: 512,
                    completion: 128,
                    total: 640,
                }),
                cost_usd: Some(0.0025_f64 + ((trace + index) % 7) as f64 * 0.0001),
                model: Some(MODELS[(trace * 7 + index * 3) % MODELS.len()].to_string()),
                provider: Some(PROVIDERS[(trace + index) % PROVIDERS.len()].to_string()),
                error: (failed && index == 1).then(|| "tool timeout after 30s".to_string()),
                tags: vec!["bench".to_string(), "support".to_string()],
                scores: vec![EvalScore {
                    name: "quality".to_string(),
                    value: 0.85,
                }],
            }
        })
        .collect()
}

fn payload_seed(trace: usize, index: usize, output: bool) -> String {
    let offset = trace * 31 + index * 17 + usize::from(output) * 11;
    format!(
        "{} {} {}",
        ACTORS[offset % ACTORS.len()],
        ACTIONS[(offset + index) % ACTIONS.len()],
        SUBJECTS[(offset + trace) % SUBJECTS.len()]
    )
}

/// Repeats one trace/span-specific sentence to roughly `bytes`. Different spans
/// have different token mixtures while each individual field remains compressible.
fn payload(seed: String, bytes: usize) -> String {
    let mut text = String::with_capacity(bytes + seed.len());
    while text.len() < bytes {
        text.push_str(&seed);
        text.push_str(". ");
    }
    text.truncate(bytes);
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use std::collections::BTreeSet;

    #[test]
    fn payload_varies_by_trace_span_and_direction() {
        let config = CorpusConfig {
            trace_count: 3,
            spans_per_trace: 3,
            payload_bytes: 256,
            failed_every: 9,
        };
        let corpus = traces(config);
        let inputs: BTreeSet<_> = corpus
            .iter()
            .flatten()
            .filter_map(|span| span.input.as_ref())
            .map(Value::to_string)
            .collect();
        assert!(inputs.len() > 1);
        assert_ne!(corpus[0][0].input, corpus[0][0].output);
        assert!(corpus.iter().flatten().all(|span| {
            span.input
                .as_ref()
                .is_some_and(|value| value.to_string().len() >= 256)
                && span
                    .output
                    .as_ref()
                    .is_some_and(|value| value.to_string().len() >= 256)
        }));
    }
}

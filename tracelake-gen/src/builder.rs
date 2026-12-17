//! Builds one trace span by span on a simulated clock.
//!
//! Shape scripts call `step`, `llm`, `tool`, and friends; the builder
//! keeps parent links, depth, timing, and failure handling consistent.
//! Every step draws the same random numbers whatever its outcome, so two
//! twins stay identical until the step where one of them is made to fail.

use crate::config::{GenConfig, Shape};
use crate::pricing::{EMBEDDING_MODEL, RERANK_MODEL};
use crate::rng::Rng;
use crate::text::{sentences, vocabulary};
use chrono::{DateTime, Duration, Utc};
use serde::Serialize;
use serde_json::{Map, Value, json};
use tracelake_core::{EvalScore, Span, SpanStatus, SpanType, TokenUsage};

const CLOSE_OVERHEAD_MAX_MS: u64 = 5;
const RETRY_BACKOFF_MIN_MS: u64 = 200;
const RETRY_BACKOFF_MAX_MS: u64 = 2_000;
const TOOL_TIMEOUT_MS: i64 = 30_000;
const LLM_TIMEOUT_MS: i64 = 60_000;
/// A slow tool call takes this many times longer, at least.
pub const SLOW_FACTOR_MIN: u64 = 10;
/// A slow tool call takes this many times longer, at most.
pub const SLOW_FACTOR_MAX: u64 = 30;
const BYTES_PER_TOKEN: usize = 4;
const LLM_BASE_MS: i64 = 250;
const LLM_MS_PER_COMPLETION_TOKEN: i64 = 12;
const LLM_JITTER_MS: u64 = 400;
const EMBEDDING_MS: (u64, u64) = (20, 120);
const RERANK_MS: (u64, u64) = (60, 300);
const EVAL_MS: (u64, u64) = (150, 900);
const EMBEDDING_DIMENSIONS: u32 = 1_536;
const FEEDBACK_RATE: f64 = 0.3;
const POSITIVE_FEEDBACK_RATE: f64 = 0.85;
const CLEAN_SCORE_FLOOR: u64 = 70;
const ROUGH_SCORE_FLOOR: u64 = 35;
const MAX_SCORE_PERCENT: u64 = 100;
const PASSING_SCORE: f64 = 0.6;
/// A failing call gives up after a third of its normal duration.
const ERROR_DURATION_DIVISOR: i64 = 3;
/// Pause between the retry twin's failed extra call and the real one.
const RETRY_TWIN_BACKOFF_MS: i64 = 500;
/// Suffix of the retry twin's extra span id.
pub const RETRY_SPAN_SUFFIX: &str = "-retry";
/// A nested span needs room for itself and for its children.
const NESTED_LEVELS: u32 = 2;

const LLM_ERRORS: &[&str] = &[
    "rate_limit_exceeded: 429 Too Many Requests",
    "context_length_exceeded: prompt is too long for the model",
    "invalid_response: model returned malformed JSON",
];
const TOOL_ERRORS: &[&str] = &[
    "HTTP 500 Internal Server Error",
    "permission denied for this account",
    "invalid arguments: missing required field",
];
const RETRIEVER_ERRORS: &[&str] = &["index unavailable", "HTTP 502 Bad Gateway"];

/// Returned when a step fails for good; the trace stops there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Aborted;

/// The step at which a trace failed for good.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FailureInfo {
    /// Position among the trace's steps, counting from 0.
    pub step: u32,
    pub span_id: String,
    pub span_name: String,
    pub error: String,
}

/// One step (an LLM, tool, or retriever span) in creation order.
#[derive(Debug, Clone, PartialEq)]
pub struct StepInfo {
    pub span_id: String,
    pub name: String,
    pub kind: SpanType,
    /// Whether the step ran as one branch of a parallel fan-out.
    pub parallel: bool,
}

/// Probabilities applied to each step.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rates {
    pub error: f64,
    pub timeout: f64,
    pub slow_tool: f64,
}

/// Everything that identifies one trace before it is built.
#[derive(Debug, Clone)]
pub struct TraceSpec {
    pub trace_id: String,
    pub shape: Shape,
    pub start: DateTime<Utc>,
    pub rng: Rng,
    pub rates: Rates,
    /// Step that is forced to fail, for the failing twin.
    pub fail_at: Option<u32>,
    /// Step that gets an extra failed call just before it, for the retry twin.
    pub retry_at: Option<u32>,
    /// Attributes added to the root span only.
    pub root_attributes: Map<String, Value>,
    /// Twin traces: the shape must be able to finish without failing.
    pub must_finish: bool,
}

/// The extra call a retry twin makes before one of its steps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RetryInfo {
    /// Position of the retried step among the trace's steps, from 0.
    pub step: u32,
    /// Id of the extra span: the retried step's id plus `-retry`.
    pub extra_span_id: String,
    pub retried_span_id: String,
    pub retried_span_name: String,
    /// How much later everything after the extra call happens, in ms.
    pub shift_ms: i64,
}

/// The finished spans and what happened while building them.
#[derive(Debug, Clone)]
pub struct Built {
    pub spans: Vec<Span>,
    pub failure: Option<FailureInfo>,
    pub steps: Vec<StepInfo>,
    pub slow_tool_spans: usize,
    pub retries: usize,
    pub retry: Option<RetryInfo>,
}

/// Model usage of one call.
#[derive(Debug, Clone)]
pub struct Usage {
    pub model: String,
    pub provider: String,
    pub tokens: TokenUsage,
    pub cost_usd: f64,
}

/// What a step produces when it succeeds.
#[derive(Debug, Clone)]
pub struct StepContent {
    pub input: Value,
    pub output: Value,
    pub duration_ms: i64,
    pub usage: Option<Usage>,
    pub attributes: Map<String, Value>,
}

/// One LLM call: a system prompt, a user message padded with context, and a completion.
#[derive(Debug, Clone)]
pub struct LlmCall<'s> {
    pub name: &'s str,
    pub system: &'s str,
    pub user: String,
    pub context_bytes: usize,
    pub completion: Completion,
}

impl<'s> LlmCall<'s> {
    /// Describes one LLM call.
    pub fn new(
        name: &'s str,
        system: &'s str,
        user: String,
        context_bytes: usize,
        completion: Completion,
    ) -> Self {
        Self {
            name,
            system,
            user,
            context_bytes,
            completion,
        }
    }
}

/// The completion of an LLM call.
#[derive(Debug, Clone)]
pub enum Completion {
    /// Free text of about this many bytes.
    Text(usize),
    /// A structured answer.
    Json(Value),
}

enum Outcome {
    Ok,
    Slow(u64),
    Error(String),
    Timeout,
}

/// Builds one trace on a simulated millisecond clock.
pub struct TraceBuilder<'a> {
    config: &'a GenConfig,
    /// The trace's random stream; shape scripts draw from it directly.
    pub rng: Rng,
    shape: Shape,
    trace_id: String,
    start: DateTime<Utc>,
    now_ms: i64,
    /// Latest end time so far; parallel branches move the clock back.
    latest_end_ms: i64,
    spans: Vec<Span>,
    depths: Vec<u32>,
    open: Vec<usize>,
    rates: Rates,
    fail_at: Option<u32>,
    retry_at: Option<u32>,
    root_attributes: Map<String, Value>,
    must_finish: bool,
    /// Number of the next regular span id; extra retry spans do not use one.
    next_id: usize,
    in_parallel: bool,
    steps: Vec<StepInfo>,
    failure: Option<FailureInfo>,
    retry: Option<RetryInfo>,
    tags: Vec<String>,
    slow_tool_spans: usize,
    retries: usize,
}

impl<'a> TraceBuilder<'a> {
    /// Starts an empty trace.
    pub fn new(config: &'a GenConfig, spec: TraceSpec) -> Self {
        let mut tags = vec!["synthetic".to_string(), spec.shape.name().to_string()];
        for tag in &config.tags {
            if !tags.contains(tag) {
                tags.push(tag.clone());
            }
        }
        Self {
            config,
            rng: spec.rng,
            shape: spec.shape,
            trace_id: spec.trace_id,
            start: spec.start,
            now_ms: 0,
            latest_end_ms: 0,
            spans: Vec::new(),
            depths: Vec::new(),
            open: Vec::new(),
            rates: spec.rates,
            fail_at: spec.fail_at,
            retry_at: spec.retry_at,
            root_attributes: spec.root_attributes,
            must_finish: spec.must_finish,
            next_id: 1,
            in_parallel: false,
            steps: Vec::new(),
            failure: None,
            retry: None,
            tags,
            slow_tool_spans: 0,
            retries: 0,
        }
    }

    /// The generator settings.
    pub fn config(&self) -> &GenConfig {
        self.config
    }

    /// The shape being built.
    pub fn shape(&self) -> Shape {
        self.shape
    }

    /// Current simulated time, in ms since the trace started.
    pub fn now(&self) -> i64 {
        self.now_ms
    }

    /// Moves the clock, for parallel branches that restart at a fork.
    pub fn set_now(&mut self, now_ms: i64) {
        self.now_ms = now_ms;
    }

    /// Marks the steps that follow as branches of a parallel fan-out (or not).
    pub fn set_parallel(&mut self, parallel: bool) {
        self.in_parallel = parallel;
    }

    /// Whether the trace must be able to finish (twins): no open-ended failures.
    pub fn must_finish(&self) -> bool {
        self.must_finish
    }

    /// Number of regular spans so far; the retry twin's extra span does not
    /// count, so the retry twin makes the same choices as its baseline.
    pub fn span_count(&self) -> usize {
        self.next_id - 1
    }

    /// Whether steps have retried or run slow so far.
    pub fn had_trouble(&self) -> bool {
        self.retries > 0 || self.slow_tool_spans > 0
    }

    /// Opens the root span with the per-trace attributes.
    pub fn open_root(
        &mut self,
        kind: SpanType,
        name: &str,
        mut attributes: Map<String, Value>,
    ) -> usize {
        attributes.extend(self.root_attributes.clone());
        self.open(None, kind, name, attributes)
    }

    /// Opens an agent or chain span at the current time.
    pub fn open(
        &mut self,
        parent: Option<usize>,
        kind: SpanType,
        name: &str,
        attributes: Map<String, Value>,
    ) -> usize {
        let span_id = self.peek_id();
        self.next_id += 1;
        self.push_span(parent, kind, name, attributes, span_id)
    }

    fn peek_id(&self) -> String {
        format!("span-{:04}", self.next_id)
    }

    fn push_span(
        &mut self,
        parent: Option<usize>,
        kind: SpanType,
        name: &str,
        attributes: Map<String, Value>,
        span_id: String,
    ) -> usize {
        let index = self.spans.len();
        let depth = parent.map_or(1, |parent| self.depths[parent] + 1);
        let span = Span {
            tenant_id: self.config.tenant_id.clone(),
            namespace: self.config.namespace.clone(),
            trace_id: self.trace_id.clone(),
            span_id,
            parent_span_id: parent.map(|parent| self.spans[parent].span_id.clone()),
            span_type: kind,
            name: name.to_string(),
            start_time: self.at(self.now_ms),
            end_time: None,
            status: SpanStatus::Ok,
            attributes: self.with_user_attributes(attributes),
            input: None,
            output: None,
            tokens: None,
            cost_usd: None,
            model: None,
            provider: None,
            error: None,
            tags: self.tags.clone(),
            scores: Vec::new(),
        };
        self.spans.push(span);
        self.depths.push(depth);
        self.open.push(index);
        index
    }

    /// Closes the innermost open span a few ms after its last child.
    pub fn close(&mut self, index: usize) {
        debug_assert_eq!(
            self.open.last(),
            Some(&index),
            "spans close innermost first"
        );
        // A branch of a parallel fan-out can fail before a sibling ends.
        self.now_ms = self.now_ms.max(self.latest_end_ms);
        self.now_ms += self.rng.range(1, CLOSE_OVERHEAD_MAX_MS) as i64;
        self.latest_end_ms = self.now_ms;
        let end = self.at(self.now_ms);
        let failed_child = self.failure.as_ref().map(|failure| failure.span_id.clone());
        let span = &mut self.spans[index];
        span.end_time = Some(end);
        if let Some(child) = failed_child {
            span.status = SpanStatus::Error;
            span.error = Some(format!("child span {child} failed"));
        }
        self.open.pop();
    }

    /// Sets the input and output of an agent or chain span.
    pub fn set_io(&mut self, index: usize, input: Option<Value>, output: Option<Value>) {
        self.spans[index].input = input;
        self.spans[index].output = output;
    }

    /// Whether a child of `parent` may itself have children within the depth limit.
    pub fn can_nest(&self, parent: usize) -> bool {
        self.depths[parent] + NESTED_LEVELS <= self.config.max_depth
    }

    /// Opens a wrapper span when depth allows, otherwise returns `parent`.
    pub fn group(&mut self, parent: usize, kind: SpanType, name: &str) -> usize {
        if self.can_nest(parent) {
            self.open(Some(parent), kind, name, Map::new())
        } else {
            parent
        }
    }

    /// Closes a span opened by `group`.
    pub fn end_group(&mut self, group: usize, parent: usize) {
        if group != parent {
            self.close(group);
        }
    }

    /// A fan-out count in `1..=branching`.
    pub fn fanout(&mut self) -> u32 {
        self.rng.range(1, u64::from(self.config.branching)) as u32
    }

    /// A skewed duration in `low..=high` ms; most values sit near `low`.
    pub fn duration(&mut self, (low, high): (u64, u64)) -> i64 {
        let unit = self.rng.unit();
        let spread = (high.saturating_sub(low)) as f64 * unit * unit;
        (low as f64 + spread) as i64
    }

    /// Runs one step, retrying timeouts up to `max_retries` times.
    pub fn step(
        &mut self,
        parent: usize,
        kind: SpanType,
        name: &str,
        content: StepContent,
    ) -> Result<usize, Aborted> {
        let mut attempt = 1;
        loop {
            let index = self.attempt(parent, kind.clone(), name, &content, attempt);
            match self.spans[index].status {
                SpanStatus::Ok => return Ok(index),
                SpanStatus::Timeout if attempt <= self.config.max_retries => {
                    self.retries += 1;
                    attempt += 1;
                    self.now_ms +=
                        self.rng.range(RETRY_BACKOFF_MIN_MS, RETRY_BACKOFF_MAX_MS) as i64;
                }
                SpanStatus::Timeout | SpanStatus::Error => {
                    let error = self.spans[index].error.clone().unwrap_or_default();
                    return Err(self.fail_trace(index, error));
                }
            }
        }
    }

    /// Runs one tool step.
    pub fn tool(
        &mut self,
        parent: usize,
        name: &str,
        input: Value,
        output: Value,
        range_ms: (u64, u64),
    ) -> Result<usize, Aborted> {
        self.timed_step(parent, SpanType::Tool, name, (input, output), range_ms)
    }

    /// Runs one retriever step.
    pub fn retrieve(
        &mut self,
        parent: usize,
        name: &str,
        input: Value,
        output: Value,
        range_ms: (u64, u64),
    ) -> Result<usize, Aborted> {
        self.timed_step(parent, SpanType::Retriever, name, (input, output), range_ms)
    }

    fn timed_step(
        &mut self,
        parent: usize,
        kind: SpanType,
        name: &str,
        (input, output): (Value, Value),
        range_ms: (u64, u64),
    ) -> Result<usize, Aborted> {
        let duration_ms = self.duration(range_ms);
        let content = StepContent {
            input,
            output,
            duration_ms,
            usage: None,
            attributes: Map::new(),
        };
        self.step(parent, kind, name, content)
    }

    /// Runs one LLM call with a model drawn from the mix.
    pub fn llm(&mut self, parent: usize, call: LlmCall<'_>) -> Result<usize, Aborted> {
        let model = self.config.models.pick(&mut self.rng).to_string();
        let words = vocabulary(self.shape);
        let context = sentences(&mut self.rng, words, call.context_bytes);
        let prompt = if context.is_empty() {
            call.user
        } else {
            format!("{}\n\n{context}", call.user)
        };
        let (content, completion_bytes) = match call.completion {
            Completion::Text(bytes) => {
                let text = sentences(&mut self.rng, words, bytes);
                let length = text.len();
                (Value::String(text), length)
            }
            Completion::Json(value) => {
                let length = value.to_string().len();
                (value, length)
            }
        };
        let prompt_tokens = approx_tokens(call.system.len() + prompt.len());
        let completion_tokens = approx_tokens(completion_bytes);
        let usage = self.usage(&model, prompt_tokens, completion_tokens);
        let jitter = self.rng.below(LLM_JITTER_MS) as i64;
        let content = StepContent {
            input: json!({ "messages": [
                { "role": "system", "content": call.system },
                { "role": "user", "content": prompt },
            ] }),
            output: json!({ "role": "assistant", "content": content, "finish_reason": "stop" }),
            duration_ms: LLM_BASE_MS
                + i64::from(completion_tokens) * LLM_MS_PER_COMPLETION_TOKEN
                + jitter,
            usage: Some(usage),
            attributes: Map::new(),
        };
        self.step(parent, SpanType::Llm, call.name, content)
    }

    /// Embeds a query with the fixed embedding model.
    pub fn embed(&mut self, parent: usize, name: &str, text: &str) -> Result<usize, Aborted> {
        let usage = self.usage(EMBEDDING_MODEL, approx_tokens(text.len()), 0);
        let duration_ms = self.duration(EMBEDDING_MS);
        let mut attributes = Map::new();
        attributes.insert("operation".to_string(), json!("embedding"));
        let content = StepContent {
            input: json!({ "input": text }),
            output: json!({ "dimensions": EMBEDDING_DIMENSIONS }),
            duration_ms,
            usage: Some(usage),
            attributes,
        };
        self.step(parent, SpanType::Llm, name, content)
    }

    /// Reranks candidate documents with the fixed rerank model.
    pub fn rerank(
        &mut self,
        parent: usize,
        name: &str,
        input: Value,
        output: Value,
    ) -> Result<usize, Aborted> {
        let usage = self.usage(RERANK_MODEL, approx_tokens(input.to_string().len()), 0);
        let duration_ms = self.duration(RERANK_MS);
        let content = StepContent {
            input,
            output,
            duration_ms,
            usage: Some(usage),
            attributes: Map::new(),
        };
        self.step(parent, SpanType::Retriever, name, content)
    }

    /// Adds an eval span with one score per name. Evals never fail and are not steps.
    pub fn eval(&mut self, parent: usize, name: &str, target: usize, score_names: &[&str]) {
        let floor = if self.had_trouble() {
            ROUGH_SCORE_FLOOR
        } else {
            CLEAN_SCORE_FLOOR
        };
        let scores: Vec<EvalScore> = score_names
            .iter()
            .map(|score| EvalScore {
                name: (*score).to_string(),
                value: self.rng.percent(floor, MAX_SCORE_PERCENT),
            })
            .collect();
        let mean = scores.iter().map(|score| score.value).sum::<f64>() / scores.len().max(1) as f64;
        let verdict = if mean >= PASSING_SCORE {
            "pass"
        } else {
            "fail"
        };
        let target_id = self.spans[target].span_id.clone();
        let duration = self.duration(EVAL_MS);
        let index = self.open(Some(parent), SpanType::Eval, name, Map::new());
        let span = &mut self.spans[index];
        span.input = Some(json!({ "target_span_id": target_id }));
        span.output = Some(json!({ "verdict": verdict }));
        span.scores = scores;
        self.now_ms += duration;
        self.end_leaf(index);
    }

    /// Marks a finished step as failed without stopping the trace (a failing test run).
    pub fn mark_failed(&mut self, index: usize, error: String, output: Value) {
        let span = &mut self.spans[index];
        span.status = SpanStatus::Error;
        span.error = Some(error);
        span.output = Some(output);
    }

    /// Stops the trace because of the finished step at `index`.
    pub fn fail_trace(&mut self, index: usize, error: String) -> Aborted {
        let span_id = self.spans[index].span_id.clone();
        let step = self
            .steps
            .iter()
            .rposition(|step| step.span_id == span_id)
            .unwrap_or(0) as u32;
        self.failure = Some(FailureInfo {
            step,
            span_id,
            span_name: self.spans[index].name.clone(),
            error,
        });
        Aborted
    }

    /// Closes every open span and returns the trace.
    pub fn finish(mut self) -> Built {
        while let Some(&index) = self.open.last() {
            self.close(index);
        }
        if let (Some(failure), Some(root)) = (&self.failure, self.spans.first_mut()) {
            root.error = Some(failure.error.clone());
        }
        self.add_feedback();
        let spans = self.spans.into_iter().map(canonical_span).collect();
        Built {
            spans,
            failure: self.failure,
            steps: self.steps,
            slow_tool_spans: self.slow_tool_spans,
            retries: self.retries,
            retry: self.retry,
        }
    }

    fn attempt(
        &mut self,
        parent: usize,
        kind: SpanType,
        name: &str,
        content: &StepContent,
        attempt: u32,
    ) -> usize {
        let step = self.steps.len() as u32;
        if attempt == 1 && self.retry_at == Some(step) {
            self.insert_retry(parent, &kind, name, content, step);
        }
        let forced = self.fail_at == Some(step);
        let outcome = self.roll(&kind, name, forced);
        let mut attributes = content.attributes.clone();
        if attempt > 1 {
            attributes.insert("attempt".to_string(), json!(attempt));
        }
        let index = self.open(Some(parent), kind, name, attributes);
        let span_id = self.spans[index].span_id.clone();
        let parallel = self.in_parallel;
        self.steps.push(StepInfo {
            span_id,
            name: name.to_string(),
            kind: self.spans[index].span_type.clone(),
            parallel,
        });
        let duration = self.apply_outcome(index, content, outcome);
        self.now_ms += duration;
        self.end_leaf(index);
        index
    }

    /// Adds a failed call of the same step, then waits a fixed backoff. It draws
    /// no random numbers, so everything after it is the baseline shifted in time.
    fn insert_retry(
        &mut self,
        parent: usize,
        kind: &SpanType,
        name: &str,
        content: &StepContent,
        step: u32,
    ) {
        let retried_span_id = self.peek_id();
        let extra_span_id = format!("{retried_span_id}{RETRY_SPAN_SUFFIX}");
        let attributes = content.attributes.clone();
        let index = self.push_span(
            Some(parent),
            kind.clone(),
            name,
            attributes,
            extra_span_id.clone(),
        );
        let duration = (content.duration_ms / ERROR_DURATION_DIVISOR).max(1);
        let span = &mut self.spans[index];
        span.input = Some(content.input.clone());
        if let Some(usage) = &content.usage {
            span.model = Some(usage.model.clone());
            span.provider = Some(usage.provider.clone());
        }
        span.status = SpanStatus::Error;
        span.error = Some(format!("{name}: upstream returned HTTP 503, retrying"));
        self.now_ms += duration;
        self.end_leaf(index);
        // Not counted in `retries`: that would lower the eval scores, and the
        // retry twin must match the baseline everywhere but the extra call.
        self.now_ms += RETRY_TWIN_BACKOFF_MS;
        self.retry = Some(RetryInfo {
            step,
            extra_span_id,
            retried_span_id,
            retried_span_name: name.to_string(),
            shift_ms: duration + RETRY_TWIN_BACKOFF_MS,
        });
    }

    fn roll(&mut self, kind: &SpanType, name: &str, forced: bool) -> Outcome {
        let roll = self.rng.unit();
        let slow_roll = self.rng.unit();
        if forced {
            return Outcome::Error(format!(
                "{name}: upstream returned HTTP 503 (injected twin failure)"
            ));
        }
        if roll < self.rates.error {
            let message = self.rng.pick(error_messages(kind));
            return Outcome::Error(format!("{name}: {message}"));
        }
        if roll < self.rates.error + self.rates.timeout {
            return Outcome::Timeout;
        }
        if *kind == SpanType::Tool && slow_roll < self.rates.slow_tool {
            return Outcome::Slow(self.rng.range(SLOW_FACTOR_MIN, SLOW_FACTOR_MAX));
        }
        Outcome::Ok
    }

    fn apply_outcome(&mut self, index: usize, content: &StepContent, outcome: Outcome) -> i64 {
        let timeout_ms = if self.spans[index].span_type == SpanType::Llm {
            LLM_TIMEOUT_MS
        } else {
            TOOL_TIMEOUT_MS
        };
        let span = &mut self.spans[index];
        span.input = Some(content.input.clone());
        if let Some(usage) = &content.usage {
            span.model = Some(usage.model.clone());
            span.provider = Some(usage.provider.clone());
        }
        match outcome {
            Outcome::Ok | Outcome::Slow(_) => {
                span.output = Some(content.output.clone());
                if let Some(usage) = &content.usage {
                    span.tokens = Some(usage.tokens.clone());
                    span.cost_usd = Some(usage.cost_usd);
                }
                if let Outcome::Slow(factor) = outcome {
                    self.slow_tool_spans += 1;
                    return content.duration_ms * factor as i64;
                }
                content.duration_ms
            }
            Outcome::Timeout => {
                span.status = SpanStatus::Timeout;
                span.error = Some(format!("{}: timed out after {timeout_ms} ms", span.name));
                timeout_ms
            }
            Outcome::Error(message) => {
                span.status = SpanStatus::Error;
                span.error = Some(message);
                (content.duration_ms / ERROR_DURATION_DIVISOR).max(1)
            }
        }
    }

    fn end_leaf(&mut self, index: usize) {
        self.latest_end_ms = self.latest_end_ms.max(self.now_ms);
        self.spans[index].end_time = Some(self.at(self.now_ms));
        debug_assert_eq!(
            self.open.last(),
            Some(&index),
            "leaves close before anything else"
        );
        self.open.pop();
    }

    fn usage(&self, model: &str, prompt: u32, completion: u32) -> Usage {
        let price = self.config.pricing.get(model);
        Usage {
            model: model.to_string(),
            provider: price.map_or_else(|| "unknown".to_string(), |price| price.provider.clone()),
            tokens: TokenUsage {
                prompt,
                completion,
                total: prompt.saturating_add(completion),
            },
            cost_usd: price.map_or(0.0, |price| price.cost_usd(prompt, completion)),
        }
    }

    fn add_feedback(&mut self) {
        if !self.rng.chance(FEEDBACK_RATE) {
            return;
        }
        let positive = self.failure.is_none() && self.rng.chance(POSITIVE_FEEDBACK_RATE);
        if let Some(root) = self.spans.first_mut() {
            let value = if positive { 1.0 } else { 0.0 };
            root.scores.push(EvalScore {
                name: "user_feedback".to_string(),
                value,
            });
        }
    }

    fn with_user_attributes(&self, mut attributes: Map<String, Value>) -> Value {
        for (key, value) in &self.config.attributes {
            attributes.insert(key.clone(), value.clone());
        }
        if attributes.is_empty() {
            Value::Null
        } else {
            Value::Object(attributes)
        }
    }

    fn at(&self, offset_ms: i64) -> DateTime<Utc> {
        self.start + Duration::milliseconds(offset_ms)
    }
}

/// Rough token count: four bytes per token, at least one.
pub fn approx_tokens(bytes: usize) -> u32 {
    u32::try_from((bytes / BYTES_PER_TOKEN).max(1)).unwrap_or(u32::MAX)
}

fn error_messages(kind: &SpanType) -> &'static [&'static str] {
    match kind {
        SpanType::Llm => LLM_ERRORS,
        SpanType::Retriever => RETRIEVER_ERRORS,
        _ => TOOL_ERRORS,
    }
}

fn canonical_span(mut span: Span) -> Span {
    span.attributes = canonical(span.attributes);
    span.input = span.input.map(canonical);
    span.output = span.output.map(canonical);
    span
}

/// Rebuilds objects with keys in sorted order, so the bytes do not depend on
/// whether serde_json keeps insertion order in this build.
pub fn canonical(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(String, Value)> = map.into_iter().collect();
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            Value::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| (key, canonical(value)))
                    .collect(),
            )
        }
        Value::Array(items) => Value::Array(items.into_iter().map(canonical).collect()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn spec(fail_at: Option<u32>) -> TraceSpec {
        TraceSpec {
            trace_id: "trace-1".to_string(),
            shape: Shape::Support,
            start: Utc
                .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
                .single()
                .expect("valid time"),
            rng: Rng::new(1),
            rates: Rates {
                error: 0.0,
                timeout: 0.0,
                slow_tool: 0.0,
            },
            fail_at,
            retry_at: None,
            root_attributes: Map::new(),
            must_finish: false,
        }
    }

    fn tool_content() -> StepContent {
        StepContent {
            input: json!({ "b": 1, "a": { "d": 2, "c": 3 } }),
            output: json!({ "ok": true }),
            duration_ms: 100,
            usage: None,
            attributes: Map::new(),
        }
    }

    #[test]
    fn canonical_sorts_nested_keys() {
        let value = canonical(json!({ "b": [{ "z": 1, "y": 2 }], "a": 0 }));
        assert_eq!(value.to_string(), r#"{"a":0,"b":[{"y":2,"z":1}]}"#);
    }

    #[test]
    fn approx_tokens_is_at_least_one() {
        assert_eq!(approx_tokens(0), 1);
        assert_eq!(approx_tokens(400), 100);
    }

    #[test]
    fn group_flattens_at_the_depth_limit() {
        let config = GenConfig {
            max_depth: 2,
            ..GenConfig::default()
        };
        let mut builder = TraceBuilder::new(&config, spec(None));
        let root = builder.open_root(SpanType::Agent, "root", Map::new());
        assert!(!builder.can_nest(root));
        assert_eq!(builder.group(root, SpanType::Chain, "group"), root);
    }

    #[test]
    fn steps_advance_the_clock_and_nest_inside_the_parent() {
        let config = GenConfig::default();
        let mut builder = TraceBuilder::new(&config, spec(None));
        let root = builder.open_root(SpanType::Agent, "root", Map::new());
        let step = builder
            .step(root, SpanType::Tool, "lookup", tool_content())
            .expect("step succeeds");
        let built = builder.finish();
        let (root, step) = (&built.spans[root], &built.spans[step]);
        assert_eq!(step.parent_span_id.as_deref(), Some(root.span_id.as_str()));
        assert_eq!(
            step.end_time,
            Some(step.start_time + Duration::milliseconds(100))
        );
        assert!(root.end_time > step.end_time);
        assert_eq!(built.steps.len(), 1);
        assert!(built.failure.is_none());
    }

    #[test]
    fn a_forced_failure_stops_the_trace_and_marks_ancestors() {
        let config = GenConfig::default();
        let mut builder = TraceBuilder::new(&config, spec(Some(1)));
        let root = builder.open_root(SpanType::Agent, "root", Map::new());
        builder
            .step(root, SpanType::Tool, "first", tool_content())
            .expect("first step succeeds");
        let result = builder.step(root, SpanType::Tool, "second", tool_content());
        assert_eq!(result, Err(Aborted));
        let built = builder.finish();
        let failure = built.failure.expect("failure is recorded");
        assert_eq!((failure.step, failure.span_name.as_str()), (1, "second"));
        assert_eq!(built.spans[0].status, SpanStatus::Error);
        assert_eq!(
            built.spans[0].error.as_deref(),
            Some(failure.error.as_str())
        );
        assert_eq!(built.spans[2].status, SpanStatus::Error);
    }

    #[test]
    fn timeouts_are_retried_then_fail_the_trace() {
        let config = GenConfig {
            max_retries: 2,
            ..GenConfig::default()
        };
        let mut spec = spec(None);
        spec.rates.timeout = 1.0;
        let mut builder = TraceBuilder::new(&config, spec);
        let root = builder.open_root(SpanType::Agent, "root", Map::new());
        assert!(
            builder
                .step(root, SpanType::Tool, "flaky", tool_content())
                .is_err()
        );
        let built = builder.finish();
        let attempts: Vec<_> = built
            .spans
            .iter()
            .filter(|span| span.name == "flaky")
            .collect();
        assert_eq!(attempts.len(), 3);
        assert!(
            attempts
                .iter()
                .all(|span| span.status == SpanStatus::Timeout)
        );
        assert_eq!(attempts[2].attributes["attempt"], json!(3));
        assert_eq!(built.retries, 2);
    }

    #[test]
    fn a_retry_adds_one_failed_call_and_shifts_what_follows() {
        let config = GenConfig::default();
        let build = |retry_at: Option<u32>| {
            let mut spec = spec(None);
            spec.retry_at = retry_at;
            let mut builder = TraceBuilder::new(&config, spec);
            let root = builder.open_root(SpanType::Agent, "root", Map::new());
            for name in ["first", "second", "third"] {
                builder
                    .step(root, SpanType::Tool, name, tool_content())
                    .expect("step succeeds");
            }
            builder.finish()
        };
        let baseline = build(None);
        let retried = build(Some(1));
        let retry = retried.retry.clone().expect("retry recorded");
        assert_eq!(
            (retry.step, retry.retried_span_id.as_str()),
            (1, "span-0003")
        );
        assert_eq!(retry.extra_span_id, "span-0003-retry");
        assert_eq!(retried.spans.len(), baseline.spans.len() + 1);
        let extra = retried
            .spans
            .iter()
            .find(|span| span.span_id == retry.extra_span_id)
            .expect("extra span");
        assert_eq!(
            (extra.name.as_str(), &extra.status),
            ("second", &SpanStatus::Error)
        );
        let shift = Duration::milliseconds(retry.shift_ms);
        let by_id = |spans: &[Span], id: &str| {
            spans
                .iter()
                .find(|span| span.span_id == id)
                .cloned()
                .expect("span")
        };
        assert_eq!(
            by_id(&retried.spans, "span-0002"),
            by_id(&baseline.spans, "span-0002")
        );
        for id in ["span-0003", "span-0004"] {
            let (late, early) = (by_id(&retried.spans, id), by_id(&baseline.spans, id));
            assert_eq!(late.start_time, early.start_time + shift);
            assert_eq!(
                Span {
                    start_time: early.start_time,
                    end_time: early.end_time,
                    ..late
                },
                early
            );
        }
        assert_eq!(
            retried.spans[0].end_time,
            baseline.spans[0].end_time.map(|end| end + shift)
        );
        assert_eq!(retried.steps, baseline.steps);
    }
}

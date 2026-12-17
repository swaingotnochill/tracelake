//! Turns settings into traces: regular traces first, then twin groups.

use crate::builder::{Built, FailureInfo, Rates, RetryInfo, StepInfo, TraceBuilder, TraceSpec};
use crate::config::{GenConfig, Shape};
use crate::rng::Rng;
use crate::shapes;
use chrono::{DateTime, Duration, Utc};
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::collections::VecDeque;
use tracelake_core::{SpanType, Trace};

const STREAM_TRACE: u64 = 1;
const STREAM_TWIN: u64 = 2;
const STREAM_TWIN_STEP: u64 = 3;
const STREAM_TWIN_RETRY: u64 = 5;
const MS_PER_MINUTE: u64 = 60_000;
const NO_FAILURES: f64 = 0.0;

/// Which member of a twin group a trace is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TwinRole {
    /// Runs to the end without failures.
    Baseline,
    /// Identical to the baseline until the step it fails at.
    Failing,
    /// The baseline with one extra, failed tool call before one of its steps.
    Retry,
}

/// A twin group: the baseline, the failing twin and where it fails, and the
/// retry twin and where its extra call is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TwinInfo {
    pub group: String,
    pub baseline_trace_id: String,
    pub failing_trace_id: String,
    /// Position of the failing step among the trace's steps, from 0.
    pub failing_step: u32,
    pub failing_span_id: String,
    pub failing_span_name: String,
    pub error: String,
    /// Whether the trace had a step named by `--twin-fail-step`; `None` when no name was given.
    pub requested_step_found: Option<bool>,
    pub retry_trace_id: String,
    /// Position among the steps of the step that gets the extra call, from 0.
    pub retried_step: u32,
    pub retried_span_id: String,
    pub retried_span_name: String,
    /// Id of the extra, failed call: the retried span's id plus `-retry`.
    pub retry_span_id: String,
    /// How much later everything after the extra call happens, in ms.
    pub retry_shift_ms: i64,
    /// Whether the trace had a step named by `--twin-retry-step`; `None` when no name was given.
    pub requested_retry_step_found: Option<bool>,
}

/// One generated trace and what the generator knows about it.
#[derive(Debug, Clone)]
pub struct GeneratedTrace {
    pub trace: Trace,
    pub shape: Shape,
    /// The step that failed for good, if the trace failed.
    pub failure: Option<FailureInfo>,
    pub slow_tool_spans: usize,
    pub retries: usize,
    /// Twin role and group details, for twin traces.
    pub twin: Option<(TwinRole, TwinInfo)>,
}

/// Yields every trace of a run in output order.
#[derive(Debug)]
pub struct Generator<'a> {
    config: &'a GenConfig,
    next_trace: usize,
    next_twin: usize,
    pending: VecDeque<GeneratedTrace>,
}

impl<'a> Generator<'a> {
    /// Starts generating. The settings should be validated first.
    pub fn new(config: &'a GenConfig) -> Self {
        Self {
            config,
            next_trace: 0,
            next_twin: 0,
            pending: VecDeque::new(),
        }
    }
}

impl Iterator for Generator<'_> {
    type Item = GeneratedTrace;

    fn next(&mut self) -> Option<GeneratedTrace> {
        if let Some(trace) = self.pending.pop_front() {
            return Some(trace);
        }
        if self.next_trace < self.config.traces {
            self.next_trace += 1;
            return Some(regular_trace(self.config, self.next_trace - 1));
        }
        if self.next_twin < self.config.twins {
            self.next_twin += 1;
            self.pending
                .extend(twin_group(self.config, self.next_twin - 1));
            return self.pending.pop_front();
        }
        None
    }
}

/// Generates all traces in memory, for tests and small corpora.
pub fn generate_all(config: &GenConfig) -> Vec<GeneratedTrace> {
    Generator::new(config).collect()
}

/// Generates regular trace number `index`; independent of how many traces the run has.
pub fn regular_trace(config: &GenConfig, index: usize) -> GeneratedTrace {
    let mut rng = Rng::derive(config.seed, STREAM_TRACE, index as u64);
    let shape = concrete_shape(config.shape, &mut rng);
    let start = start_time(config, index, config.traces, &mut rng);
    let rates = Rates {
        error: config.error_rate,
        timeout: config.timeout_rate,
        slow_tool: config.slow_tool_rate,
    };
    let spec = TraceSpec {
        trace_id: format!("gen{}-{index:07}", config.seed),
        shape,
        start,
        rng,
        rates,
        fail_at: None,
        retry_at: None,
        root_attributes: Map::new(),
        must_finish: false,
    };
    build(config, spec).trace
}

/// Generates twin group number `index`: a clean baseline, a copy that fails
/// at one step, and a copy with one extra failed tool call before a step.
pub fn twin_group(config: &GenConfig, index: usize) -> [GeneratedTrace; 3] {
    let group = format!("gen{}-twin{index:05}", config.seed);
    let mut rng = Rng::derive(config.seed, STREAM_TWIN, index as u64);
    let shape = concrete_shape(config.shape, &mut rng);
    let start = start_time(config, index, config.twins, &mut rng);
    let rates = Rates {
        error: NO_FAILURES,
        timeout: NO_FAILURES,
        slow_tool: config.slow_tool_rate,
    };
    let spec = |role: TwinRole, fail_at: Option<u32>, retry_at: Option<u32>| TraceSpec {
        trace_id: format!("{group}-{}", role_suffix(role)),
        shape,
        start,
        rng: rng.clone(),
        rates,
        fail_at,
        retry_at,
        root_attributes: twin_attributes(&group, role),
        must_finish: true,
    };
    let baseline = build(config, spec(TwinRole::Baseline, None, None));
    let names: Vec<String> = baseline
        .steps
        .iter()
        .map(|step| step.name.clone())
        .collect();
    let (fail_step, requested_step_found) = choose_failing_step(config, index, &names);
    let failing = build(config, spec(TwinRole::Failing, Some(fail_step), None));
    let (retry_step, requested_retry_step_found) =
        choose_retry_step(config, index, &baseline.steps);
    let retry = build(config, spec(TwinRole::Retry, None, Some(retry_step)));
    let info = twin_info(
        group,
        [&baseline, &failing, &retry],
        fail_step,
        [requested_step_found, requested_retry_step_found],
    );
    let members = [
        (baseline, TwinRole::Baseline),
        (failing, TwinRole::Failing),
        (retry, TwinRole::Retry),
    ];
    members.map(|(built, role)| GeneratedTrace {
        twin: Some((role, info.clone())),
        ..built.trace
    })
}

fn role_suffix(role: TwinRole) -> &'static str {
    match role {
        TwinRole::Baseline => "ok",
        TwinRole::Failing => "fail",
        TwinRole::Retry => "retry",
    }
}

fn twin_info(
    group: String,
    [baseline, failing, retry]: [&BuiltTrace; 3],
    step: u32,
    [found, retry_found]: [Option<bool>; 2],
) -> TwinInfo {
    let failure = failing
        .trace
        .failure
        .clone()
        .unwrap_or_else(|| FailureInfo {
            step,
            span_id: String::new(),
            span_name: String::new(),
            error: String::new(),
        });
    let extra = retry.retry.clone().unwrap_or_else(|| RetryInfo {
        step: 0,
        extra_span_id: String::new(),
        retried_span_id: String::new(),
        retried_span_name: String::new(),
        shift_ms: 0,
    });
    TwinInfo {
        group,
        baseline_trace_id: baseline.trace.trace.trace_id.clone(),
        failing_trace_id: failing.trace.trace.trace_id.clone(),
        failing_step: failure.step,
        failing_span_id: failure.span_id,
        failing_span_name: failure.span_name,
        error: failure.error,
        requested_step_found: found,
        retry_trace_id: retry.trace.trace.trace_id.clone(),
        retried_step: extra.step,
        retried_span_id: extra.retried_span_id,
        retried_span_name: extra.retried_span_name,
        retry_span_id: extra.extra_span_id,
        retry_shift_ms: extra.shift_ms,
        requested_retry_step_found: retry_found,
    }
}

/// A generated trace with the builder's step list and retry record.
struct BuiltTrace {
    trace: GeneratedTrace,
    steps: Vec<StepInfo>,
    retry: Option<RetryInfo>,
}

fn build(config: &GenConfig, spec: TraceSpec) -> BuiltTrace {
    let shape = spec.shape;
    let trace_id = spec.trace_id.clone();
    let mut builder = TraceBuilder::new(config, spec);
    // A failure is recorded inside the builder; finish() closes the open spans.
    let _ = shapes::run(&mut builder);
    let Built {
        spans,
        failure,
        steps,
        slow_tool_spans,
        retries,
        retry,
    } = builder.finish();
    let trace = Trace {
        tenant_id: config.tenant_id.clone(),
        namespace: config.namespace.clone(),
        trace_id,
        spans,
    };
    let trace = GeneratedTrace {
        trace,
        shape,
        failure,
        slow_tool_spans,
        retries,
        twin: None,
    };
    BuiltTrace {
        trace,
        steps,
        retry,
    }
}

/// Picks the step the retry twin calls twice: the first tool step with the
/// requested name, or a seeded random one. Steps inside a parallel fan-out are
/// skipped so that everything after the extra call shifts by the same amount;
/// the RAG shape has no tool steps, so its retriever steps stand in.
fn choose_retry_step(config: &GenConfig, index: usize, steps: &[StepInfo]) -> (u32, Option<bool>) {
    let eligible = |kind: SpanType| -> Vec<usize> {
        steps
            .iter()
            .enumerate()
            .filter(|(_, step)| step.kind == kind && !step.parallel)
            .map(|(position, _)| position)
            .collect()
    };
    let mut candidates = eligible(SpanType::Tool);
    if candidates.is_empty() {
        candidates = eligible(SpanType::Retriever);
    }
    if candidates.is_empty() {
        candidates = (0..steps.len()).collect();
    }
    let requested = config.twin_retry_step.as_ref().map(|name| {
        candidates
            .iter()
            .find(|position| &steps[**position].name == name)
    });
    match requested {
        Some(Some(position)) => (*position as u32, Some(true)),
        _ => {
            let mut rng = Rng::derive(config.seed, STREAM_TWIN_RETRY, index as u64);
            let pick = candidates
                .get(rng.below(candidates.len() as u64) as usize)
                .copied()
                .unwrap_or(0);
            (pick as u32, requested.map(|_| false))
        }
    }
}

/// Picks the step the failing twin fails at: the first step with the requested
/// name, or a seeded random step.
fn choose_failing_step(
    config: &GenConfig,
    index: usize,
    step_names: &[String],
) -> (u32, Option<bool>) {
    let requested = config
        .twin_fail_step
        .as_ref()
        .map(|name| step_names.iter().position(|step| step == name));
    match requested {
        Some(Some(position)) => (position as u32, Some(true)),
        _ => {
            let mut rng = Rng::derive(config.seed, STREAM_TWIN_STEP, index as u64);
            let step = rng.below(step_names.len() as u64) as u32;
            (step, requested.map(|_| false))
        }
    }
}

fn twin_attributes(group: &str, role: TwinRole) -> Map<String, Value> {
    let mut attributes = Map::new();
    attributes.insert("twin".to_string(), json!({ "group": group, "role": role }));
    attributes
}

fn concrete_shape(shape: Shape, rng: &mut Rng) -> Shape {
    let picked = *rng.pick(&Shape::CONCRETE);
    if shape == Shape::Mixed { picked } else { shape }
}

/// Spreads `count` traces evenly over the window, with seeded jitter inside each slot.
fn start_time(config: &GenConfig, index: usize, count: usize, rng: &mut Rng) -> DateTime<Utc> {
    let window_ms = config.window_minutes.saturating_mul(MS_PER_MINUTE);
    let slot_ms = window_ms / count.max(1) as u64;
    let jitter = rng.below(slot_ms);
    let offset = slot_ms.saturating_mul(index as u64).saturating_add(jitter);
    i64::try_from(offset)
        .ok()
        .and_then(Duration::try_milliseconds)
        .and_then(|offset| config.start.checked_add_signed(offset))
        .unwrap_or(config.start)
}

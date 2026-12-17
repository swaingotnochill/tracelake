//! Every generated trace is a well-formed tree that honours the settings.

mod common;

use std::collections::{HashMap, HashSet};
use tracelake_core::{Span, SpanStatus, SpanType};
use tracelake_gen::{
    EMBEDDING_MODEL, GENERATED_ATTRIBUTE_KEYS, GenConfig, GeneratedTrace, RERANK_MODEL, Shape,
    generate_all,
};

fn depth_of(span: &Span, by_id: &HashMap<&str, &Span>) -> u32 {
    let mut depth = 1;
    let mut current = span;
    while let Some(parent) = &current.parent_span_id {
        current = by_id[parent.as_str()];
        depth += 1;
    }
    depth
}

fn check_trace(config: &GenConfig, generated: &GeneratedTrace) {
    let spans = &generated.trace.spans;
    let by_id: HashMap<&str, &Span> = spans
        .iter()
        .map(|span| (span.span_id.as_str(), span))
        .collect();
    assert_eq!(by_id.len(), spans.len(), "span ids are unique");
    assert_eq!(
        spans
            .iter()
            .filter(|span| span.parent_span_id.is_none())
            .count(),
        1,
        "one root"
    );
    for span in spans {
        assert_eq!(span.trace_id, generated.trace.trace_id);
        assert_eq!(span.tenant_id, config.tenant_id);
        assert_eq!(span.namespace, config.namespace);
        assert!(
            depth_of(span, &by_id) <= config.max_depth,
            "{} is too deep",
            span.span_id
        );
        check_timing(span, &by_id);
        check_status(span);
        check_usage(config, span);
    }
    let root = &spans[0];
    assert_eq!(root.status == SpanStatus::Ok, generated.failure.is_none());
}

fn check_timing(span: &Span, by_id: &HashMap<&str, &Span>) {
    let end = span.end_time.expect("every span ends");
    assert!(
        end >= span.start_time,
        "{} ends before it starts",
        span.span_id
    );
    if let Some(parent) = &span.parent_span_id {
        let parent = by_id
            .get(parent.as_str())
            .expect("parent exists in the trace");
        let parent_end = parent.end_time.expect("parent ends");
        assert!(
            span.start_time >= parent.start_time && end <= parent_end,
            "{} {} lies outside its parent {} in {}",
            span.span_id,
            span.name,
            parent.span_id,
            span.trace_id
        );
    }
}

fn check_status(span: &Span) {
    match span.status {
        SpanStatus::Ok => assert!(
            span.error.is_none(),
            "ok span {} has an error",
            span.span_id
        ),
        SpanStatus::Error | SpanStatus::Timeout => assert!(
            span.error.is_some(),
            "failed span {} has no error",
            span.span_id
        ),
    }
    assert!(span.tags.contains(&"synthetic".to_string()));
}

fn check_usage(config: &GenConfig, span: &Span) {
    let Some(model) = &span.model else {
        assert!(span.tokens.is_none() && span.cost_usd.is_none());
        return;
    };
    let price = config.pricing.get(model).expect("model is priced");
    assert_eq!(span.provider.as_deref(), Some(price.provider.as_str()));
    let is_fixed = model == EMBEDDING_MODEL || model == RERANK_MODEL;
    assert!(
        is_fixed
            || config
                .models
                .weights
                .iter()
                .any(|entry| &entry.model == model)
    );
    if let Some(tokens) = &span.tokens {
        assert_eq!(tokens.total, tokens.prompt + tokens.completion);
        assert_eq!(
            span.cost_usd,
            Some(price.cost_usd(tokens.prompt, tokens.completion))
        );
    } else {
        assert_ne!(
            span.status,
            SpanStatus::Ok,
            "successful model calls report tokens"
        );
    }
}

#[test]
fn traces_are_well_formed_for_every_shape_depth_and_fan_out() {
    for shape in [Shape::Support, Shape::Coding, Shape::Rag, Shape::Mixed] {
        for (max_depth, branching) in [(2, 1), (3, 2), (4, 3), (6, 5)] {
            let config = GenConfig {
                shape,
                max_depth,
                branching,
                traces: 60,
                twins: 5,
                error_rate: 0.05,
                timeout_rate: 0.05,
                slow_tool_rate: 0.2,
                ..GenConfig::default()
            };
            for generated in generate_all(&config) {
                check_trace(&config, &generated);
                if shape != Shape::Mixed {
                    assert_eq!(generated.shape, shape);
                }
            }
        }
    }
}

#[test]
fn depth_limit_is_reached_when_allowed() {
    let config = GenConfig {
        shape: Shape::Support,
        max_depth: 5,
        branching: 4,
        traces: 200,
        ..GenConfig::default()
    };
    let deepest = generate_all(&config)
        .iter()
        .flat_map(|generated| {
            let spans = &generated.trace.spans;
            let by_id: HashMap<&str, &Span> = spans
                .iter()
                .map(|span| (span.span_id.as_str(), span))
                .collect();
            spans
                .iter()
                .map(|span| depth_of(span, &by_id))
                .collect::<Vec<_>>()
        })
        .max();
    assert_eq!(deepest, Some(5));
}

#[test]
fn fan_out_stays_within_branching() {
    let config = GenConfig {
        traces: 200,
        branching: 2,
        error_rate: 0.0,
        timeout_rate: 0.0,
        ..GenConfig::default()
    };
    for generated in generate_all(&config) {
        let mut children: HashMap<(String, String), usize> = HashMap::new();
        for span in &generated.trace.spans {
            let parent = span.parent_span_id.clone().unwrap_or_default();
            *children.entry((parent, span.name.clone())).or_default() += 1;
        }
        for ((_, name), count) in children {
            if ["vector-search", "select-tool", "apply-patch"].contains(&name.as_str()) {
                assert!(count <= 2, "{count} x {name} under one parent");
            }
        }
    }
}

#[test]
fn zero_rates_give_no_failed_traces() {
    let config = GenConfig {
        traces: 300,
        error_rate: 0.0,
        timeout_rate: 0.0,
        slow_tool_rate: 0.0,
        max_retries: 10,
        ..GenConfig::default()
    };
    for generated in generate_all(&config) {
        assert!(
            generated.failure.is_none(),
            "{} failed",
            generated.trace.trace_id
        );
        assert_eq!((generated.retries, generated.slow_tool_spans), (0, 0));
        // The only error spans are failing test runs that a later attempt fixed.
        for span in &generated.trace.spans {
            assert!(span.status != SpanStatus::Timeout);
            if span.status == SpanStatus::Error {
                assert_eq!(span.name, "run-tests");
            }
        }
    }
}

#[test]
fn certain_errors_stop_every_trace_at_its_first_step() {
    let config = GenConfig {
        traces: 30,
        error_rate: 1.0,
        timeout_rate: 0.0,
        ..GenConfig::default()
    };
    for generated in generate_all(&config) {
        let failure = generated.failure.expect("every trace fails");
        assert_eq!(failure.step, 0);
        assert_eq!(generated.trace.spans[0].status, SpanStatus::Error);
    }
}

#[test]
fn certain_timeouts_are_retried_then_fail() {
    let config = GenConfig {
        traces: 30,
        error_rate: 0.0,
        timeout_rate: 1.0,
        max_retries: 2,
        ..GenConfig::default()
    };
    for generated in generate_all(&config) {
        let timeouts = generated
            .trace
            .spans
            .iter()
            .filter(|span| span.status == SpanStatus::Timeout)
            .count();
        assert_eq!(timeouts, 3);
        assert_eq!(generated.retries, 2);
        assert!(generated.failure.is_some());
    }
}

#[test]
fn slow_tools_are_counted_and_slow() {
    let config = GenConfig {
        traces: 50,
        error_rate: 0.0,
        timeout_rate: 0.0,
        slow_tool_rate: 1.0,
        ..GenConfig::default()
    };
    for generated in generate_all(&config) {
        let tools = generated
            .trace
            .spans
            .iter()
            .filter(|span| span.span_type == SpanType::Tool)
            .count();
        assert_eq!(generated.slow_tool_spans, tools);
    }
}

#[test]
fn rates_are_roughly_honoured() {
    let config = GenConfig {
        traces: 2_000,
        shape: Shape::Rag,
        error_rate: 0.1,
        timeout_rate: 0.0,
        ..GenConfig::default()
    };
    let traces = generate_all(&config);
    // RAG traces have 4 to 6 steps; with a 10% error rate per step most survive.
    let failed = traces
        .iter()
        .filter(|generated| generated.failure.is_some())
        .count();
    assert!(
        (400..900).contains(&failed),
        "{failed} of 2000 traces failed"
    );
}

#[test]
fn payload_size_sets_the_completion_size() {
    for payload_bytes in [64, 2_048] {
        let config = GenConfig {
            traces: 20,
            shape: Shape::Support,
            payload_bytes,
            error_rate: 0.0,
            timeout_rate: 0.0,
            ..GenConfig::default()
        };
        for generated in generate_all(&config) {
            let reply = generated
                .trace
                .spans
                .iter()
                .find(|span| span.name == "draft-reply")
                .expect("reply exists");
            let content = reply.output.as_ref().expect("reply output")["content"]
                .as_str()
                .expect("text")
                .len();
            assert!(
                content <= payload_bytes && content + 1 >= payload_bytes,
                "{content} for {payload_bytes}"
            );
        }
    }
}

#[test]
fn tags_attributes_models_and_scores_are_applied() {
    let config = GenConfig {
        traces: 100,
        tags: vec!["demo".to_string()],
        attributes: [("env".to_string(), serde_json::json!("staging"))]
            .into_iter()
            .collect(),
        models: tracelake_gen::ModelMix::parse("gpt-4o-mini").expect("mix parses"),
        eval_rate: 1.0,
        error_rate: 0.0,
        timeout_rate: 0.0,
        ..GenConfig::default()
    };
    let mut scored_traces = HashSet::new();
    for generated in generate_all(&config) {
        for span in &generated.trace.spans {
            assert!(span.tags.contains(&"demo".to_string()));
            assert_eq!(span.attributes["env"], serde_json::json!("staging"));
            if span.span_type == SpanType::Llm && span.model.as_deref() != Some(EMBEDDING_MODEL) {
                assert_eq!(span.model.as_deref(), Some("gpt-4o-mini"));
            }
            if span.span_type == SpanType::Eval {
                assert!(!span.scores.is_empty());
                scored_traces.insert(span.trace_id.clone());
            }
        }
    }
    assert_eq!(
        scored_traces.len(),
        100,
        "eval_rate 1 puts an eval in every trace"
    );
}

#[test]
fn generated_attribute_keys_are_all_reserved() {
    let config = GenConfig {
        traces: 300,
        twins: 10,
        timeout_rate: 0.2,
        max_depth: 6,
        ..GenConfig::default()
    };
    for generated in generate_all(&config) {
        for span in &generated.trace.spans {
            if let Some(attributes) = span.attributes.as_object() {
                for key in attributes.keys() {
                    assert!(
                        GENERATED_ATTRIBUTE_KEYS.contains(&key.as_str()),
                        "{key} is not in GENERATED_ATTRIBUTE_KEYS"
                    );
                }
            }
        }
    }
}

#[test]
fn deep_wide_support_traces_stay_bounded() {
    let config = GenConfig {
        shape: Shape::Support,
        max_depth: 12,
        branching: 16,
        error_rate: 0.0,
        timeout_rate: 0.0,
        payload_bytes: 16,
        traces: 40,
        twins: 10,
        ..GenConfig::default()
    };
    let largest = generate_all(&config)
        .iter()
        .map(|generated| generated.trace.spans.len())
        .max();
    assert!(
        largest.is_some_and(|spans| spans < 5_000),
        "largest trace has {largest:?} spans"
    );
}

#[test]
fn a_tag_that_is_already_there_is_not_repeated() {
    let config = GenConfig {
        traces: 5,
        tags: vec!["synthetic".to_string(), "demo".to_string()],
        ..GenConfig::default()
    };
    for generated in generate_all(&config) {
        let tags = &generated.trace.spans[0].tags;
        assert_eq!(tags.iter().filter(|tag| *tag == "synthetic").count(), 1);
        assert!(tags.contains(&"demo".to_string()));
    }
}

#[test]
fn a_coding_trace_that_runs_out_of_attempts_fails_its_last_attempt() {
    let config = GenConfig {
        shape: Shape::Coding,
        traces: 300,
        max_retries: 0,
        error_rate: 0.0,
        timeout_rate: 0.0,
        ..GenConfig::default()
    };
    let mut gave_up = 0;
    for generated in generate_all(&config) {
        let Some(failure) = &generated.failure else {
            continue;
        };
        gave_up += 1;
        assert_eq!(failure.error, "tests still failing after 1 attempt");
        assert_eq!(failure.span_name, "run-tests");
        let attempt = generated
            .trace
            .spans
            .iter()
            .find(|span| span.name == "attempt-1")
            .expect("attempt chain");
        assert_eq!(attempt.status, SpanStatus::Error);
        assert_eq!(
            generated.trace.spans[0].error.as_deref(),
            Some("tests still failing after 1 attempt")
        );
    }
    assert!(
        gave_up > 100,
        "about half the traces fail their only attempt, got {gave_up}"
    );
}

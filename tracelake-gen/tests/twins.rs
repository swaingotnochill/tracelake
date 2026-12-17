//! Twin pairs share a seed and differ only from the failing step on.

use chrono::Duration;
use std::collections::{HashMap, HashSet};
use tracelake_core::{Span, SpanStatus};
use tracelake_gen::{
    GenConfig, GeneratedTrace, RETRY_SPAN_SUFFIX, Shape, TwinRole, generate_all, twin_group,
};

fn ancestors(span_id: &str, spans: &[Span]) -> HashSet<String> {
    let by_id: HashMap<&str, &Span> = spans
        .iter()
        .map(|span| (span.span_id.as_str(), span))
        .collect();
    let mut found = HashSet::new();
    let mut current = by_id[span_id];
    while let Some(parent) = &current.parent_span_id {
        found.insert(parent.clone());
        current = by_id[parent.as_str()];
    }
    found
}

fn without_trace_id(span: &Span) -> Span {
    Span {
        trace_id: String::new(),
        ..span.clone()
    }
}

fn check_pair(baseline: &GeneratedTrace, failing: &GeneratedTrace) {
    let (_, info) = failing.twin.clone().expect("twin details");
    assert!(
        baseline.failure.is_none(),
        "baseline {} fails",
        info.baseline_trace_id
    );
    let failure = failing.failure.clone().expect("failing twin fails");
    assert_eq!(
        (failure.step, &failure.span_id),
        (info.failing_step, &info.failing_span_id)
    );
    assert!(failure.error.contains("injected twin failure"));

    let skip = ancestors(&failure.span_id, &failing.trace.spans);
    let baseline_spans: HashMap<&str, &Span> = baseline
        .trace
        .spans
        .iter()
        .map(|span| (span.span_id.as_str(), span))
        .collect();
    for span in &failing.trace.spans {
        if span.span_id == failure.span_id || skip.contains(&span.span_id) {
            continue;
        }
        let twin = baseline_spans[span.span_id.as_str()];
        assert_eq!(
            without_trace_id(span),
            without_trace_id(twin),
            "{} differs",
            span.span_id
        );
    }
    let failed = failing
        .trace
        .spans
        .iter()
        .find(|span| span.span_id == failure.span_id)
        .expect("failed span");
    let twin = baseline_spans[failure.span_id.as_str()];
    assert_eq!(
        (failed.name.as_str(), failed.start_time),
        (twin.name.as_str(), twin.start_time)
    );
    assert_eq!(failed.status, SpanStatus::Error);
    assert!(failing.trace.spans.len() <= baseline.trace.spans.len());
}

#[test]
fn failing_twin_matches_the_baseline_until_the_failing_step() {
    for shape in [Shape::Support, Shape::Coding, Shape::Rag] {
        for max_retries in [0, 2] {
            let config = GenConfig {
                shape,
                max_retries,
                twins: 40,
                traces: 0,
                slow_tool_rate: 0.2,
                ..GenConfig::default()
            };
            for index in 0..config.twins {
                let [baseline, failing, _] = twin_group(&config, index);
                check_pair(&baseline, &failing);
            }
        }
    }
}

#[test]
fn twins_ignore_random_errors_and_timeouts() {
    let config = GenConfig {
        twins: 50,
        traces: 0,
        error_rate: 0.5,
        timeout_rate: 0.5,
        ..GenConfig::default()
    };
    for generated in generate_all(&config) {
        let (role, _) = generated.twin.clone().expect("twin details");
        assert_eq!(generated.failure.is_some(), role == TwinRole::Failing);
        assert!(
            generated
                .trace
                .spans
                .iter()
                .all(|span| span.status != SpanStatus::Timeout)
        );
    }
}

#[test]
fn a_named_step_is_used_when_the_trace_has_it() {
    let config = GenConfig {
        shape: Shape::Coding,
        twins: 20,
        traces: 0,
        twin_fail_step: Some("run-tests".to_string()),
        ..GenConfig::default()
    };
    for index in 0..config.twins {
        let [_, failing, _] = twin_group(&config, index);
        let (_, info) = failing.twin.expect("twin details");
        assert_eq!(info.failing_span_name, "run-tests");
        assert_eq!(info.requested_step_found, Some(true));
    }
}

#[test]
fn a_missing_named_step_falls_back_to_a_random_step() {
    let config = GenConfig {
        shape: Shape::Rag,
        twins: 5,
        traces: 0,
        twin_fail_step: Some("run-tests".to_string()),
        ..GenConfig::default()
    };
    for index in 0..config.twins {
        let [_, failing, _] = twin_group(&config, index);
        let (_, info) = failing.twin.expect("twin details");
        assert_eq!(info.requested_step_found, Some(false));
        assert!(!info.failing_span_name.is_empty());
    }
}

#[test]
fn twin_roots_say_which_side_they_are() {
    let config = GenConfig {
        twins: 1,
        traces: 0,
        ..GenConfig::default()
    };
    let [baseline, failing, retry] = twin_group(&config, 0);
    assert_eq!(
        baseline.trace.spans[0].attributes["twin"]["role"],
        "baseline"
    );
    assert_eq!(failing.trace.spans[0].attributes["twin"]["role"], "failing");
    assert_eq!(retry.trace.spans[0].attributes["twin"]["role"], "retry");
    assert!(retry.trace.trace_id.ends_with("-retry"));
    assert!(baseline.trace.trace_id.ends_with("-ok") && failing.trace.trace_id.ends_with("-fail"));
}

/// The baseline span as the retry twin should have it: shifted by the extra
/// call's time when it starts at or after the retried step, or stretched when
/// it contains the retried step.
fn expected_in_retry(
    span: &Span,
    cut: chrono::DateTime<chrono::Utc>,
    shift: Duration,
    containing: &HashSet<String>,
) -> Span {
    let mut expected = without_trace_id(span);
    if containing.contains(&span.span_id) {
        expected.end_time = span.end_time.map(|end| end + shift);
    } else if span.start_time >= cut {
        expected.start_time = span.start_time + shift;
        expected.end_time = span.end_time.map(|end| end + shift);
    }
    if span.parent_span_id.is_none() {
        expected.attributes["twin"]["role"] = serde_json::json!("retry");
    }
    expected
}

fn check_retry(baseline: &GeneratedTrace, retry: &GeneratedTrace) {
    let (role, info) = retry.twin.clone().expect("twin details");
    assert_eq!(role, TwinRole::Retry);
    assert!(
        retry.failure.is_none(),
        "retry twin {} fails",
        info.retry_trace_id
    );
    assert_eq!(retry.trace.spans.len(), baseline.trace.spans.len() + 1);
    let find = |spans: &[Span], id: &str| {
        spans
            .iter()
            .find(|span| span.span_id == id)
            .cloned()
            .expect("span exists")
    };
    let extra = find(&retry.trace.spans, &info.retry_span_id);
    let original = find(&baseline.trace.spans, &info.retried_span_id);
    assert_eq!(
        info.retry_span_id,
        format!("{}{RETRY_SPAN_SUFFIX}", info.retried_span_id)
    );
    assert_eq!(
        (extra.name.as_str(), &extra.status),
        (original.name.as_str(), &SpanStatus::Error)
    );
    assert_eq!(
        (extra.start_time, &extra.parent_span_id),
        (original.start_time, &original.parent_span_id)
    );
    assert_eq!(
        (extra.span_type.clone(), extra.input.clone()),
        (original.span_type.clone(), original.input.clone())
    );

    let shift = Duration::milliseconds(info.retry_shift_ms);
    let containing = ancestors(&info.retried_span_id, &baseline.trace.spans);
    for span in &baseline.trace.spans {
        let actual = without_trace_id(&find(&retry.trace.spans, &span.span_id));
        assert_eq!(
            actual,
            expected_in_retry(span, original.start_time, shift, &containing),
            "{}",
            span.span_id
        );
    }
}

#[test]
fn retry_twin_is_the_baseline_plus_one_failed_call() {
    for shape in [Shape::Support, Shape::Coding, Shape::Rag] {
        for max_depth in [2, 4, 7] {
            let config = GenConfig {
                shape,
                max_depth,
                twins: 30,
                traces: 0,
                slow_tool_rate: 0.2,
                ..GenConfig::default()
            };
            for index in 0..config.twins {
                let [baseline, _, retry] = twin_group(&config, index);
                check_retry(&baseline, &retry);
            }
        }
    }
}

#[test]
fn retry_twin_repeats_a_tool_call_and_rag_repeats_its_rerank() {
    for (shape, expected) in [
        (Shape::Coding, None),
        (Shape::Support, None),
        (Shape::Rag, Some("rerank")),
    ] {
        let config = GenConfig {
            shape,
            twins: 20,
            traces: 0,
            ..GenConfig::default()
        };
        for index in 0..config.twins {
            let [_, _, retry] = twin_group(&config, index);
            let (_, info) = retry.twin.expect("twin details");
            let extra = retry
                .trace
                .spans
                .iter()
                .find(|span| span.span_id == info.retry_span_id)
                .expect("extra span");
            match expected {
                Some(name) => assert_eq!(info.retried_span_name, name),
                None => assert_eq!(extra.span_type, tracelake_core::SpanType::Tool),
            }
        }
    }
}

#[test]
fn a_named_retry_step_is_used_when_the_trace_has_it() {
    let config = GenConfig {
        shape: Shape::Coding,
        twins: 10,
        traces: 0,
        twin_retry_step: Some("run-tests".to_string()),
        ..GenConfig::default()
    };
    for index in 0..config.twins {
        let [_, _, retry] = twin_group(&config, index);
        let (_, info) = retry.twin.expect("twin details");
        assert_eq!(
            (
                info.retried_span_name.as_str(),
                info.requested_retry_step_found
            ),
            ("run-tests", Some(true))
        );
    }
    let config = GenConfig {
        shape: Shape::Rag,
        twin_retry_step: Some("run-tests".to_string()),
        ..config
    };
    let [_, _, retry] = twin_group(&config, 0);
    assert_eq!(
        retry
            .twin
            .expect("twin details")
            .1
            .requested_retry_step_found,
        Some(false)
    );
}

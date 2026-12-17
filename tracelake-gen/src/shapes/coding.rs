//! Coding agent: plan, then edit and test in a loop. A failing test run
//! starts another attempt, up to `max_retries` extra attempts.

use super::{common_root_attributes, maybe_eval};
use crate::builder::{Aborted, Completion, LlmCall, TraceBuilder};
use crate::text::{phrase, sentences, vocabulary};
use serde_json::{Map, Value, json};
use tracelake_core::SpanType;

const REPOS: &[&str] = &[
    "acme/web-app",
    "acme/payments-service",
    "acme/data-pipeline",
    "acme/mobile-client",
];
const LANGUAGES: &[&str] = &["rust", "python", "typescript", "go"];
const FILES: &[&str] = &[
    "src/lib.rs",
    "src/handlers/orders.rs",
    "src/db/query.rs",
    "tests/api_test.py",
    "app/models/user.py",
    "src/components/Cart.tsx",
    "internal/cache/cache.go",
    "src/config.ts",
];
const PLAN_PROMPT: &str = "You are a coding agent. Plan the change as a list of steps.";
const EDIT_PROMPT: &str = "Rewrite the file to implement the plan. Return a unified diff.";
const DEBUG_PROMPT: &str = "Read the failing test output and find the cause.";
const SUMMARY_PROMPT: &str = "Summarize the change for the pull request description.";
/// Chance that a test run passes, by attempt; later attempts use the last value.
const PASS_CHANCE_BY_ATTEMPT: &[f64] = &[0.45, 0.7, 0.85, 0.95];
const DEBUG_AGENT_RATE: f64 = 0.5;
const TASK_BYTES: usize = 120;
const FILE_LINES: (u64, u64) = (40, 900);
const LINES_CHANGED: (u64, u64) = (1, 80);
const TEST_COUNT: (u64, u64) = (20, 400);
const FAILED_TESTS: (u64, u64) = (1, 12);
const GREP_MATCHES: (u64, u64) = (1, 20);
const READ_MS: (u64, u64) = (20, 150);
const PATCH_MS: (u64, u64) = (20, 200);
const TEST_MS: (u64, u64) = (2_000, 45_000);
const GREP_MS: (u64, u64) = (30, 400);
const BRANCH_WORDS: usize = 2;
const GREP_PATTERN_WORDS: usize = 1;
/// The pull-request summary is half the payload size.
const SUMMARY_DIVISOR: usize = 2;
/// The failure analysis reads and writes half the payload size.
const ANALYSIS_DIVISOR: usize = 2;

/// Builds one coding-agent trace.
pub fn run(builder: &mut TraceBuilder<'_>) -> Result<(), Aborted> {
    let attributes = root_attributes(builder);
    let root = builder.open_root(SpanType::Agent, "coding-agent", attributes);
    let words = vocabulary(builder.shape());
    let task = format!("Fix: {}", sentences(&mut builder.rng, words, TASK_BYTES));
    let input = Some(json!({ "task": task }));
    builder.set_io(root, input.clone(), None);

    let files: Vec<&str> = (0..builder.fanout())
        .map(|_| *builder.rng.pick(FILES))
        .collect();
    let steps: Vec<String> = files.iter().map(|file| format!("edit {file}")).collect();
    let plan = Completion::Json(json!({ "steps": steps }));
    builder.llm(
        root,
        LlmCall::new("plan", PLAN_PROMPT, task.clone(), 0, plan),
    )?;
    read_files(builder, root, &files)?;
    let attempts = edit_until_tests_pass(builder, root, &files)?;

    let payload = builder.config().payload_bytes;
    let summary = LlmCall::new(
        "summarize",
        SUMMARY_PROMPT,
        task,
        payload,
        Completion::Text(payload / SUMMARY_DIVISOR),
    );
    let summary = builder.llm(root, summary)?;
    maybe_eval(
        builder,
        root,
        summary,
        "review",
        &["diff_quality", "tests_passed"],
    );
    let output = json!({ "status": "tests_passed", "attempts": attempts });
    builder.set_io(root, input, Some(output));
    Ok(())
}

fn root_attributes(builder: &mut TraceBuilder<'_>) -> Map<String, Value> {
    let mut attributes = common_root_attributes(builder);
    let words = vocabulary(builder.shape());
    attributes.insert("repo".to_string(), json!(builder.rng.pick(REPOS)));
    attributes.insert("language".to_string(), json!(builder.rng.pick(LANGUAGES)));
    let branch = phrase(&mut builder.rng, words, BRANCH_WORDS).replace(' ', "-");
    attributes.insert("branch".to_string(), json!(format!("fix/{branch}")));
    attributes
}

fn read_files(
    builder: &mut TraceBuilder<'_>,
    parent: usize,
    files: &[&str],
) -> Result<usize, Aborted> {
    let contents: Vec<Value> = files
        .iter()
        .map(|file| json!({ "path": file, "lines": builder.rng.range(FILE_LINES.0, FILE_LINES.1) }))
        .collect();
    let input = json!({ "paths": files });
    builder.tool(
        parent,
        "read-files",
        input,
        json!({ "files": contents }),
        READ_MS,
    )
}

/// Runs attempts until the tests pass and returns how many were used. The
/// last attempt fails the trace when its tests still fail.
fn edit_until_tests_pass(
    builder: &mut TraceBuilder<'_>,
    root: usize,
    files: &[&str],
) -> Result<u32, Aborted> {
    let attempts = builder.config().max_retries + 1;
    for attempt in 1..attempts {
        if attempt_round(builder, root, files, attempt)? {
            return Ok(attempt);
        }
    }
    attempt_round(builder, root, files, attempts)?;
    Ok(attempts)
}

/// One edit-and-test round; returns whether the tests passed. Twin traces
/// always pass on their last attempt, so the baseline finishes.
fn attempt_round(
    builder: &mut TraceBuilder<'_>,
    root: usize,
    files: &[&str],
    attempt: u32,
) -> Result<bool, Aborted> {
    let group = builder.group(root, SpanType::Chain, &format!("attempt-{attempt}"));
    edit_files(builder, group, files)?;
    let total = builder.rng.range(TEST_COUNT.0, TEST_COUNT.1);
    let output = json!({ "passed": total, "failed": 0 });
    let input = json!({ "command": "make test" });
    let test_run = builder.tool(group, "run-tests", input, output, TEST_MS)?;
    let index = (attempt as usize - 1).min(PASS_CHANCE_BY_ATTEMPT.len() - 1);
    let last_attempt = attempt == builder.config().max_retries + 1;
    let passed = builder.rng.chance(PASS_CHANCE_BY_ATTEMPT[index])
        || (last_attempt && builder.must_finish());
    if !passed {
        let failed = builder.rng.range(FAILED_TESTS.0, FAILED_TESTS.1).min(total);
        let output = json!({ "passed": total - failed, "failed": failed });
        builder.mark_failed(
            test_run,
            format!("{failed} of {total} tests failed"),
            output,
        );
        if last_attempt {
            let noun = if attempt == 1 { "attempt" } else { "attempts" };
            let error = format!("tests still failing after {attempt} {noun}");
            return Err(builder.fail_trace(test_run, error));
        }
        if builder.can_nest(group) && builder.rng.chance(DEBUG_AGENT_RATE) {
            debug_agent(builder, group)?;
        }
    }
    builder.end_group(group, root);
    Ok(passed)
}

fn edit_files(
    builder: &mut TraceBuilder<'_>,
    parent: usize,
    files: &[&str],
) -> Result<(), Aborted> {
    let payload = builder.config().payload_bytes;
    for file in files {
        let edit = LlmCall::new(
            "edit",
            EDIT_PROMPT,
            format!("Edit {file}."),
            payload,
            Completion::Text(payload),
        );
        builder.llm(parent, edit)?;
        let changed = builder.rng.range(LINES_CHANGED.0, LINES_CHANGED.1);
        let output = json!({ "applied": true, "lines_changed": changed });
        builder.tool(
            parent,
            "apply-patch",
            json!({ "path": file }),
            output,
            PATCH_MS,
        )?;
    }
    Ok(())
}

fn debug_agent(builder: &mut TraceBuilder<'_>, parent: usize) -> Result<(), Aborted> {
    let agent = builder.open(Some(parent), SpanType::Agent, "debug-agent", Map::new());
    let context = builder.config().payload_bytes / ANALYSIS_DIVISOR;
    let user = "Tests failed; find the cause.".to_string();
    let analysis = LlmCall::new(
        "analyze-failure",
        DEBUG_PROMPT,
        user,
        context,
        Completion::Text(context),
    );
    builder.llm(agent, analysis)?;
    let words = vocabulary(builder.shape());
    let pattern = phrase(&mut builder.rng, words, GREP_PATTERN_WORDS);
    let matches = builder.rng.range(GREP_MATCHES.0, GREP_MATCHES.1);
    let output = json!({ "matches": matches });
    builder.tool(
        agent,
        "grep-codebase",
        json!({ "pattern": pattern }),
        output,
        GREP_MS,
    )?;
    builder.close(agent);
    Ok(())
}

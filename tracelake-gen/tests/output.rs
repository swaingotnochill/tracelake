//! Batch files, the manifest, out-of-order mode, and the output directory rules.

mod common;

use common::{batch_spans, by_trace, files, write};
use std::collections::HashMap;
use tracelake_gen::{GenConfig, GenError, MANIFEST_FILE, OutputConfig, generate_all, write_output};

fn config() -> GenConfig {
    GenConfig {
        traces: 80,
        twins: 4,
        ..GenConfig::default()
    }
}

fn canonical_lines(spans: &[tracelake_core::Span]) -> Vec<String> {
    let mut lines: Vec<String> = spans
        .iter()
        .map(|span| serde_json::to_string(span).expect("span encodes"))
        .collect();
    lines.sort();
    lines
}

#[test]
fn batches_hold_exactly_the_generated_spans_in_order() {
    let (dir, manifest) = write(&config(), |output| output.batch_spans = 100);
    let written = batch_spans(&dir.path().join("out"));
    let generated: Vec<_> = generate_all(&config())
        .into_iter()
        .flat_map(|trace| trace.trace.spans)
        .collect();
    assert_eq!(written, generated);
    assert_eq!(manifest.counts.spans, written.len());
    assert_eq!(
        manifest
            .batches
            .iter()
            .map(|batch| batch.spans)
            .sum::<usize>(),
        written.len()
    );
    assert!(manifest.batches.iter().all(|batch| batch.spans <= 100));
}

#[test]
fn batches_respect_the_byte_budget() {
    let (dir, manifest) = write(
        &GenConfig {
            payload_bytes: 4_096,
            ..config()
        },
        |output| output.batch_bytes = 64 * 1024,
    );
    for (name, bytes) in files(&dir.path().join("out")) {
        if name.starts_with("batch-") {
            assert!(bytes.len() <= 64 * 1024, "{name} has {} bytes", bytes.len());
        }
    }
    assert!(manifest.batches.len() > 1);
}

#[test]
fn out_of_order_mode_reorders_but_keeps_every_span() {
    let (in_order, _) = write(&config(), |output| output.batch_spans = 100);
    let (shuffled, _) = write(&config(), |output| {
        output.batch_spans = 100;
        output.out_of_order = true;
        output.shuffle_window = 200;
    });
    let in_order = batch_spans(&in_order.path().join("out"));
    let shuffled = batch_spans(&shuffled.path().join("out"));
    assert_ne!(in_order, shuffled);
    assert_eq!(canonical_lines(&in_order), canonical_lines(&shuffled));

    let position: HashMap<(String, String), usize> = shuffled
        .iter()
        .enumerate()
        .map(|(index, span)| ((span.trace_id.clone(), span.span_id.clone()), index))
        .collect();
    let child_first = shuffled.iter().filter(|span| {
        span.parent_span_id.as_ref().is_some_and(|parent| {
            position[&(span.trace_id.clone(), parent.clone())]
                > position[&(span.trace_id.clone(), span.span_id.clone())]
        })
    });
    assert!(
        child_first.count() > 0,
        "some children arrive before their parents"
    );
    let split = by_trace(&shuffled)
        .values()
        .filter(|spans| {
            let first = position[&(spans[0].trace_id.clone(), spans[0].span_id.clone())] / 100;
            spans
                .iter()
                .any(|span| position[&(span.trace_id.clone(), span.span_id.clone())] / 100 != first)
        })
        .count();
    assert!(split > 0, "some traces are split across batches");
}

#[test]
fn manifest_counts_match_the_batches() {
    let (dir, manifest) = write(
        &GenConfig {
            error_rate: 0.05,
            ..config()
        },
        |_| {},
    );
    let spans = batch_spans(&dir.path().join("out"));
    assert_eq!(manifest.counts.traces, by_trace(&spans).len());
    let errors = spans
        .iter()
        .filter(|span| span.status == tracelake_core::SpanStatus::Error)
        .count();
    assert_eq!(
        manifest
            .counts
            .spans_by_status
            .get("error")
            .copied()
            .unwrap_or(0),
        errors
    );
    assert_eq!(manifest.twins.len(), 4);
    let cost: f64 = spans.iter().filter_map(|span| span.cost_usd).sum();
    assert!((manifest.counts.total_cost_usd - cost).abs() < 1e-5);
    let text = std::fs::read_to_string(dir.path().join("out").join(MANIFEST_FILE))
        .expect("manifest exists");
    let parsed: serde_json::Value = serde_json::from_str(&text).expect("manifest is json");
    assert_eq!(parsed["config"]["seed"], 42);
    assert!(parsed.get("out_dir").is_none());
}

#[test]
fn earlier_output_is_only_replaced_with_force() {
    let dir = tempfile::tempdir().expect("temp dir");
    let out = dir.path().join("out");
    std::fs::create_dir_all(&out).expect("create dir");
    std::fs::write(out.join("notes.txt"), "keep me").expect("write note");
    let mut output = OutputConfig::new(out.clone());
    write_output(
        &GenConfig {
            traces: 50,
            ..GenConfig::default()
        },
        &output,
    )
    .expect("first run writes");

    let error = write_output(&config(), &output).expect_err("second run refuses");
    assert!(matches!(error, GenError::OutputNotEmpty { .. }));

    output.force = true;
    output.batch_spans = 10_000;
    write_output(
        &GenConfig {
            traces: 5,
            ..GenConfig::default()
        },
        &output,
    )
    .expect("forced run writes");
    let names: Vec<String> = files(&out).into_iter().map(|(name, _)| name).collect();
    assert_eq!(
        names,
        vec![
            "batch-000001.json",
            MANIFEST_FILE,
            "notes.txt",
            tracelake_gen::JSONL_FILE
        ]
    );
}

#[test]
fn no_span_moves_a_whole_window_or_more() {
    let (in_order, _) = write(&config(), |_| {});
    let (shuffled, _) = write(&config(), |output| {
        output.out_of_order = true;
        output.shuffle_window = 50;
    });
    let in_order = batch_spans(&in_order.path().join("out"));
    let shuffled = batch_spans(&shuffled.path().join("out"));
    let position: HashMap<(String, String), usize> = in_order
        .iter()
        .enumerate()
        .map(|(index, span)| ((span.trace_id.clone(), span.span_id.clone()), index))
        .collect();
    let moved: Vec<usize> = shuffled
        .iter()
        .enumerate()
        .map(|(index, span)| {
            index.abs_diff(position[&(span.trace_id.clone(), span.span_id.clone())])
        })
        .collect();
    assert!(
        moved.iter().all(|distance| *distance < 50),
        "largest move {:?}",
        moved.iter().max()
    );
    assert!(moved.iter().any(|distance| *distance > 10));
}

#[test]
fn jsonl_holds_every_span_in_generation_order() {
    for out_of_order in [false, true] {
        let (dir, manifest) = write(&config(), |output| {
            output.out_of_order = out_of_order;
            output.late_rate = 0.2;
        });
        let text = std::fs::read_to_string(dir.path().join("out").join(tracelake_gen::JSONL_FILE))
            .expect("jsonl exists");
        let lines: Vec<tracelake_core::Span> = text
            .lines()
            .map(|line| serde_json::from_str(line).expect("line is a span"))
            .collect();
        let generated: Vec<_> = generate_all(&config())
            .into_iter()
            .flat_map(|trace| trace.trace.spans)
            .collect();
        assert_eq!(lines, generated);
        let info = manifest.jsonl.expect("jsonl listed");
        assert_eq!((info.spans, info.bytes), (lines.len(), text.len()));
        assert!(text.ends_with('\n') && !text.contains("\n\n"));
    }
}

#[test]
fn no_jsonl_skips_the_export() {
    let (dir, manifest) = write(&config(), |output| output.jsonl = false);
    assert!(manifest.jsonl.is_none());
    assert!(
        !dir.path()
            .join("out")
            .join(tracelake_gen::JSONL_FILE)
            .exists()
    );
}

#[test]
fn late_spans_go_to_late_files_and_nothing_is_lost() {
    let (dir, manifest) = write(&config(), |output| {
        output.late_rate = 0.3;
        output.batch_spans = 100;
    });
    let out = dir.path().join("out");
    let names: Vec<String> = files(&out).into_iter().map(|(name, _)| name).collect();
    let late_files = names
        .iter()
        .filter(|name| name.starts_with("late-"))
        .count();
    assert_eq!(late_files, manifest.late_batches.len());
    assert!(late_files > 0);
    let all = common::batch_spans(&out);
    let late = common::prefixed_spans(&out, "late-");
    assert_eq!(manifest.counts.late_spans, late.len());
    let share = late.len() as f64 / (all.len() + late.len()) as f64;
    assert!((0.25..0.35).contains(&share), "late share {share}");
    let every: Vec<_> = all.iter().chain(late.iter()).cloned().collect();
    let generated: Vec<_> = generate_all(&config())
        .into_iter()
        .flat_map(|trace| trace.trace.spans)
        .collect();
    assert_eq!(canonical_lines(&every), canonical_lines(&generated));
    for span in &late {
        assert!(tracelake_gen::is_late(42, 0.3, span));
    }
}

#[test]
fn the_same_spans_are_late_in_and_out_of_order() {
    let late_set = |out_of_order: bool| {
        let (dir, _) = write(&config(), |output| {
            output.late_rate = 0.3;
            output.out_of_order = out_of_order;
        });
        canonical_lines(&common::prefixed_spans(&dir.path().join("out"), "late-"))
    };
    assert_eq!(late_set(false), late_set(true));
}

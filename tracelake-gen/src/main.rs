//! `tracelake-gen`: writes synthetic `POST /v1/spans` batches. See `--help`.

use std::process::ExitCode;
use tracelake_gen::cli::{Command, parse_args, usage};
use tracelake_gen::{MANIFEST_FILE, Manifest, write_output};

const USAGE_ERROR: u8 = 2;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (config, output) = match parse_args(&args) {
        Ok(Command::Help) => {
            print!("{}", usage());
            return ExitCode::SUCCESS;
        }
        Ok(Command::Run(config, output)) => (config, output),
        Err(error) => {
            eprintln!("error: {error}\nrun with --help for the list of flags");
            return ExitCode::from(USAGE_ERROR);
        }
    };
    match write_output(&config, &output) {
        Ok(manifest) => {
            let groups = manifest.twins.len();
            let fail_missing = manifest
                .twins
                .iter()
                .filter(|twin| twin.requested_step_found == Some(false))
                .count();
            warn_missing(
                fail_missing,
                groups,
                manifest.config.twin_fail_step.as_deref(),
                "fails",
            );
            let retry_missing = manifest
                .twins
                .iter()
                .filter(|twin| twin.requested_retry_step_found == Some(false))
                .count();
            warn_missing(
                retry_missing,
                groups,
                manifest.config.twin_retry_step.as_deref(),
                "retries",
            );
            println!(
                "{}",
                summary(&manifest, &output.out_dir.display().to_string())
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn plural(count: usize, word: &str) -> String {
    if count == 1 {
        format!("{count} {word}")
    } else {
        format!("{count} {word}s")
    }
}

fn summary(manifest: &Manifest, dir: &str) -> String {
    let counts = &manifest.counts;
    let on_time = counts.spans - counts.late_spans;
    let mut text = format!(
        "wrote {}, {} to {dir} (failed traces: {}, twin groups: {}): {} in {}",
        plural(counts.traces, "trace"),
        plural(counts.spans, "span"),
        counts.failed_traces,
        manifest.twins.len(),
        plural(on_time, "span"),
        plural(manifest.batches.len(), "batch file"),
    );
    if !manifest.late_batches.is_empty() {
        let late = plural(manifest.late_batches.len(), "late batch file");
        text.push_str(&format!(
            ", {} held back in {late} to post after compaction",
            plural(counts.late_spans, "span")
        ));
    }
    text.push_str(&format!("; details in {MANIFEST_FILE}"));
    text
}

fn warn_missing(missing: usize, groups: usize, step: Option<&str>, action: &str) {
    if let (true, Some(step)) = (missing > 0, step) {
        let verb = if missing == 1 { "has" } else { "have" };
        eprintln!(
            "warning: {missing} of {groups} twin groups {verb} no step named {step:?}; the twin {action} at a seeded random step instead"
        );
    }
}

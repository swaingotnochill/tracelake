//! Runs the parts of the acceptance set, several runs at a time, prints
//! what happens, and keeps the report up to date.

use serde::Deserialize;
use std::collections::VecDeque;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::check::{Invariant, Violation};
use crate::cli::{Options, Part};
use crate::exec::{Lacks, RunOutcome, RunSettings, execute};
use crate::plan::{FAILPOINTS, PLAN_VERSION, Plan};
use crate::report::{
    RegressionNote, Report, RunRecord, describe_death, describe_violation, hex_seed,
};
use crate::rng::derive_seed;
use crate::scratch::ScratchDir;
use crate::server::{ServerEnv, ServerExe};

/// The seeds that failed before, checked in beside the crate. They are
/// compiled in, so the harness finds them wherever it is started from.
const REGRESSIONS_JSON: &str = include_str!("../regressions.json");

/// Streams of the command's seed that the run seeds of each part are
/// derived from; crash point `k` of [`FAILPOINTS`] uses
/// `STREAM_FAILPOINTS + k`.
const STREAM_RANDOM: u64 = 1;
const STREAM_COMPACTORS: u64 = 2;
const STREAM_ORPHANS: u64 = 3;
const STREAM_SELF_TEST: u64 = 4;
const STREAM_FAILPOINTS: u64 = 16;

/// The report files are rewritten at most this often while all goes well,
/// and at once when a run fails.
const REPORT_INTERVAL: Duration = Duration::from_secs(2);

/// Longest violation or note printed on the terminal.
const MAX_LINE_CHARS: usize = 320;

/// A status line is printed after this many finished runs.
const STATUS_EVERY_RUNS: u64 = 20;

/// One entry of `regressions.json`: a run that failed before a fix.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RegressionEntry {
    /// `random`, `failpoints`, `compactors`, or `orphans`.
    pub part: String,
    /// The run seed, `0x` hexadecimal or decimal.
    pub seed: String,
    /// Crash point name, for an entry of the failpoints part.
    #[serde(default)]
    pub failpoint: Option<String>,
    /// What was wrong.
    pub found: String,
    /// The commit that fixed it.
    pub fixed_by: String,
    /// Fingerprint of the plan the seed stood for when it failed
    /// (`Plan::fingerprint`; the report shows it for every failed run).
    /// Entries of the random and failpoints parts need it: a test compares
    /// it with the plan the seed gives today. For an entry of the
    /// compactors part it is the first note of the run instead, which says
    /// what the check does (`compactors::describe`).
    #[serde(default)]
    pub plan: Option<String>,
    /// The version of the generator of random plans the seed failed
    /// under (`crate::plan::PLAN_VERSION` at the time). An entry without
    /// it is of version 1. The seed is replayed with that version, so it
    /// stays the run that failed.
    #[serde(default = "first_plan_version")]
    pub plan_version: u32,
}

fn first_plan_version() -> u32 {
    1
}

/// One run to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunSpec {
    pub part: Part,
    /// Number of the run within its part, from 1.
    pub index: u64,
    pub seed: u64,
    /// Crash point name, for a run of the failpoints part.
    pub failpoint: Option<String>,
    pub regression: Option<RegressionNote>,
    /// The version of the generator its plan is built with, for a run of
    /// the random part.
    pub plan_version: u32,
}

/// Reads the checked-in regression seeds.
pub fn regressions() -> Result<Vec<RegressionEntry>, String> {
    serde_json::from_str(REGRESSIONS_JSON)
        .map_err(|error| format!("tracelake-chaos/regressions.json does not parse: {error}"))
}

fn parse_seed(text: &str) -> Option<u64> {
    match text.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16).ok(),
        None => text.parse().ok(),
    }
}

fn regression_spec(index: u64, entry: &RegressionEntry) -> Result<RunSpec, String> {
    let part = [
        Part::Random,
        Part::Failpoints,
        Part::Compactors,
        Part::Orphans,
        Part::SelfTest,
    ]
    .into_iter()
    .find(|part| part.name() == entry.part)
    .ok_or_else(|| format!("regressions.json: unknown part '{}'", entry.part))?;
    let seed = parse_seed(&entry.seed)
        .ok_or_else(|| format!("regressions.json: '{}' is not a seed", entry.seed))?;
    if part == Part::Failpoints
        && !FAILPOINTS
            .iter()
            .any(|(name, _)| Some(*name) == entry.failpoint.as_deref())
    {
        return Err(format!(
            "regressions.json: seed {} of the failpoints part needs a known crash point",
            entry.seed
        ));
    }
    Ok(RunSpec {
        part,
        index,
        seed,
        failpoint: entry.failpoint.clone().filter(|_| part == Part::Failpoints),
        regression: Some(RegressionNote {
            found: entry.found.clone(),
            fixed_by: entry.fixed_by.clone(),
        }),
        plan_version: entry.plan_version,
    })
}

/// Every run the options ask for, in the order they are started. The seed
/// of run `index` of a part depends only on the command's seed, the part,
/// and the index, so more runs never change the earlier ones.
pub fn run_specs(
    options: &Options,
    seed: u64,
    regressions: &[RegressionEntry],
) -> Result<Vec<RunSpec>, String> {
    if let (Some(run_seed), [part]) = (options.run_seed, &options.parts[..]) {
        if *part == Part::Regressions {
            return recorded_spec(run_seed, regressions).map(|spec| vec![spec]);
        }
        return Ok(vec![RunSpec {
            part: *part,
            index: 1,
            seed: run_seed,
            failpoint: options
                .failpoint
                .clone()
                .filter(|_| *part == Part::Failpoints),
            regression: None,
            plan_version: PLAN_VERSION,
        }]);
    }
    let mut specs = Vec::new();
    for part in &options.parts {
        match part {
            Part::Regressions => {
                for (index, entry) in regressions.iter().enumerate() {
                    specs.push(regression_spec(index as u64 + 1, entry)?);
                }
            }
            Part::Random => specs.extend(seeded(*part, seed, STREAM_RANDOM, options.runs)),
            Part::Failpoints => specs.extend(failpoint_specs(options, seed)),
            Part::Compactors => {
                specs.extend(seeded(
                    *part,
                    seed,
                    STREAM_COMPACTORS,
                    options.compactor_runs,
                ));
            }
            Part::Orphans => specs.extend(seeded(*part, seed, STREAM_ORPHANS, options.orphan_runs)),
            Part::SelfTest => {
                // One run per case; a run's seed names its case.
                let cases = crate::selftest::CASES.len();
                for mut spec in seeded(*part, seed, STREAM_SELF_TEST, cases as u64) {
                    spec.seed = crate::selftest::seed_for_case(spec.seed, spec.index as usize - 1);
                    specs.push(spec);
                }
            }
        }
    }
    Ok(specs)
}

/// The run of the regression seed `run_seed`, exactly as it was recorded.
fn recorded_spec(run_seed: u64, regressions: &[RegressionEntry]) -> Result<RunSpec, String> {
    let position = regressions
        .iter()
        .position(|entry| parse_seed(&entry.seed) == Some(run_seed))
        .ok_or_else(|| {
            format!(
                "{} is not a seed in tracelake-chaos/regressions.json",
                hex_seed(run_seed)
            )
        })?;
    regression_spec(position as u64 + 1, &regressions[position])
}

/// Runs 1 to `count` of a part, each with the seed derived for its index.
fn seeded(part: Part, seed: u64, stream: u64, count: u64) -> impl Iterator<Item = RunSpec> {
    (1..=count).map(move |index| RunSpec {
        part,
        index,
        seed: derive_seed(seed, stream, index),
        failpoint: None,
        regression: None,
        plan_version: PLAN_VERSION,
    })
}

/// The runs of the failpoints part: `--failpoint-runs` at each crash point,
/// or at the one `--failpoint` names.
fn failpoint_specs(options: &Options, seed: u64) -> Vec<RunSpec> {
    let mut specs = Vec::new();
    for (position, (name, _)) in FAILPOINTS.iter().enumerate() {
        if options
            .failpoint
            .as_deref()
            .is_some_and(|only| only != *name)
        {
            continue;
        }
        let stream = STREAM_FAILPOINTS + position as u64;
        for mut spec in seeded(Part::Failpoints, seed, stream, options.failpoint_runs) {
            spec.failpoint = Some((*name).to_string());
            specs.push(spec);
        }
    }
    specs
}

/// The command that runs exactly one run again. It names the part, the
/// crash point, and the run seed, plus the options that change what a run
/// does; `plan_of` rebuilds the same plan from them.
pub fn repro_command(spec: &RunSpec, lacks: Lacks, server_bin: Option<&PathBuf>) -> String {
    // A regression seed is replayed as it was recorded, which the
    // regressions part does by looking it up.
    let part = match spec.regression {
        Some(_) => Part::Regressions.name(),
        None => spec.part.name(),
    };
    let mut command = format!("cargo run -p tracelake-chaos -- --only {part}");
    if let (Some(failpoint), None) = (&spec.failpoint, &spec.regression) {
        command.push_str(&format!(" --failpoint {failpoint}"));
    }
    command.push_str(&format!(" --run-seed {}", hex_seed(spec.seed)));
    let lacking: Vec<&str> = [
        (lacks.orphan_cleaner, "orphan-cleaner"),
        (lacks.unreadable_spans, "unreadable-spans"),
        (lacks.full_retention, "full-retention"),
        (lacks.abandon_safety, "abandon-safety"),
    ]
    .iter()
    .filter(|(lacks, _)| *lacks)
    .map(|(_, name)| *name)
    .collect();
    if !lacking.is_empty() {
        command.push_str(&format!(" --server-lacks {}", lacking.join(",")));
    }
    if let Some(server_bin) = server_bin {
        command.push_str(&format!(" --server-bin {}", server_bin.display()));
    }
    command
}

/// The plan of a run of the random or failpoints part.
pub fn plan_of(spec: &RunSpec) -> Option<Plan> {
    match (spec.part, &spec.failpoint) {
        (Part::Random, _) => Some(Plan::random_of_version(spec.seed, spec.plan_version)),
        (Part::Failpoints, Some(name)) => Plan::failpoint(name, spec.seed),
        _ => None,
    }
}

/// What every run of a command shares.
struct Context {
    exe: ServerExe,
    work_root: PathBuf,
    keep_work: bool,
    lacks: Lacks,
    server_bin: Option<PathBuf>,
}

/// What one run produced, before it becomes a report record.
struct Finished {
    outcome: RunOutcome,
    env: Option<ServerEnv>,
    steps: usize,
    plan: Option<String>,
    failpoint: Option<String>,
    notes: Vec<String>,
}

async fn run_one(spec: &RunSpec, context: &Context) -> RunRecord {
    let started = Instant::now();
    let mut dir = ScratchDir::create(&context.work_root, &work_dir_name(spec));
    let finished = match &dir {
        Ok(dir) => {
            let settings = RunSettings {
                exe: context.exe.clone(),
                work_dir: dir.path().to_path_buf(),
                lacks: context.lacks,
                sabotage: None,
            };
            run_part(spec, &settings).await
        }
        Err(error) => harness_failure(format!("the work directory could not be created: {error}")),
    };
    let mut finished = finished;
    if finished.outcome.passed()
        && finished.outcome.stats.spans_verified == 0
        && spec.part != Part::SelfTest
    {
        // A run that compared nothing has shown nothing, whatever it did.
        finished.outcome.violations.push(Violation::general(
            Invariant::Harness,
            "the run ended without a broken invariant, but also without having fetched and compared a single span, so it cannot count as passed".to_string(),
        ));
    }
    let mut kept = None;
    if let Ok(dir) = &mut dir
        && (!finished.outcome.passed() || context.keep_work)
    {
        dir.keep();
        kept = Some(dir.path().to_path_buf());
    }
    record(spec, context, finished, started.elapsed(), kept)
}

/// The name of a run's work directory under the work root.
fn work_dir_name(spec: &RunSpec) -> String {
    match &spec.failpoint {
        Some(failpoint) => format!("{}-{failpoint}-{}", spec.part.name(), hex_seed(spec.seed)),
        None => format!("{}-{}", spec.part.name(), hex_seed(spec.seed)),
    }
}

/// The report record of a run.
fn record(
    spec: &RunSpec,
    context: &Context,
    finished: Finished,
    duration: Duration,
    kept: Option<PathBuf>,
) -> RunRecord {
    RunRecord {
        part: spec.part.name().to_string(),
        index: spec.index,
        seed: hex_seed(spec.seed),
        failpoint: finished.failpoint,
        regression: spec.regression.clone(),
        passed: finished.outcome.passed(),
        duration_ms: duration.as_millis() as u64,
        env: finished.env,
        steps: finished.steps,
        plan: finished.plan,
        deaths: finished.outcome.deaths,
        stats: finished.outcome.stats,
        violations: finished.outcome.violations,
        notes: finished.notes,
        repro: repro_command(spec, context.lacks, context.server_bin.as_ref()),
        work_dir: kept.as_ref().map(|path| path.display().to_string()),
        // A two-compactor check has the logs of its two processes instead.
        server_log: kept
            .map(|path| path.join("server.log"))
            .filter(|log| log.exists())
            .map(|log| log.display().to_string()),
    }
}

/// Runs one run in a task of its own, so that a panic inside the harness
/// ends that run only, and as a failed run: a run that disappears would
/// leave a report that looks better than what happened.
async fn guarded<F>(spec: &RunSpec, context: &Context, run: F) -> RunRecord
where
    F: Future<Output = RunRecord> + Send + 'static,
{
    let started = Instant::now();
    match tokio::spawn(run).await {
        Ok(record) => record,
        Err(error) => {
            let reason = match error.try_into_panic() {
                Ok(panic) => panic
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_string()))
                    .unwrap_or_else(|| "a panic without a message".to_string()),
                Err(error) => error.to_string(),
            };
            let failure = harness_failure(format!(
                "the harness itself failed during this run, which says nothing good or bad about the server: {reason}. What the run had done until then (deaths, checks) is not in this record; it is in events.log in the work directory, which was kept"
            ));
            // The panic left the run's directory in place.
            let kept = context.work_root.join(work_dir_name(spec));
            let kept = kept.exists().then_some(kept);
            record(spec, context, failure, started.elapsed(), kept)
        }
    }
}

fn harness_failure(detail: String) -> Finished {
    Finished {
        outcome: RunOutcome {
            violations: vec![Violation::general(Invariant::Harness, detail)],
            ..RunOutcome::default()
        },
        env: None,
        steps: 0,
        plan: None,
        failpoint: None,
        notes: Vec::new(),
    }
}

async fn run_part(spec: &RunSpec, settings: &RunSettings) -> Finished {
    match spec.part {
        Part::Random | Part::Failpoints => {
            let Some(plan) = plan_of(spec) else {
                return harness_failure(
                    "a crash-point run without a known crash point".to_string(),
                );
            };
            Finished {
                outcome: execute(&plan, settings).await,
                steps: plan.steps.len(),
                plan: Some(plan.fingerprint()),
                failpoint: plan.mode.failpoint_spec(),
                env: Some(plan.env),
                notes: Vec::new(),
            }
        }
        Part::Compactors => {
            let (outcome, notes) = crate::compactors::run(spec.seed, settings).await;
            without_plan(outcome, notes, 0)
        }
        Part::Orphans => {
            let (outcome, notes) = crate::orphans::run(spec.seed, settings).await;
            without_plan(outcome, notes, 0)
        }
        Part::SelfTest => {
            let (outcome, notes, steps) = crate::selftest::run(spec.seed, settings).await;
            without_plan(outcome, notes, steps)
        }
        Part::Regressions => {
            harness_failure("a regression entry without a part of its own".to_string())
        }
    }
}

/// The result of a run that follows no seeded plan.
fn without_plan(outcome: RunOutcome, notes: Vec<String>, steps: usize) -> Finished {
    Finished {
        outcome,
        env: None,
        steps,
        plan: None,
        failpoint: None,
        notes,
    }
}

/// A seed for a command that was given none.
fn fresh_seed() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos() as u64);
    derive_seed(nanos, u64::from(std::process::id()), 0)
}

/// A count with its noun: "1 run", "2 runs".
fn count(number: u64, noun: &str) -> String {
    if number == 1 {
        format!("1 {noun}")
    } else {
        format!("{number} {noun}s")
    }
}

/// Text cut to what fits a terminal line or two; the report has it whole.
fn shortened(text: &str) -> String {
    if text.chars().count() <= MAX_LINE_CHARS {
        return text.to_string();
    }
    let cut: String = text.chars().take(MAX_LINE_CHARS).collect();
    format!("{cut}... (whole text in the report)")
}

fn clock(elapsed: Duration) -> String {
    let seconds = elapsed.as_secs();
    format!("{:>2}:{:02}", seconds / 60, seconds % 60)
}

/// Prints the line of one finished run.
fn print_run(run: &RunRecord, elapsed: Duration, color: bool) {
    let verdict = match (run.passed, color) {
        (true, true) => "\x1b[32mPASS\x1b[0m",
        (true, false) => "PASS",
        (false, true) => "\x1b[31mFAIL\x1b[0m",
        (false, false) => "FAIL",
    };
    let what = match (&run.failpoint, &run.regression) {
        (Some(failpoint), _) => format!("{} {failpoint}", run.part),
        (None, Some(_)) => format!("{} (regression)", run.part),
        (None, None) => run.part.clone(),
    };
    let mut happened: Vec<String> = run.deaths.iter().map(describe_death).collect();
    happened.extend(run.notes.iter().map(|note| shortened(note)));
    println!(
        "[{}] {verdict} {what} #{} seed {} | {} | {} traces and {} spans verified in {} checks | {:.1} s",
        clock(elapsed),
        run.index,
        run.seed,
        if happened.is_empty() {
            "no death".to_string()
        } else {
            happened.join("; ")
        },
        run.stats.traces_verified,
        run.stats.spans_verified,
        run.stats.verifications,
        run.duration_ms as f64 / 1000.0
    );
    if !run.passed {
        for violation in &run.violations {
            println!(
                "        broken: {}",
                shortened(&describe_violation(violation))
            );
        }
        println!("        reproduce: {}", run.repro);
        if let Some(work_dir) = &run.work_dir {
            println!("        kept: {work_dir}");
        }
    }
}

fn print_status(report: &Report, elapsed: Duration) {
    let totals = &report.totals;
    let left = report.planned_runs.saturating_sub(totals.runs);
    let remaining = if totals.runs == 0 {
        String::new()
    } else {
        let per_run = elapsed.as_secs_f64() / totals.runs as f64;
        format!(
            ", about {} left",
            clock(Duration::from_secs_f64(per_run * left as f64)).trim()
        )
    };
    println!(
        "[{}] == {} of {} runs done: {} passed, {} failed; {} kill -9, {} crash points hit, {} restarts, {} spans verified{remaining}",
        clock(elapsed),
        totals.runs,
        report.planned_runs,
        totals.passed,
        totals.failed,
        totals.kills_by_harness,
        totals.crash_points_hit,
        totals.restarts,
        totals.spans_verified
    );
}

/// Runs what the options ask for. Returns whether every run passed, or why
/// the command could not run at all.
pub async fn run(options: Options, command: String) -> Result<bool, String> {
    let seed = options.seed.unwrap_or_else(fresh_seed);
    let specs = run_specs(&options, seed, &regressions()?)?;
    if options.print_plan {
        let plan = specs
            .first()
            .and_then(plan_of)
            .ok_or("--print-plan: only runs of the random and failpoints parts have a plan")?;
        println!("{}", plan.to_json());
        return Ok(true);
    }
    if specs.is_empty() {
        return Err("nothing to run: the options select no run".to_string());
    }

    let out_dir = options.out_dir();
    let work_root = options.work_dir.clone().unwrap_or_else(|| {
        std::env::temp_dir().join(format!("tracelake-chaos-{}", std::process::id()))
    });
    std::fs::create_dir_all(&work_root)
        .map_err(|error| format!("work directory {}: {error}", work_root.display()))?;
    println!(
        "tracelake-chaos: seed {} ({seed}), {}, {} at a time",
        hex_seed(seed),
        count(specs.len() as u64, "run"),
        options.jobs
    );
    println!(
        "report: {}/report.md and report.json; work directory: {}",
        out_dir.display(),
        work_root.display()
    );
    let passed = run_all(specs, seed, &options, command, &work_root).await?;
    // Only directories of failed (or kept) runs are left in the work root;
    // an empty root is removed.
    let _ = std::fs::remove_dir(&work_root);
    Ok(passed)
}

/// Runs every spec, keeps the report up to date, and prints the verdict.
async fn run_all(
    specs: Vec<RunSpec>,
    seed: u64,
    options: &Options,
    command: String,
    work_root: &std::path::Path,
) -> Result<bool, String> {
    let out_dir = options.out_dir();
    let context = Context {
        exe: match &options.server_bin {
            Some(path) => ServerExe::External(path.clone()),
            None => ServerExe::this_binary(),
        },
        work_root: work_root.to_path_buf(),
        keep_work: options.keep_work,
        lacks: options.lacks,
        server_bin: options.server_bin.clone(),
    };
    let mut report = Report::new(command, seed, specs.len() as u64, options.lacks);
    let finished = start_workers(specs, context, options.jobs);
    collect(finished, &mut report, &out_dir).await?;
    println!(
        "{}: {} of {} planned runs done, {} failed; report: {}",
        report.verdict.word(),
        report.totals.runs,
        report.planned_runs,
        report.totals.failed,
        out_dir.join(crate::report::REPORT_MD).display()
    );
    Ok(report.passed())
}

/// Starts `jobs` workers that take runs from the front of the list until
/// it is empty. Returns the channel their finished runs arrive on; it
/// closes when the last worker is done.
fn start_workers(
    specs: Vec<RunSpec>,
    context: Context,
    jobs: usize,
) -> tokio::sync::mpsc::UnboundedReceiver<RunRecord> {
    let queue = Arc::new(Mutex::new(VecDeque::from(specs)));
    let context = Arc::new(context);
    let (done, finished) = tokio::sync::mpsc::unbounded_channel();
    for _ in 0..jobs {
        let (queue, context, done) = (Arc::clone(&queue), Arc::clone(&context), done.clone());
        tokio::spawn(async move {
            loop {
                let next = queue.lock().ok().and_then(|mut queue| queue.pop_front());
                let Some(spec) = next else {
                    break;
                };
                let (task_spec, task_context) = (spec.clone(), Arc::clone(&context));
                let run = async move { run_one(&task_spec, &task_context).await };
                if done.send(guarded(&spec, &context, run).await).is_err() {
                    break;
                }
            }
        });
    }
    finished
}

/// Prints every finished run, adds it to the report, and keeps the report
/// files up to date until the last run is in.
async fn collect(
    mut finished: tokio::sync::mpsc::UnboundedReceiver<RunRecord>,
    report: &mut Report,
    out_dir: &std::path::Path,
) -> Result<(), String> {
    let write_error = |error: std::io::Error| format!("report in {}: {error}", out_dir.display());
    report.write(out_dir).map_err(write_error)?;
    let started = Instant::now();
    let color = std::io::stdout().is_terminal();
    let mut last_write = Instant::now();
    while let Some(run) = finished.recv().await {
        print_run(&run, started.elapsed(), color);
        let failed = !run.passed;
        report.add(run);
        if report.totals.runs.is_multiple_of(STATUS_EVERY_RUNS) {
            print_status(report, started.elapsed());
        }
        if failed || last_write.elapsed() >= REPORT_INTERVAL {
            // A report that cannot be written must not stop the runs; the
            // final write below reports the error.
            let _ = report.write(out_dir);
            last_write = Instant::now();
        }
    }
    report.finish();
    report.write(out_dir).map_err(write_error)?;
    if !report.totals.runs.is_multiple_of(STATUS_EVERY_RUNS) {
        print_status(report, started.elapsed());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{Command, parse_args};

    fn options(args: &[&str]) -> Options {
        let args: Vec<String> = args.iter().map(|arg| (*arg).to_string()).collect();
        match parse_args(&args) {
            Ok(Command::Run(options)) => options,
            other => panic!("expected a run: {other:?}"),
        }
    }

    fn context() -> Context {
        Context {
            exe: ServerExe::External(PathBuf::from("/nonexistent")),
            work_root: std::env::temp_dir(),
            keep_work: false,
            lacks: Lacks::default(),
            server_bin: None,
        }
    }

    async fn a_run_that_panics() -> RunRecord {
        panic!("index out of bounds in the harness")
    }

    #[tokio::test]
    async fn a_run_that_panics_inside_the_harness_is_a_failed_run_with_its_reproduction() {
        let spec = RunSpec {
            part: Part::Random,
            index: 3,
            seed: 0x51,
            failpoint: None,
            regression: None,
            plan_version: PLAN_VERSION,
        };
        let record = guarded(&spec, &context(), a_run_that_panics()).await;
        assert!(!record.passed);
        assert_eq!((record.part.as_str(), record.index), ("random", 3));
        assert_eq!(record.violations.len(), 1);
        assert_eq!(record.violations[0].invariant, Invariant::Harness);
        assert!(
            record.violations[0]
                .detail
                .contains("index out of bounds in the harness")
        );
        assert!(record.repro.contains("--run-seed 0x0000000000000051"));

        // The report of such a command is a failure, not a shorter pass.
        let mut report = Report::new("cmd".to_string(), 1, 1, Lacks::default());
        report.add(record);
        report.finish();
        assert!(!report.passed());
        assert_eq!(report.verdict, crate::report::Verdict::Fail);
    }

    #[tokio::test]
    async fn a_command_that_selects_no_run_is_refused() {
        let nothing = options(&["--only", "random", "--runs", "0"]);
        let refused = run(nothing, "cmd".to_string()).await;
        assert_eq!(
            refused,
            Err("nothing to run: the options select no run".to_string())
        );
    }

    /// A regression seed is only worth re-running while it still stands
    /// for the run that failed. This fails when a change to the plan
    /// generator has turned a recorded seed into another run: then either
    /// undo the change, or confirm on a server from before the fix that
    /// the seed's new plan fails too, and record the new fingerprint.
    #[test]
    fn the_checked_in_regressions_still_rebuild_the_plans_they_were_recorded_with() {
        let entries = regressions().expect("regressions.json parses");
        for (index, entry) in entries.iter().enumerate() {
            let spec = regression_spec(index as u64 + 1, entry).expect("a runnable entry");
            if let Some(plan) = plan_of(&spec) {
                assert_eq!(
                    Some(plan.fingerprint()),
                    entry.plan,
                    "the plan of regression seed {} ({}) is not the one it was recorded with",
                    entry.seed,
                    entry.part
                );
            } else if spec.part == Part::Compactors {
                // A two-compactor check has no plan; what it does is
                // recorded in words.
                assert_eq!(
                    Some(crate::compactors::describe(spec.seed)),
                    entry.plan,
                    "the two-compactor check of regression seed {} is not the one it was recorded with",
                    entry.seed
                );
            }
        }
    }

    #[test]
    fn the_default_command_plans_the_whole_acceptance_set() {
        let specs =
            run_specs(&options(&["--runs", "1000", "--seed", "42"]), 42, &[]).expect("specs");
        let count = |part: Part| specs.iter().filter(|spec| spec.part == part).count();
        assert_eq!(count(Part::Random), 1000);
        assert_eq!(count(Part::Failpoints), 200);
        for (name, _) in FAILPOINTS {
            let runs = specs
                .iter()
                .filter(|spec| spec.failpoint.as_deref() == Some(name))
                .count();
            assert_eq!(runs, 50, "{name}");
        }
        assert!(count(Part::Compactors) > 0 && count(Part::Orphans) > 0);
    }

    #[test]
    fn run_seeds_depend_only_on_the_command_seed_the_part_and_the_index() {
        let few = run_specs(&options(&["--runs", "5", "--seed", "42"]), 42, &[]).expect("specs");
        let many = run_specs(&options(&["--runs", "50", "--seed", "42"]), 42, &[]).expect("specs");
        let seeds = |specs: &[RunSpec], part: Part| -> Vec<u64> {
            specs
                .iter()
                .filter(|spec| spec.part == part)
                .map(|spec| spec.seed)
                .collect()
        };
        assert_eq!(
            seeds(&few, Part::Random)[..],
            seeds(&many, Part::Random)[..5]
        );
        assert_eq!(
            seeds(&few, Part::Failpoints),
            seeds(&many, Part::Failpoints)
        );
        let other = run_specs(&options(&["--runs", "5", "--seed", "43"]), 43, &[]).expect("specs");
        assert_ne!(seeds(&few, Part::Random), seeds(&other, Part::Random));
        let mut all: Vec<u64> = many.iter().map(|spec| spec.seed).collect();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), many.len(), "no two runs share a seed");
    }

    /// The promise of the report: the reproduction command of a run, parsed
    /// like any command line, rebuilds exactly the plan that run executed.
    #[test]
    fn the_reproduction_command_rebuilds_exactly_the_same_plan() {
        let specs = run_specs(
            &options(&["--runs", "20", "--failpoint-runs", "3", "--seed", "7"]),
            7,
            &[],
        )
        .expect("specs");
        let mut checked = 0;
        for spec in specs.iter().filter(|spec| plan_of(spec).is_some()) {
            let command = repro_command(spec, Lacks::default(), None);
            let arguments: Vec<&str> = command
                .strip_prefix("cargo run -p tracelake-chaos -- ")
                .expect("a cargo command")
                .split(' ')
                .collect();
            let replay = run_specs(&options(&arguments), 999, &[]).expect("replay specs");
            assert_eq!(replay.len(), 1);
            let original = plan_of(spec).expect("plan").to_json();
            let rebuilt = plan_of(&replay[0]).expect("plan").to_json();
            assert_eq!(original, rebuilt, "{command}");
            checked += 1;
        }
        assert_eq!(checked, 20 + 3 * FAILPOINTS.len());
    }

    #[test]
    fn the_reproduction_command_carries_the_options_that_change_a_run() {
        let spec = RunSpec {
            part: Part::Failpoints,
            index: 4,
            seed: 0x2a,
            failpoint: Some("before_hot_key_delete".to_string()),
            regression: None,
            plan_version: PLAN_VERSION,
        };
        let lacks = Lacks {
            full_retention: true,
            ..Lacks::default()
        };
        assert_eq!(
            repro_command(&spec, lacks, Some(&PathBuf::from("/bin/server"))),
            "cargo run -p tracelake-chaos -- --only failpoints --failpoint before_hot_key_delete --run-seed 0x000000000000002a --server-lacks full-retention --server-bin /bin/server"
        );
        let replayed = options(&[
            "--only",
            "failpoints",
            "--failpoint",
            "before_hot_key_delete",
            "--run-seed",
            "0x000000000000002a",
            "--server-lacks",
            "full-retention",
        ]);
        assert_eq!(replayed.lacks, lacks);
    }

    #[test]
    fn regression_entries_become_runs_of_their_own_part() {
        let entries = vec![
            RegressionEntry {
                part: "random".to_string(),
                seed: "0x10".to_string(),
                failpoint: None,
                found: "lost span".to_string(),
                fixed_by: "abc".to_string(),
                plan: None,
                plan_version: 1,
            },
            RegressionEntry {
                part: "failpoints".to_string(),
                seed: "17".to_string(),
                failpoint: Some("after_segment_create".to_string()),
                found: "orphan".to_string(),
                fixed_by: "def".to_string(),
                plan: None,
                plan_version: PLAN_VERSION,
            },
        ];
        let specs = run_specs(&options(&["--only", "regressions"]), 1, &entries).expect("specs");
        assert_eq!(specs.len(), 2);
        assert_eq!((specs[0].part, specs[0].seed), (Part::Random, 16));
        assert_eq!(specs[1].failpoint.as_deref(), Some("after_segment_create"));
        assert!(specs.iter().all(|spec| spec.regression.is_some()));

        // A recorded seed is replayed through the regressions part, with
        // the plan version it was recorded under.
        assert_eq!(
            repro_command(&specs[0], Lacks::default(), None),
            "cargo run -p tracelake-chaos -- --only regressions --run-seed 0x0000000000000010"
        );
        let alone = options(&["--only", "regressions", "--run-seed", "0x10"]);
        let replayed = run_specs(&alone, 99, &entries).expect("the entry");
        assert_eq!(replayed, vec![specs[0].clone()]);
        assert_eq!(replayed[0].plan_version, 1);
        let unknown = options(&["--only", "regressions", "--run-seed", "0x99"]);
        assert!(run_specs(&unknown, 99, &entries).is_err());

        let mut broken = entries;
        broken[1].failpoint = None;
        assert!(run_specs(&options(&["--only", "regressions"]), 1, &broken).is_err());
    }
}

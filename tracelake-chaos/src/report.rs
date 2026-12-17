//! The report: `report.json` holds everything about every run, and
//! `report.md` is the same rendered for reading. Both are rewritten while
//! the harness runs, each through a temporary file and a rename, so a
//! harness that is interrupted leaves the report of the runs it finished.

use chrono::{SecondsFormat, Utc};
use serde::Serialize;
use std::fmt::Write;
use std::path::Path;

use crate::check::{Invariant, Violation};
use crate::exec::{Death, Lacks, RunStats};
use crate::server::ServerEnv;

/// File names of the report inside the output directory.
pub const REPORT_JSON: &str = "report.json";
pub const REPORT_MD: &str = "report.md";

/// Why a run is a re-run of a seed that failed before.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RegressionNote {
    /// What was wrong when the seed was found.
    pub found: String,
    /// The commit that fixed it.
    pub fixed_by: String,
}

/// Everything about one run.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RunRecord {
    /// `random`, `failpoints`, `compactors`, or `orphans`.
    pub part: String,
    /// Number of the run within its part, from 1.
    pub index: u64,
    /// The run's own seed, `0x` hexadecimal.
    pub seed: String,
    /// The crash point armed for the run, as `<name>:<n>`.
    pub failpoint: Option<String>,
    /// Set when the run re-runs a seed from `regressions.json`.
    pub regression: Option<RegressionNote>,
    pub passed: bool,
    pub duration_ms: u64,
    /// The environment variables the plan set for its server.
    pub env: Option<ServerEnv>,
    /// Steps of the plan.
    pub steps: usize,
    /// Fingerprint of the plan (`Plan::fingerprint`), for runs that have
    /// one. An entry of `regressions.json` records it.
    pub plan: Option<String>,
    /// Every death of the server: what was killed when.
    pub deaths: Vec<Death>,
    pub stats: RunStats,
    pub violations: Vec<Violation>,
    /// What a two-compactor or orphan check observed, in words.
    pub notes: Vec<String>,
    /// The command that runs exactly this run again.
    pub repro: String,
    /// Kept for a failed run: its data directory, plan, and event log.
    pub work_dir: Option<String>,
    pub server_log: Option<String>,
}

/// One row of the summary table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SummaryRow {
    pub part: String,
    /// Crash point name for the rows of the failpoints part.
    pub failpoint: Option<String>,
    pub runs: u64,
    pub passed: u64,
    pub failed: u64,
}

/// Sums over every run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Totals {
    pub runs: u64,
    pub passed: u64,
    pub failed: u64,
    /// Deaths of a server: kills by the harness plus crash points.
    pub deaths: u64,
    pub kills_by_harness: u64,
    pub crash_points_hit: u64,
    pub restarts: u64,
    pub in_doubt_requests: u64,
    pub in_doubt_took_effect: u64,
    pub in_doubt_had_no_effect: u64,
    pub requests: u64,
    pub verifications: u64,
    pub traces_verified: u64,
    pub spans_verified: u64,
    /// Runs that passed although they fetched and compared no span at all.
    pub passed_without_spans: u64,
    /// Answers 503 the servers gave after they were ready, each of which
    /// was retried: to reads, to writes and deletes, to compactions, and
    /// to retention runs.
    pub retried_503_reads: u64,
    pub retried_503_writes: u64,
    pub retried_503_compactions: u64,
    pub retried_503_retentions: u64,
    /// Where the kills by the harness landed (see `RunStats`).
    pub kills_at_start_up: u64,
    pub kills_idle: u64,
    pub kills_in_compaction: u64,
    pub kills_after_answer: u64,
    pub kills_in_flight_with_effect: u64,
    pub kills_in_flight_without_effect: u64,
    pub kills_with_compaction_under_way: u64,
    pub kills_cutting_a_pass: u64,
    /// The fewest spans a passed run compared (self-test runs aside), and
    /// how many passed runs compared fewer than [`FEW_SPANS`].
    pub fewest_spans_verified: Option<u64>,
    pub passed_with_few_spans: u64,
    /// Checks inside runs that could not be decided and were left out.
    pub undecided_checks: u64,
}

/// A passed run that compared fewer spans than this is counted in the
/// report: it passed, but it showed little.
pub const FEW_SPANS: u64 = 10;

/// What a report says about its command as a whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Verdict {
    /// Runs are still to come, or the harness was stopped before its end.
    Running,
    /// Every planned run was done, and every one passed.
    Pass,
    /// At least one run failed.
    Fail,
    /// The command ended without a failed run, but it did not do every run
    /// it had planned, or it had planned none: nothing is known about the
    /// runs that are missing, so this is not a pass.
    Incomplete,
}

impl Verdict {
    /// The word the last line of the harness and the report use.
    pub fn word(self) -> &'static str {
        match self {
            Verdict::Running => "RUNNING",
            Verdict::Pass => "PASS",
            Verdict::Fail => "FAIL",
            Verdict::Incomplete => "INCOMPLETE",
        }
    }
}

/// The whole report.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Report {
    /// The command line the report belongs to.
    pub command: String,
    /// The command's seed, `0x` hexadecimal.
    pub seed: String,
    pub started_at: String,
    pub updated_at: String,
    /// False while runs are still to come.
    pub finished: bool,
    /// Runs the command set out to do.
    pub planned_runs: u64,
    pub verdict: Verdict,
    /// Steps and checks switched off because the server under test lacks
    /// something (`--server-lacks`).
    pub lacks: Lacks,
    pub totals: Totals,
    pub summary: Vec<SummaryRow>,
    pub runs: Vec<RunRecord>,
}

impl Report {
    /// An empty report for a command that is starting.
    pub fn new(command: String, seed: u64, planned_runs: u64, lacks: Lacks) -> Self {
        let now = timestamp();
        Self {
            command,
            seed: hex_seed(seed),
            started_at: now.clone(),
            updated_at: now,
            finished: false,
            planned_runs,
            verdict: Verdict::Running,
            lacks,
            totals: Totals::default(),
            summary: Vec::new(),
            runs: Vec::new(),
        }
    }

    /// Adds a finished run and brings the sums up to date.
    pub fn add(&mut self, run: RunRecord) {
        self.runs.push(run);
        self.runs.sort_by_key(run_order);
        self.totals = totals(&self.runs);
        self.summary = summary(&self.runs);
        self.verdict = self.judge();
        self.updated_at = timestamp();
    }

    /// Marks the command as done.
    pub fn finish(&mut self) {
        self.finished = true;
        self.verdict = self.judge();
        self.updated_at = timestamp();
    }

    fn judge(&self) -> Verdict {
        if self.totals.failed > 0 {
            Verdict::Fail
        } else if !self.finished {
            Verdict::Running
        } else if self.planned_runs == 0 || self.totals.runs != self.planned_runs {
            Verdict::Incomplete
        } else {
            Verdict::Pass
        }
    }

    /// Whether the command is done, did every run it planned, and every
    /// run passed. Nothing less is a pass.
    pub fn passed(&self) -> bool {
        self.verdict == Verdict::Pass
    }

    /// Writes `report.json` and `report.md` into `out_dir`.
    pub fn write(&self, out_dir: &Path) -> std::io::Result<()> {
        std::fs::create_dir_all(out_dir)?;
        let json = serde_json::to_string_pretty(self).map_err(std::io::Error::other)?;
        replace_file(&out_dir.join(REPORT_JSON), json.as_bytes())?;
        replace_file(&out_dir.join(REPORT_MD), self.markdown().as_bytes())
    }
}

/// A seed as the report and the reproduction commands write it.
pub fn hex_seed(seed: u64) -> String {
    format!("{seed:#018x}")
}

fn timestamp() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// Writes a file through a temporary file and a rename, so a reader never
/// sees half of it.
fn replace_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".tmp");
    std::fs::write(&temporary, bytes)?;
    std::fs::rename(&temporary, path)
}

/// Position of a part in the report.
fn part_order(part: &str) -> usize {
    ["random", "failpoints", "compactors", "orphans", "selftest"]
        .iter()
        .position(|known| *known == part)
        .unwrap_or(usize::MAX)
}

/// Regression re-runs first, then the parts in their order, the crash
/// points by name, the runs by index.
fn run_order(run: &RunRecord) -> (bool, usize, Option<String>, u64) {
    (
        run.regression.is_none(),
        part_order(&run.part),
        failpoint_name(run),
        run.index,
    )
}

fn failpoint_name(run: &RunRecord) -> Option<String> {
    run.failpoint
        .as_ref()
        .map(|spec| spec.split(':').next().unwrap_or(spec).to_string())
}

fn totals(runs: &[RunRecord]) -> Totals {
    let mut totals = Totals::default();
    for run in runs {
        totals.runs += 1;
        totals.passed += u64::from(run.passed);
        totals.failed += u64::from(!run.passed);
        totals.deaths += run.deaths.len() as u64;
        let crash_points = run
            .deaths
            .iter()
            .filter(|death| death.cause.starts_with("crash point"))
            .count() as u64;
        totals.crash_points_hit += crash_points;
        totals.kills_by_harness += run.deaths.len() as u64 - crash_points;
        totals.restarts += run.stats.restarts;
        totals.in_doubt_requests += run.stats.in_doubt_requests;
        totals.in_doubt_took_effect += run.stats.in_doubt_took_effect;
        totals.in_doubt_had_no_effect += run.stats.in_doubt_had_no_effect;
        totals.requests += run.stats.requests;
        totals.verifications += run.stats.verifications;
        totals.traces_verified += run.stats.traces_verified;
        totals.spans_verified += run.stats.spans_verified;
        totals.passed_without_spans += u64::from(run.passed && run.stats.spans_verified == 0);
        totals.retried_503_reads += run.stats.retried_503_reads;
        totals.retried_503_writes += run.stats.retried_503_writes;
        totals.retried_503_compactions += run.stats.retried_503_compactions;
        totals.retried_503_retentions += run.stats.retried_503_retentions;
        add_kills(&mut totals, &run.stats);
        totals.undecided_checks += run.stats.undecided_checks;
        if run.passed && run.part != "selftest" {
            let spans = run.stats.spans_verified;
            totals.passed_with_few_spans += u64::from(spans < FEW_SPANS);
            let fewest = totals
                .fewest_spans_verified
                .map_or(spans, |least| least.min(spans));
            totals.fewest_spans_verified = Some(fewest);
        }
    }
    totals
}

fn add_kills(totals: &mut Totals, stats: &RunStats) {
    totals.kills_at_start_up += stats.kills_at_start_up;
    totals.kills_idle += stats.kills_idle;
    totals.kills_in_compaction += stats.kills_in_compaction;
    totals.kills_after_answer += stats.kills_after_answer;
    totals.kills_in_flight_with_effect += stats.kills_in_flight_with_effect;
    totals.kills_in_flight_without_effect += stats.kills_in_flight_without_effect;
    totals.kills_with_compaction_under_way += stats.kills_with_compaction_under_way;
    totals.kills_cutting_a_pass += stats.kills_cutting_a_pass;
}

fn summary(runs: &[RunRecord]) -> Vec<SummaryRow> {
    let mut rows: Vec<SummaryRow> = Vec::new();
    for run in runs {
        let (part, failpoint) = match &run.regression {
            Some(_) => ("regressions".to_string(), None),
            None => (run.part.clone(), failpoint_name(run)),
        };
        let index = match rows
            .iter()
            .position(|row| row.part == part && row.failpoint == failpoint)
        {
            Some(index) => index,
            None => {
                rows.push(SummaryRow {
                    part,
                    failpoint,
                    runs: 0,
                    passed: 0,
                    failed: 0,
                });
                rows.len() - 1
            }
        };
        rows[index].runs += 1;
        rows[index].passed += u64::from(run.passed);
        rows[index].failed += u64::from(!run.passed);
    }
    rows
}

/// One death in words: what was killed when.
pub fn describe_death(death: &Death) -> String {
    let place = match death.step {
        Some(step) => format!("step {step} ({})", death.during),
        None => death.during.clone(),
    };
    match (
        death.cause.starts_with("crash point"),
        death.delay_us,
        death.step,
    ) {
        (true, _, _) => format!("{place}: {}", death.cause),
        (false, Some(delay_us), Some(_)) if death.request == "none" => {
            format!("{place}: kill -9 after {delay_us} µs, no request in flight")
        }
        (false, Some(delay_us), Some(_)) => format!(
            "{place}: kill -9 {delay_us} µs after sending, request {}",
            death.request
        ),
        (false, _, _) => format!("{place}: kill -9"),
    }
}

/// The letter of an invariant in `docs/chaos.md`, for the five the request
/// names.
fn invariant_letter(invariant: Invariant) -> &'static str {
    match invariant {
        Invariant::RecognisedSpans => "(a) ",
        Invariant::NoDuplicates => "(b) ",
        Invariant::DeletedStaysDeleted => "(c) ",
        Invariant::Manifest => "(d) ",
        Invariant::Counts => "(e) ",
        _ => "",
    }
}

/// Text for a table cell: no line breaks, no unescaped column separators.
fn cell(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

impl Report {
    /// The report as Markdown.
    pub fn markdown(&self) -> String {
        let mut text = String::new();
        self.write_header(&mut text);
        self.write_summary(&mut text);
        self.write_failures(&mut text);
        self.write_regressions(&mut text);
        self.write_runs(&mut text);
        text
    }

    fn write_header(&self, text: &mut String) {
        let totals = &self.totals;
        // Writing to a String cannot fail.
        let _ = writeln!(text, "# TraceLake chaos report\n");
        let _ = writeln!(text, "- Command: `{}`", self.command);
        let _ = writeln!(text, "- Seed: `{}`", self.seed);
        let _ = writeln!(
            text,
            "- Started: {}; last updated: {}",
            self.started_at, self.updated_at
        );
        let done = format!("{} of {} planned runs done", totals.runs, self.planned_runs);
        let state = if self.finished {
            format!("finished, {done}")
        } else {
            format!("**not finished** (still running, or stopped before its end): {done}")
        };
        let _ = writeln!(text, "- State: {state}");
        let verdict = match self.verdict {
            Verdict::Pass => format!(
                "**PASS**: all {} planned runs were done and no invariant was broken",
                self.planned_runs
            ),
            Verdict::Running => "no invariant broken so far; the runs are not all done".to_string(),
            Verdict::Fail => format!(
                "**FAIL**: {} of {} runs broke an invariant",
                totals.failed, totals.runs
            ),
            Verdict::Incomplete => format!(
                "**INCOMPLETE**: only {done}; nothing is known about the others, so this is not a pass"
            ),
        };
        let _ = writeln!(text, "- Result: {verdict}");
        let skipped = self.skipped_checks();
        if !skipped.is_empty() {
            let _ = writeln!(
                text,
                "- **Checks skipped** (`--server-lacks`): {}",
                skipped.join("; ")
            );
        }
        let _ = writeln!(text);
    }

    /// What `--server-lacks` switched off, in words.
    fn skipped_checks(&self) -> Vec<&'static str> {
        [
            (
                self.lacks.orphan_cleaner,
                "unreferenced files (orphan cleaner)",
            ),
            (self.lacks.unreadable_spans, "unreadable hot spans"),
            (
                self.lacks.full_retention,
                "retention over compacted traces (read back instead of predicted)",
            ),
            (
                self.lacks.abandon_safety,
                "abandoned requests (none is abandoned)",
            ),
        ]
        .iter()
        .filter(|(lacks, _)| *lacks)
        .map(|(_, what)| *what)
        .collect()
    }

    fn write_summary(&self, text: &mut String) {
        let totals = &self.totals;
        let _ = writeln!(text, "## Summary\n");
        let _ = writeln!(text, "| Part | Crash point | Runs | Passed | Failed |");
        let _ = writeln!(text, "|------|-------------|-----:|-------:|-------:|");
        for row in &self.summary {
            let _ = writeln!(
                text,
                "| {} | {} | {} | {} | {} |",
                row.part,
                row.failpoint.as_deref().unwrap_or(""),
                row.runs,
                row.passed,
                row.failed
            );
        }
        let _ = writeln!(
            text,
            "| **all** | | **{}** | **{}** | **{}** |\n",
            totals.runs, totals.passed, totals.failed
        );
        self.write_coverage(text);
        self.write_refusals(text);
        self.write_kills(text);
        let _ = writeln!(
            text,
            "Over all runs the server died {} times ({} by `kill -9` from the harness, {} at a crash point) and was restarted {} times. {} requests were cut off with their outcome in doubt: after the restart {} were found to have taken effect and {} to have had none. The harness sent {} requests and ran {} full checks, which fetched and compared {} traces and {} spans.\n",
            totals.deaths,
            totals.kills_by_harness,
            totals.crash_points_hit,
            totals.restarts,
            totals.in_doubt_requests,
            totals.in_doubt_took_effect,
            totals.in_doubt_had_no_effect,
            totals.requests,
            totals.verifications,
            totals.traces_verified,
            totals.spans_verified
        );
    }

    /// How much of what was planned was done, and whether a run passed
    /// without having compared anything.
    fn write_coverage(&self, text: &mut String) {
        let _ = writeln!(
            text,
            "{} of {} planned runs were done.\n",
            self.totals.runs, self.planned_runs
        );
        let empty: Vec<String> = self
            .runs
            .iter()
            .filter(|run| run.passed && run.stats.spans_verified == 0)
            .map(|run| format!("{} `{}`", run.part, run.seed))
            .collect();
        if empty.is_empty() {
            let _ = writeln!(
                text,
                "Every run that passed fetched and compared at least one span; the fewest in one run was {}, and {} passed runs compared fewer than {FEW_SPANS}.\n",
                self.totals.fewest_spans_verified.unwrap_or(0),
                self.totals.passed_with_few_spans
            );
        } else {
            let _ = writeln!(
                text,
                "**{} runs passed without comparing a single span** ({}). That is as it must be for a self-test run whose damage is found on disk before the first check, and for no other run.\n",
                empty.len(),
                empty.join(", ")
            );
        }
    }

    /// Where the kills by the harness landed, so that it can be seen how
    /// many of them met the server at work.
    fn write_kills(&self, text: &mut String) {
        let totals = &self.totals;
        let _ = writeln!(text, "### Where the kills landed\n");
        let _ = writeln!(text, "| The `kill -9` came | Kills |");
        let _ = writeln!(text, "|--------------------|------:|");
        for (place, kills) in [
            (
                "while a write, delete or retention run was in flight, and it was found after the restart to have taken effect",
                totals.kills_in_flight_with_effect,
            ),
            (
                "while a write, delete or retention run was in flight, and it was found to have had no effect",
                totals.kills_in_flight_without_effect,
            ),
            (
                "while the server worked on a `POST /v1/compact`",
                totals.kills_in_compaction,
            ),
            (
                "just after the server had answered the step's request",
                totals.kills_after_answer,
            ),
            (
                "with no request of the plan in flight (reads of a check may have been)",
                totals.kills_idle,
            ),
            ("while the server was starting up", totals.kills_at_start_up),
        ] {
            let _ = writeln!(text, "| {place} | {kills} |");
        }
        let at_steps = totals.kills_in_flight_with_effect
            + totals.kills_in_flight_without_effect
            + totals.kills_in_compaction
            + totals.kills_after_answer
            + totals.kills_idle;
        let _ = writeln!(
            text,
            "\nOf the {at_steps} kills that were not at start-up, **at least {} cut a compaction pass off at work**, whoever had started it (the plan's `POST /v1/compact` or the server's background compaction): read with the server down, the disk showed staged segment files, a manifest temporary file, or hot deletions still pending, none of which outlives a start of the server. A pass cut before its first file, or while it removed the files of segments it had replaced, is not seen this way. At {} kills a compaction the plan had asked for earlier, and not waited for, was still under way. Deaths at crash points and kills of a compactor process are not in this table.\n",
            totals.kills_cutting_a_pass, totals.kills_with_compaction_under_way
        );
    }

    /// The answers 503 that were retried. A write or a compaction is
    /// refused for a moment while the lease of a killed server runs out; a
    /// read or a retention run should not be, so those are pointed out.
    fn write_refusals(&self, text: &mut String) {
        let totals = &self.totals;
        let _ = writeln!(
            text,
            "Once ready, the servers answered 503 (try again) to {} writes or deletes, {} compactions, {} reads and {} retention runs; the harness sent each of them again until it was answered.",
            totals.retried_503_writes,
            totals.retried_503_compactions,
            totals.retried_503_reads,
            totals.retried_503_retentions
        );
        if totals.retried_503_reads + totals.retried_503_retentions > 0 {
            let _ = writeln!(
                text,
                "**A read or a retention run answered 503 is worth a look**: a read is only refused when compaction overtook it several times in a row, and a retention run is not meant to be refused at all."
            );
        }
        if totals.undecided_checks > 0 {
            let _ = writeln!(
                text,
                "**{} checks inside runs could not be decided and were left out**; each is named in its run's row below.",
                totals.undecided_checks
            );
        }
        let _ = writeln!(text);
    }

    fn write_failures(&self, text: &mut String) {
        let _ = writeln!(text, "## Failed runs\n");
        let failed: Vec<&RunRecord> = self.runs.iter().filter(|run| !run.passed).collect();
        if failed.is_empty() {
            let _ = writeln!(text, "None.\n");
            return;
        }
        for run in failed {
            // Every crash point numbers its runs from 1, so the heading
            // names the crash point too.
            let at = run
                .failpoint
                .as_ref()
                .map_or(String::new(), |spec| format!(" at `{spec}`"));
            let _ = writeln!(
                text,
                "### {} run {}{at}, seed `{}`\n",
                run.part, run.index, run.seed
            );
            let _ = writeln!(text, "- Seed: `{}`", run.seed);
            let _ = writeln!(
                text,
                "- Crash point: {}",
                run.failpoint
                    .as_ref()
                    .map_or("none".to_string(), |spec| format!("`{spec}`"))
            );
            for death in &run.deaths {
                let _ = writeln!(text, "- Server death: {}", describe_death(death));
            }
            if run.deaths.is_empty() {
                let _ = writeln!(text, "- Server death: none before the failure");
            }
            let _ = writeln!(text, "- Broken invariants:");
            for violation in &run.violations {
                let _ = writeln!(text, "  - {}", describe_violation(violation));
            }
            let _ = writeln!(text, "- Reproduce: `{}`", run.repro);
            if let Some(plan) = &run.plan {
                let _ = writeln!(text, "- Plan fingerprint: `{plan}`");
            }
            if let Some(work_dir) = &run.work_dir {
                let _ = writeln!(
                    text,
                    "- Work directory (the data directory, logs, and for a planned run plan.json and events.log): `{work_dir}`"
                );
            }
            if let Some(server_log) = &run.server_log {
                let _ = writeln!(text, "- Server log: `{server_log}`");
            }
            let _ = writeln!(text);
        }
    }

    fn write_regressions(&self, text: &mut String) {
        let _ = writeln!(text, "## Seeds that failed before and pass now\n");
        let reruns: Vec<&RunRecord> = self
            .runs
            .iter()
            .filter(|run| run.regression.is_some())
            .collect();
        if reruns.is_empty() {
            let _ = writeln!(
                text,
                "No seed from `tracelake-chaos/regressions.json` was re-run by this command.\n"
            );
            return;
        }
        let _ = writeln!(
            text,
            "| Part | Seed | Crash point | What was wrong | Fixed by | Now |"
        );
        let _ = writeln!(
            text,
            "|------|------|-------------|----------------|----------|-----|"
        );
        for run in reruns {
            let Some(note) = &run.regression else {
                continue;
            };
            let _ = writeln!(
                text,
                "| {} | `{}` | {} | {} | {} | {} |",
                run.part,
                run.seed,
                run.failpoint.as_deref().unwrap_or(""),
                cell(&note.found),
                cell(&note.fixed_by),
                if run.passed { "passes" } else { "**FAILS**" }
            );
        }
        let _ = writeln!(text);
    }

    fn write_runs(&self, text: &mut String) {
        let _ = writeln!(text, "## All runs\n");
        let _ = writeln!(
            text,
            "| Part | # | Seed | Crash point | What was killed when | Steps | Requests | Checks | Traces verified | Spans verified | ms | Result |"
        );
        let _ = writeln!(
            text,
            "|------|--:|------|-------------|----------------------|------:|---------:|-------:|----------------:|---------------:|---:|--------|"
        );
        for run in &self.runs {
            let mut deaths: Vec<String> = run.deaths.iter().map(describe_death).collect();
            deaths.extend(run.notes.iter().cloned());
            let part = match run.regression {
                Some(_) => format!("{} (regression)", run.part),
                None => run.part.clone(),
            };
            let _ = writeln!(
                text,
                "| {} | {} | `{}` | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                part,
                run.index,
                run.seed,
                run.failpoint.as_deref().unwrap_or(""),
                cell(&deaths.join("; ")),
                run.steps,
                run.stats.requests,
                run.stats.verifications,
                run.stats.traces_verified,
                run.stats.spans_verified,
                run.duration_ms,
                if run.passed { "pass" } else { "**FAIL**" }
            );
        }
    }
}

/// One violation in words, with where it was found.
pub fn describe_violation(violation: &Violation) -> String {
    let mut text = format!(
        "{}{}",
        invariant_letter(violation.invariant),
        violation.invariant.describe()
    );
    let mut place = Vec::new();
    if let Some(namespace) = &violation.namespace {
        place.push(format!("namespace {namespace}"));
    }
    if let Some(trace_id) = &violation.trace_id {
        place.push(format!("trace {trace_id}"));
    }
    if let Some(span_id) = &violation.span_id {
        place.push(format!("span {span_id}"));
    }
    if !place.is_empty() {
        let _ = write!(text, " [{}]", place.join(", "));
    }
    let _ = write!(text, ": {}", violation.detail);
    match violation.persistent {
        Some(true) => text.push_str(" (still so when checked again)"),
        // Said without "only": a wrong answer that lasts a moment is a
        // failure like any other, and the cause need not be a passing one.
        Some(false) => text.push_str(
            " (the same check 300 ms later found it right; a wrong answer that does not last is a failure all the same)",
        ),
        None => {}
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scratch::ScratchDir;

    fn run(part: &str, index: u64, passed: bool) -> RunRecord {
        RunRecord {
            part: part.to_string(),
            index,
            seed: hex_seed(index * 17),
            failpoint: None,
            regression: None,
            passed,
            duration_ms: 1234,
            env: None,
            steps: 20,
            plan: None,
            deaths: vec![Death {
                step: Some(5),
                during: "write of 7 spans (JSON)".to_string(),
                cause: "kill -9 by the harness".to_string(),
                delay_us: Some(312),
                request: "in flight".to_string(),
            }],
            stats: RunStats {
                requests: 40,
                verifications: 2,
                traces_verified: 9,
                spans_verified: 31,
                restarts: 1,
                in_doubt_requests: 1,
                ..RunStats::default()
            },
            violations: Vec::new(),
            notes: Vec::new(),
            repro: format!(
                "cargo run -p tracelake-chaos -- --only {part} --run-seed {}",
                hex_seed(index * 17)
            ),
            work_dir: None,
            server_log: None,
        }
    }

    fn failed_run() -> RunRecord {
        let mut failed = run("failpoints", 3, false);
        failed.failpoint = Some("after_manifest_publish:2".to_string());
        failed.deaths[0].cause = "crash point after_manifest_publish".to_string();
        failed.violations = vec![Violation {
            invariant: Invariant::RecognisedSpans,
            namespace: Some("chaos/alpha".to_string()),
            trace_id: Some("t1".to_string()),
            span_id: Some("s1".to_string()),
            detail: "recognised span is missing".to_string(),
            persistent: Some(true),
        }];
        failed.repro = "cargo run -p tracelake-chaos -- --only failpoints --failpoint after_manifest_publish --run-seed 0x33".to_string();
        failed.work_dir = Some("/tmp/work/failpoints-3".to_string());
        failed.server_log = Some("/tmp/work/failpoints-3/server.log".to_string());
        failed
    }

    fn report() -> Report {
        let mut report = Report::new(
            "cargo run -p tracelake-chaos -- --runs 2 --seed 42".to_string(),
            42,
            4,
            Lacks::default(),
        );
        report.add(failed_run());
        report.add(run("random", 2, true));
        report.add(run("random", 1, true));
        let mut regression = run("random", 1, true);
        regression.regression = Some(RegressionNote {
            found: "a span was lost | after a kill".to_string(),
            fixed_by: "abc1234".to_string(),
        });
        report.add(regression);
        report
    }

    #[test]
    fn sums_and_summary_rows_follow_the_runs() {
        let report = report();
        assert_eq!(
            (
                report.totals.runs,
                report.totals.passed,
                report.totals.failed
            ),
            (4, 3, 1)
        );
        assert_eq!(report.totals.kills_by_harness, 3);
        assert_eq!(report.totals.crash_points_hit, 1);
        assert_eq!(report.totals.spans_verified, 124);
        assert!(!report.passed());
        let rows: Vec<(&str, Option<&str>, u64, u64)> = report
            .summary
            .iter()
            .map(|row| {
                (
                    row.part.as_str(),
                    row.failpoint.as_deref(),
                    row.runs,
                    row.failed,
                )
            })
            .collect();
        assert_eq!(
            rows,
            vec![
                ("regressions", None, 1, 0),
                ("random", None, 2, 0),
                ("failpoints", Some("after_manifest_publish"), 1, 1),
            ]
        );
        let order: Vec<(bool, &str, u64)> = report
            .runs
            .iter()
            .map(|run| (run.regression.is_some(), run.part.as_str(), run.index))
            .collect();
        assert_eq!(
            order,
            vec![
                (true, "random", 1),
                (false, "random", 1),
                (false, "random", 2),
                (false, "failpoints", 3)
            ]
        );
    }

    #[test]
    fn a_failed_run_shows_seed_crash_point_invariant_and_reproduction() {
        let text = report().markdown();
        let failure = text
            .split("## Failed runs")
            .nth(1)
            .and_then(|rest| rest.split("## Seeds that failed before").next())
            .expect("the failed runs section");
        for wanted in [
            "failpoints run 3",
            "Seed: `0x0000000000000033`",
            "Crash point: `after_manifest_publish:2`",
            "step 5 (write of 7 spans (JSON)): crash point after_manifest_publish",
            "(a) every recognised span can be retrieved",
            "[namespace chaos/alpha, trace t1, span s1]: recognised span is missing (still so when checked again)",
            "Reproduce: `cargo run -p tracelake-chaos -- --only failpoints --failpoint after_manifest_publish --run-seed 0x33`",
            "Server log: `/tmp/work/failpoints-3/server.log`",
        ] {
            assert!(
                failure.contains(wanted),
                "missing '{wanted}' in:\n{failure}"
            );
        }
    }

    #[test]
    fn the_report_lists_every_run_and_the_regressions() {
        let mut report = report();
        let text = report.markdown();
        assert!(text.contains("**not finished**"));
        assert!(text.contains("4 of 4 planned runs done"));
        assert!(text.contains("| random |  | 2 | 2 | 0 |"));
        assert!(text.contains("| **all** | | **4** | **3** | **1** |"));
        assert!(text.contains("a span was lost \\| after a kill | abc1234 | passes |"));
        assert!(text.contains("kill -9 312 µs after sending, request in flight"));
        let listed = text
            .split("## All runs")
            .nth(1)
            .expect("all runs")
            .lines()
            .filter(|line| line.starts_with("| random") || line.starts_with("| failpoints"))
            .count();
        assert_eq!(listed, 4);

        report.finish();
        assert!(
            report
                .markdown()
                .contains("**FAIL**: 1 of 4 runs broke an invariant")
        );
    }

    #[test]
    fn a_clean_report_says_pass_and_names_skipped_checks() {
        let lacks = Lacks {
            orphan_cleaner: true,
            ..Lacks::default()
        };
        let mut report = Report::new("cmd".to_string(), 1, 1, lacks);
        report.add(run("random", 1, true));
        assert!(report.markdown().contains("no invariant broken so far"));
        report.finish();
        let text = report.markdown();
        assert!(text.contains("**PASS**"));
        assert!(text.contains("**Checks skipped**"));
        assert!(text.contains("None.\n"));
        assert!(text.contains("No seed from"));
    }

    #[test]
    fn a_report_with_runs_missing_or_none_planned_is_not_a_pass() {
        // Three runs were planned and two arrived: whatever happened to
        // the third, a report of the two is not a pass.
        let mut short = Report::new("cmd".to_string(), 1, 3, Lacks::default());
        short.add(run("random", 1, true));
        short.add(run("random", 2, true));
        assert_eq!(short.verdict, Verdict::Running);
        assert!(!short.passed());
        short.finish();
        assert_eq!(short.verdict, Verdict::Incomplete);
        assert!(!short.passed());
        let text = short.markdown();
        assert!(text.contains("**INCOMPLETE**: only 2 of 3 planned runs done"));
        assert!(text.contains("2 of 3 planned runs were done."));
        assert!(!text.contains("**PASS**"));

        let mut none = Report::new("cmd".to_string(), 1, 0, Lacks::default());
        none.finish();
        assert_eq!(none.verdict, Verdict::Incomplete);
        assert!(!none.passed());

        // A failed run decides the verdict whether or not runs are missing.
        let mut failed = Report::new("cmd".to_string(), 1, 3, Lacks::default());
        failed.add(failed_run());
        failed.finish();
        assert_eq!(failed.verdict, Verdict::Fail);

        let mut whole = Report::new("cmd".to_string(), 1, 1, Lacks::default());
        whole.add(run("random", 1, true));
        whole.finish();
        assert!(whole.passed());
        assert!(whole.markdown().contains("1 of 1 planned runs were done."));
    }

    #[test]
    fn passed_runs_that_compared_no_span_are_named() {
        let mut report = Report::new("cmd".to_string(), 1, 2, Lacks::default());
        report.add(run("random", 1, true));
        assert!(
            report
                .markdown()
                .contains("Every run that passed fetched and compared at least one span; the fewest in one run was 31, and 0 passed runs compared fewer than 10.")
        );
        let mut empty = run("random", 2, true);
        empty.stats.spans_verified = 0;
        report.add(empty);
        assert_eq!(report.totals.passed_without_spans, 1);
        assert!(
            report
                .markdown()
                .contains("**1 runs passed without comparing a single span**")
        );
    }

    #[test]
    fn retried_refusals_are_counted_and_unexpected_ones_pointed_out() {
        let mut report = Report::new("cmd".to_string(), 1, 2, Lacks::default());
        let mut usual = run("random", 1, true);
        usual.stats.retried_503_writes = 3;
        usual.stats.retried_503_compactions = 1;
        report.add(usual);
        let text = report.markdown();
        assert!(
            text.contains("to 3 writes or deletes, 1 compactions, 0 reads and 0 retention runs")
        );
        assert!(!text.contains("worth a look"));

        let mut unusual = run("random", 2, true);
        unusual.stats.retried_503_reads = 2;
        report.add(unusual);
        assert_eq!(report.totals.retried_503_reads, 2);
        assert!(report.markdown().contains("worth a look"));
    }

    #[test]
    fn both_files_are_written_and_the_json_holds_the_runs() {
        let dir = ScratchDir::for_test("report");
        let out = dir.path().join("chaos");
        let report = report();
        report.write(&out).expect("write");
        report.write(&out).expect("write again over the first");
        let json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(out.join(REPORT_JSON)).expect("json"))
                .expect("JSON");
        assert_eq!(json["seed"], "0x000000000000002a");
        assert_eq!(json["runs"].as_array().map(Vec::len), Some(4));
        assert_eq!(
            json["runs"][3]["violations"][0]["invariant"],
            "recognised-spans"
        );
        assert_eq!(json["runs"][3]["failpoint"], "after_manifest_publish:2");
        assert!(
            std::fs::read_to_string(out.join(REPORT_MD))
                .expect("md")
                .starts_with("# TraceLake chaos report")
        );
        assert!(!out.join("report.json.tmp").exists());
    }
}

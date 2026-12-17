//! Command-line arguments of `tracelake-chaos`.

use std::path::PathBuf;

use crate::exec::Lacks;
use crate::plan::FAILPOINTS;

/// Exit status for arguments the binary cannot use.
pub const USAGE_ERROR_EXIT: u8 = 2;

/// Default number of random kill runs.
pub const DEFAULT_RUNS: u64 = 1000;
/// Default number of runs at each crash point.
pub const DEFAULT_FAILPOINT_RUNS: u64 = 50;
/// Default number of two-compactor checks: enough for each of the three
/// kinds of check to come up.
pub const DEFAULT_COMPACTOR_RUNS: u64 = 9;
/// Default number of orphan checks.
pub const DEFAULT_ORPHAN_RUNS: u64 = 5;
/// Most runs the default ever starts in parallel.
const MAX_DEFAULT_JOBS: usize = 16;

/// Default number of runs in parallel: two for every processor. Each run
/// has its own server process, and a run spends about half of its time
/// waiting (for a write to become durable, for a grace period, before a
/// second look), so two runs keep one processor busy.
pub fn default_jobs() -> usize {
    let processors = std::thread::available_parallelism().map_or(2, |count| count.get());
    (processors * 2).min(MAX_DEFAULT_JOBS)
}
/// Default output directory.
pub const DEFAULT_OUT: &str = "chaos";

/// A part of the acceptance set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Part {
    /// Seeds that failed before, from `regressions.json`.
    Regressions,
    /// Random `kill -9` runs.
    Random,
    /// Runs that die at each crash point.
    Failpoints,
    /// Two compactors in one directory.
    Compactors,
    /// Orphan files.
    Orphans,
    /// The harness damages a data directory on purpose and must notice.
    /// Not part of the acceptance set; run with `--only selftest`.
    SelfTest,
}

impl Part {
    /// The parts of the acceptance set, in the order they run.
    pub const ALL: [Part; 5] = [
        Part::Regressions,
        Part::Random,
        Part::Failpoints,
        Part::Compactors,
        Part::Orphans,
    ];

    /// The name used by `--only` and in the report.
    pub fn name(self) -> &'static str {
        match self {
            Part::Regressions => "regressions",
            Part::Random => "random",
            Part::Failpoints => "failpoints",
            Part::Compactors => "compactors",
            Part::Orphans => "orphans",
            Part::SelfTest => "selftest",
        }
    }

    fn parse(name: &str) -> Option<Self> {
        Part::ALL
            .into_iter()
            .chain([Part::SelfTest])
            .find(|part| part.name() == name)
    }
}

/// What the command was asked to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options {
    pub runs: u64,
    /// Seed of the whole command; `None` picks one and prints it.
    pub seed: Option<u64>,
    pub failpoint_runs: u64,
    pub compactor_runs: u64,
    pub orphan_runs: u64,
    /// The parts to run, in [`Part::ALL`] order.
    pub parts: Vec<Part>,
    /// Only this crash point.
    pub failpoint: Option<String>,
    /// Run exactly the one run with this run seed.
    pub run_seed: Option<u64>,
    pub jobs: usize,
    /// Output directory; `None` is `./chaos`, or `./chaos/replay` when one
    /// run is replayed, so a replay never overwrites the full report.
    pub out: Option<PathBuf>,
    pub work_dir: Option<PathBuf>,
    pub keep_work: bool,
    pub server_bin: Option<PathBuf>,
    pub print_plan: bool,
    pub lacks: Lacks,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            runs: DEFAULT_RUNS,
            seed: None,
            failpoint_runs: DEFAULT_FAILPOINT_RUNS,
            compactor_runs: DEFAULT_COMPACTOR_RUNS,
            orphan_runs: DEFAULT_ORPHAN_RUNS,
            parts: Part::ALL.to_vec(),
            failpoint: None,
            run_seed: None,
            jobs: default_jobs(),
            out: None,
            work_dir: None,
            keep_work: false,
            server_bin: None,
            print_plan: false,
            lacks: Lacks::default(),
        }
    }
}

impl Options {
    /// The directory the report is written to.
    pub fn out_dir(&self) -> PathBuf {
        match (&self.out, self.run_seed) {
            (Some(out), _) => out.clone(),
            (None, Some(_)) => PathBuf::from(DEFAULT_OUT).join("replay"),
            (None, None) => PathBuf::from(DEFAULT_OUT),
        }
    }
}

/// What the binary should do for its arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// `--help` or `-h`: print [`usage`] and exit.
    Help,
    /// Run the harness.
    Run(Options),
}

/// Reads the arguments after the program name.
pub fn parse_args(args: &[String]) -> Result<Command, String> {
    let mut options = Options::default();
    let mut args = args.iter();
    while let Some(flag) = args.next() {
        let mut value = |what: &str| {
            args.next()
                .ok_or_else(|| format!("{flag} needs {what}"))
                .cloned()
        };
        match flag.as_str() {
            "--help" | "-h" => return Ok(Command::Help),
            "--runs" => options.runs = parse_number(flag, &value("a number of runs")?)?,
            "--seed" => options.seed = Some(parse_number(flag, &value("a seed")?)?),
            "--failpoint-runs" => {
                options.failpoint_runs = parse_number(flag, &value("a number of runs")?)?;
            }
            "--compactor-runs" => {
                options.compactor_runs = parse_number(flag, &value("a number of runs")?)?;
            }
            "--orphan-runs" => {
                options.orphan_runs = parse_number(flag, &value("a number of runs")?)?;
            }
            "--only" => options.parts = parse_parts(&value("a list of parts")?)?,
            "--failpoint" => options.failpoint = Some(parse_failpoint(&value("a crash point")?)?),
            "--run-seed" => options.run_seed = Some(parse_number(flag, &value("a run seed")?)?),
            "--jobs" => {
                options.jobs = parse_number(flag, &value("a number of jobs")?)? as usize;
                if options.jobs == 0 {
                    return Err("--jobs must be at least 1".to_string());
                }
            }
            "--out" => options.out = Some(PathBuf::from(value("a directory")?)),
            "--work-dir" => options.work_dir = Some(PathBuf::from(value("a directory")?)),
            "--keep-work" => options.keep_work = true,
            "--server-bin" => options.server_bin = Some(PathBuf::from(value("a path")?)),
            "--print-plan" => options.print_plan = true,
            "--server-lacks" => options.lacks = parse_lacks(&value("a list")?)?,
            other => return Err(format!("unknown argument '{other}'")),
        }
    }
    check_replay(&options)?;
    Ok(Command::Run(options))
}

/// A replay names exactly one run: one part, and for a crash-point run its
/// crash point.
fn check_replay(options: &Options) -> Result<(), String> {
    if options.run_seed.is_none() {
        if options.print_plan {
            return Err("--print-plan needs --run-seed".to_string());
        }
        return Ok(());
    }
    let [part] = options.parts[..] else {
        return Err("--run-seed needs --only with exactly one part".to_string());
    };
    match part {
        Part::Failpoints if options.failpoint.is_none() => {
            Err("--run-seed with --only failpoints needs --failpoint NAME".to_string())
        }
        _ => Ok(()),
    }
}

/// A non-negative number, decimal or `0x` hexadecimal.
fn parse_number(flag: &str, text: &str) -> Result<u64, String> {
    let parsed = match text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => text.parse(),
    };
    parsed.map_err(|_| {
        format!("{flag}: '{text}' is not a number (decimal or 0x hexadecimal, at most 64 bits)")
    })
}

fn parse_parts(list: &str) -> Result<Vec<Part>, String> {
    let mut parts = Vec::new();
    for name in list
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        let part = Part::parse(name).ok_or_else(|| {
            format!("--only: unknown part '{name}'; the parts are regressions, random, failpoints, compactors, orphans, selftest")
        })?;
        if !parts.contains(&part) {
            parts.push(part);
        }
    }
    if parts.is_empty() {
        return Err("--only needs at least one part".to_string());
    }
    parts.sort();
    Ok(parts)
}

fn parse_failpoint(name: &str) -> Result<String, String> {
    if FAILPOINTS.iter().any(|(known, _)| *known == name) {
        return Ok(name.to_string());
    }
    let known: Vec<&str> = FAILPOINTS.iter().map(|(name, _)| *name).collect();
    Err(format!(
        "--failpoint: unknown crash point '{name}'; the crash points are {}",
        known.join(", ")
    ))
}

fn parse_lacks(list: &str) -> Result<Lacks, String> {
    let mut lacks = Lacks::default();
    for name in list
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        match name {
            "orphan-cleaner" => lacks.orphan_cleaner = true,
            "unreadable-spans" => lacks.unreadable_spans = true,
            "full-retention" => lacks.full_retention = true,
            "abandon-safety" => lacks.abandon_safety = true,
            other => {
                return Err(format!(
                    "--server-lacks: unknown item '{other}'; the items are orphan-cleaner, unreadable-spans, full-retention, abandon-safety"
                ));
            }
        }
    }
    Ok(lacks)
}

/// The help text.
pub fn usage() -> String {
    let failpoints: Vec<&str> = FAILPOINTS.iter().map(|(name, _)| *name).collect();
    format!(
        "\
tracelake-chaos: chaos tests for TraceLake

Runs a real server process, feeds it spans (JSON and OTLP), compacts, deletes
and expires traces, kills the server with kill -9 and restarts it on the same
data directory, and checks after every restart that nothing the server
acknowledged was lost, duplicated, or brought back. See docs/chaos.md.

Usage: cargo run -p tracelake-chaos -- [--runs N] [--seed S] [options]

With no other options the whole acceptance set runs, in this order:
  regressions   the seeds in tracelake-chaos/regressions.json, which failed before
  random        --runs runs with kill -9 at seeded moments
  failpoints    --failpoint-runs runs at each crash point:
                {failpoints}
  compactors    two compactor processes in one directory: only one may publish
  orphans       unreferenced files under segments/ are removed after the grace period

One more part runs only when asked for with --only selftest: the harness
damages a data directory on purpose (a lost hot store, a corrupted segment
file, a rolled-back directory, ...) and passes when its checks notice.

{options}",
        failpoints = failpoints.join(", "),
        options = options_help(),
    )
}

/// The part of the `--help` text that lists the options.
fn options_help() -> String {
    format!(
        "\
Options (defaults in brackets):
  --runs N              random kill runs [{DEFAULT_RUNS}]
  --seed S              seed of the whole command, decimal or 0x hexadecimal;
                        every run's own seed is derived from it and its index
                        [a random one, printed at the start]
  --failpoint-runs N    runs at each crash point [{DEFAULT_FAILPOINT_RUNS}]
  --compactor-runs N    two-compactor checks [{DEFAULT_COMPACTOR_RUNS}]
  --orphan-runs N       orphan checks [{DEFAULT_ORPHAN_RUNS}]
  --only PARTS          run only these parts, a comma-separated list of
                        regressions, random, failpoints, compactors, orphans,
                        selftest
  --failpoint NAME      in the failpoints part, run only this crash point
  --run-seed SEED       run exactly one run, the one with this run seed (the
                        seed the report shows for it); needs --only with one
                        part, and --failpoint NAME for a crash-point run;
                        with --only regressions the seed is looked up in
                        regressions.json and run as it was recorded
  --print-plan          with --run-seed: print the run's plan as JSON and exit
  --jobs N              runs in parallel [two for every processor, at most
                        {MAX_DEFAULT_JOBS}; here {jobs}]
  --out DIR             where report.md and report.json are written
                        [./{DEFAULT_OUT}, or ./{DEFAULT_OUT}/replay with --run-seed]
  --work-dir DIR        where the runs keep their data directories and server
                        logs [a directory under the system's temporary
                        directory]; the directory of a failed run is kept,
                        every other one is removed
  --keep-work           keep the directory of every run
  --server-bin PATH     test this tracelake-server binary instead of the
                        server built into the harness; crash-point runs need
                        a binary built with the failpoints feature
  --server-lacks LIST   for an older server under --server-bin: it lacks
                        these, so the steps and checks that need them are
                        switched off: a comma-separated list of
                        orphan-cleaner, unreadable-spans, full-retention,
                        abandon-safety [none]
  --help, -h            this text

Exit status: 0 when every planned run was done and passed, 1 when a run
failed or planned runs are missing, {USAGE_ERROR_EXIT} for arguments that cannot be used or
that select no run.
",
        jobs = default_jobs(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Command, String> {
        let args: Vec<String> = args.iter().map(|arg| (*arg).to_string()).collect();
        parse_args(&args)
    }

    fn options(args: &[&str]) -> Options {
        match parse(args) {
            Ok(Command::Run(options)) => options,
            other => panic!("expected a run: {other:?}"),
        }
    }

    #[test]
    fn the_documented_command_runs_the_whole_acceptance_set() {
        let parsed = options(&["--runs", "1000", "--seed", "42"]);
        assert_eq!(parsed.runs, 1000);
        assert_eq!(parsed.seed, Some(42));
        assert_eq!(parsed.failpoint_runs, 50);
        assert_eq!(parsed.parts, Part::ALL.to_vec());
        assert_eq!(parsed.out_dir(), PathBuf::from("chaos"));
        assert_eq!(parsed.lacks, Lacks::default());
    }

    #[test]
    fn seeds_are_read_in_decimal_and_hexadecimal() {
        assert_eq!(options(&["--seed", "0xff"]).seed, Some(255));
        assert_eq!(
            options(&["--seed", "18446744073709551615"]).seed,
            Some(u64::MAX)
        );
        assert!(parse(&["--seed", "twelve"]).is_err());
        assert!(parse(&["--seed"]).is_err());
    }

    #[test]
    fn parts_are_selected_with_only() {
        let parsed = options(&["--only", "failpoints,random"]);
        assert_eq!(parsed.parts, vec![Part::Random, Part::Failpoints]);
        assert_eq!(options(&["--only", "selftest"]).parts, vec![Part::SelfTest]);
        assert!(
            !Part::ALL.contains(&Part::SelfTest),
            "not part of the acceptance set"
        );
        assert!(parse(&["--only", "everything"]).is_err());
        assert!(parse(&["--only", ""]).is_err());
    }

    #[test]
    fn a_replay_names_one_run_and_writes_beside_the_full_report() {
        let parsed = options(&["--only", "random", "--run-seed", "0x1f"]);
        assert_eq!(parsed.run_seed, Some(31));
        assert_eq!(parsed.out_dir(), PathBuf::from("chaos/replay"));

        let parsed = options(&[
            "--only",
            "failpoints",
            "--failpoint",
            "after_segment_create",
            "--run-seed",
            "7",
            "--out",
            "elsewhere",
        ]);
        assert_eq!(parsed.failpoint.as_deref(), Some("after_segment_create"));
        assert_eq!(parsed.out_dir(), PathBuf::from("elsewhere"));

        assert!(parse(&["--run-seed", "7"]).is_err(), "which part?");
        assert!(
            parse(&["--only", "failpoints", "--run-seed", "7"]).is_err(),
            "which point?"
        );
        assert!(parse(&["--only", "regressions", "--run-seed", "7"]).is_ok());
        assert!(parse(&["--print-plan"]).is_err());
    }

    #[test]
    fn unknown_arguments_and_crash_points_are_refused() {
        assert!(
            parse(&["--port", "9000"])
                .expect_err("unknown flag")
                .contains("--port")
        );
        assert!(parse(&["--failpoint", "after_lunch"]).is_err());
        assert!(parse(&["--jobs", "0"]).is_err());
        assert!(parse(&["--server-lacks", "manners"]).is_err());
    }

    #[test]
    fn missing_server_parts_switch_checks_off() {
        let parsed = options(&["--server-lacks", "orphan-cleaner,full-retention"]);
        assert!(parsed.lacks.orphan_cleaner && parsed.lacks.full_retention);
        assert!(!parsed.lacks.unreadable_spans);
    }

    #[test]
    fn help_names_every_flag_and_crash_point() {
        assert_eq!(parse(&["--help"]), Ok(Command::Help));
        assert_eq!(parse(&["--runs", "3", "-h"]), Ok(Command::Help));
        let text = usage();
        for flag in [
            "--runs",
            "--seed",
            "--failpoint-runs",
            "--compactor-runs",
            "--orphan-runs",
            "--only",
            "--failpoint",
            "--run-seed",
            "--print-plan",
            "--jobs",
            "--out",
            "--work-dir",
            "--keep-work",
            "--server-bin",
            "--server-lacks",
            "--help",
        ] {
            assert!(text.contains(flag), "{flag}");
        }
        for (name, _) in FAILPOINTS {
            assert!(text.contains(name), "{name}");
        }
    }
}

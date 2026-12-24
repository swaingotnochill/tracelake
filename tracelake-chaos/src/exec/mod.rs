//! Runs one plan against a server process: sends its steps, kills the
//! server where the plan says so (or lets a crash point kill it), restarts
//! it on the same data directory, settles the request the death cut off, and
//! checks every invariant after each restart and once more at the end.
//!
//! Every wait in here is bounded: a request has a timeout, a restart has a
//! deadline, and a server that keeps answering 503 is given up on. The
//! harness must never hang, whatever the server does.

use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime};
use tokio::task::JoinHandle;

use crate::check::{
    Fetched, Invariant, Violation, check_absent, check_aggregate_groups, check_aggregate_pairs,
    check_aggregate_total, check_namespace_count, check_search, check_trace,
    classify_by_second_look,
};
use crate::client::{Client, Method, Reply, Request, SendError};
use crate::manifest::{
    self, DirCheck, check_namespace_dir, check_no_old_orphans, check_settled, namespace_dirs,
    unreferenced_files,
};
use crate::model::{InDoubt, NamespaceModel};
use crate::plan::{Plan, PlanMode, Recovery, Route, Step};
use crate::plant::Planted;
use crate::server::{
    Launch, ServerExe, ServerProcess, ended_by_sigkill, failpoint_line, free_port, log_len,
    log_since,
};
use crate::spans::Namespace;

mod process;
mod recover;
mod sabotage;
mod send;
mod steps;
mod verify;

/// How long a restarted server may take until it answers a trace fetch.
const READY_TIMEOUT: Duration = Duration::from_secs(60);

/// Pause between two looks at a server that is starting.
const READY_POLL: Duration = Duration::from_millis(20);

/// Timeout of one start-up probe. A fetch waits up to 10 s for the hot
/// store to load before the server answers 503.
const PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// How long the harness keeps retrying a request that is answered 503,
/// beyond the manifest lease of a killed server. The documented 503s (the
/// hot store is still loading; a dead owner's manifest lease is running
/// out) end well within it.
const UNAVAILABLE_PATIENCE: Duration = Duration::from_secs(30);

/// Longest pause between two tries of a request answered 503.
const UNAVAILABLE_POLL: Duration = Duration::from_millis(100);

/// How long after a failed connection the server process is given to be
/// found dead. A connection that fails while the process stays alive is a
/// failure of the run.
const DEATH_WAIT: Duration = Duration::from_secs(3);

/// How long the harness waits for a request that was in flight at a kill to
/// fail or, when the answer was already on its way, to complete.
const CUT_REQUEST_WAIT: Duration = Duration::from_secs(5);

/// The async timer is trusted to this precision; the rest of a short wait
/// is spent yielding.
const TIMER_SLACK: Duration = Duration::from_millis(2);

/// How long after abandoning a request the harness waits before it reads
/// what the request did. The server drops the request's work when it sees
/// the connection close, which takes it a moment.
const ABANDON_PAUSE: Duration = Duration::from_millis(500);

/// Pause before a failed check is repeated, and between the two reads that
/// settle an in-doubt request.
const SECOND_LOOK_PAUSE: Duration = Duration::from_millis(300);

/// What a compaction pass with data is taken to last until one has been
/// timed in the run, in microseconds, for placing a kill inside it.
const UNTIMED_COMPACTION_US: u64 = 500_000;

/// Trace fetches in flight at once during a check; well below the server's
/// cap of 16 concurrent reads per tenant.
const FETCHES_IN_FLIGHT: usize = 6;

/// Most pages a search is followed for before the harness calls it endless.
const MAX_SEARCH_PAGES: usize = 2_000;

/// Most compaction passes the final settling may take.
const SETTLE_PASSES: usize = 20;

/// Passes in a row that must compact nothing before the store counts as
/// settled. The first empty answer can come from a pass that still rewrote
/// segments or cleared tombstones; the second had nothing left to do.
const SETTLE_QUIET_PASSES: usize = 2;

/// Times a manifest check is repeated when the manifest was republished
/// while its files were being read.
const MANIFEST_RETRIES: usize = 8;

/// Added to the grace period before the final orphan check.
const ORPHAN_MARGIN: Duration = Duration::from_millis(250);

/// How long the final check waits for the orphan cleaner, which runs after
/// a compaction pass, to remove what it must.
const ORPHAN_PATIENCE: Duration = Duration::from_secs(5);

/// Times a server is started again on another port when its port was taken.
const PORT_RETRIES: usize = 3;

/// What a server that found its port taken says before it exits.
const PORT_TAKEN_LOG: &str = "server address should bind";

/// Bytes of the server log quoted in a violation.
const LOG_TAIL_BYTES: usize = 1_500;

/// What a server under test does not have (`--server-lacks`), for testing
/// an older `tracelake-server` binary through `--server-bin`. Each one
/// switches off the steps or checks that need it; none is set for the
/// server built into the harness.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Lacks {
    /// No orphan cleaner: unreferenced files are not looked for.
    pub orphan_cleaner: bool,
    /// An unreadable hot span stops the server: none is planted.
    pub unreadable_spans: bool,
    /// Retention only sees traces with hot spans: which traces a run
    /// deleted is read back instead of predicted.
    pub full_retention: bool,
    /// A write whose client went away can be stored without being readable
    /// until the next restart: no request is abandoned.
    pub abandon_safety: bool,
}

/// Damage the harness does to the data directory on purpose, while the
/// server is down, to show that its checks notice. Only the self-test uses
/// it (`--only selftest`); see `crate::selftest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Sabotage {
    /// Remove the whole hot store: every span not yet compacted is lost.
    DropHotStore,
    /// Remove the newest write-ahead log file of the hot store: the last
    /// acknowledged writes are lost.
    DropNewestWalFile,
    /// Remove a file a manifest names.
    RemoveSegmentFile,
    /// Change one byte of a file a manifest names.
    CorruptSegmentFile,
    /// Cut a manifest in half.
    TruncateManifest,
    /// Cut a manifest in half after the harness has looked at the disk, so
    /// that the server starts on it.
    TruncateManifestLate,
    /// Put the data directory back to how it was at the first death, at the
    /// second: everything written between them is lost, everything deleted
    /// between them is back.
    RollBack,
}

/// Where and how one run is executed.
#[derive(Debug, Clone)]
pub struct RunSettings {
    pub exe: ServerExe,
    /// The run's own directory: `data/`, `server.log`, `events.log`.
    pub work_dir: PathBuf,
    pub lacks: Lacks,
    /// Damage to do on purpose; `None` in every real run.
    pub sabotage: Option<Sabotage>,
}

/// One death of the server during a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Death {
    /// Index of the plan step under way; `None` during start-up or the
    /// final settling.
    pub step: Option<usize>,
    /// What the harness was doing.
    pub during: String,
    /// `kill -9 by the harness` or `crash point <name>`.
    pub cause: String,
    /// Microseconds between sending the step's request and the kill.
    pub delay_us: Option<u64>,
    /// Whether a request was cut off: `in flight`, `answered before the
    /// kill`, or `none`.
    pub request: String,
}

/// Counters of one run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct RunStats {
    /// HTTP requests sent, checks included.
    pub requests: u64,
    /// Spans in acknowledged writes (a span written twice counts twice).
    pub spans_acknowledged: u64,
    /// Full checks of every invariant.
    pub verifications: u64,
    /// Traces fetched and compared, over all checks.
    pub traces_verified: u64,
    /// Spans compared with their expected form, over all checks.
    pub spans_verified: u64,
    /// Live traces and spans at the end of the run.
    pub final_traces: u64,
    pub final_spans: u64,
    /// Requests the harness abandoned while the server stayed up.
    pub abandoned_requests: u64,
    /// Requests whose outcome a death or an abandonment left in doubt.
    pub in_doubt_requests: u64,
    /// Of those, the ones found to have taken effect after the restart (on
    /// at least one span or trace), and the ones found to have had none.
    pub in_doubt_took_effect: u64,
    pub in_doubt_had_no_effect: u64,
    /// Unreadable span values planted in the hot store while the server
    /// was down.
    pub unreadable_spans_planted: u64,
    pub restarts: u64,
    /// Answers 503 the server gave after it was ready, each of which was
    /// retried: to a read (fetch, search, aggregation, listing), to a write
    /// or a delete, to a compaction, and to a retention run.
    pub retried_503_reads: u64,
    pub retried_503_writes: u64,
    pub retried_503_compactions: u64,
    pub retried_503_retentions: u64,
    /// Where the kills by the harness landed; every kill is in one of the
    /// first six. While the server was starting up; with no request of
    /// the plan in flight (reads of a check may be); while it worked on a
    /// `POST /v1/compact`; just after it had answered the step's request;
    /// with a write, delete or retention run in flight that was found
    /// after the restart to have taken effect; and the same found to have
    /// had none.
    pub kills_at_start_up: u64,
    pub kills_idle: u64,
    pub kills_in_compaction: u64,
    pub kills_after_answer: u64,
    pub kills_in_flight_with_effect: u64,
    pub kills_in_flight_without_effect: u64,
    /// Kills of any of these kinds at which a compaction the plan had
    /// asked for earlier, and not waited for, was still under way.
    pub kills_with_compaction_under_way: u64,
    /// Kills after which the disk, read with the server down, showed a
    /// compaction pass cut off, whoever had started it: staged segment
    /// files, a manifest temporary file, or a manifest with hot deletions
    /// pending. A lower bound.
    pub kills_cutting_a_pass: u64,
    /// Checks that could not be decided and were left out, each with a
    /// note of its own in the run's record.
    pub undecided_checks: u64,
}

/// What one run found.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct RunOutcome {
    pub violations: Vec<Violation>,
    pub deaths: Vec<Death>,
    pub stats: RunStats,
    /// Whether the armed crash point killed the server.
    pub failpoint_hit: bool,
}

impl RunOutcome {
    /// A run passes when no invariant was broken.
    pub fn passed(&self) -> bool {
        self.violations.is_empty()
    }
}

/// The run ends here; the reason is in the outcome's violations.
#[derive(Debug)]
struct Stop;

/// Whether the server is still running after a piece of work.
#[derive(Debug)]
enum Flow {
    Alive,
    /// The harness gave up on the step's request; the server is running.
    /// The request, if its outcome is in doubt, and whether to repeat it.
    Abandoned(Option<Cut>, bool),
    /// The server died (killed by the plan or by its crash point); the
    /// request it cut off, if its outcome is in doubt.
    Died(Option<Cut>),
}

/// A request whose outcome a death left in doubt, and how to send it again.
#[derive(Debug, Clone)]
struct Cut {
    in_doubt: InDoubt,
    request: Request,
    route: Option<Route>,
}

/// How a request ended.
#[derive(Debug)]
enum Sent {
    Answered(Reply),
    /// Answered completely, then the planned kill fell.
    AnsweredThenDied(Reply),
    /// The server died first. `in_doubt` is false when the request is known
    /// to have stored nothing (it was answered 503 before the kill).
    Died {
        in_doubt: bool,
    },
    /// The harness closed the connection before the answer; the server
    /// lives. Whether to send the request again later.
    Abandoned {
        resend: bool,
    },
}

/// What the plan does to a step's request while it is in flight.
#[derive(Debug, Clone, Copy)]
enum Interrupt {
    /// `kill -9` of the server this long after sending.
    Kill(PlannedKill),
    /// Close the connection this long after sending; the server lives.
    Abandon { delay_us: u64, resend: bool },
}

/// Where a kill by the harness landed, for the report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Landing {
    Idle,
    InCompaction,
    AfterAnswer,
    InFlight,
}

/// When a planned kill falls during a request.
#[derive(Debug, Clone, Copy)]
struct PlannedKill {
    step: usize,
    delay_us: u64,
}

struct Exec<'a> {
    plan: &'a Plan,
    settings: &'a RunSettings,
    data_dir: PathBuf,
    log_path: PathBuf,
    events: Option<std::fs::File>,
    started: Instant,
    server: Option<ServerProcess>,
    client: Client,
    port: u16,
    /// Length of the server log when the current process was started.
    log_offset: u64,
    /// Crash point armed in the current server process.
    armed: Option<String>,
    models: Vec<NamespaceModel>,
    /// A `POST /v1/compact` left in flight by the plan.
    background: Option<JoinHandle<Result<Reply, SendError>>>,
    /// Manifest generation of each namespace directory at the last check.
    generations: BTreeMap<Namespace, u64>,
    deaths_seen: usize,
    /// Unreadable span values planted in the hot store so far.
    planted: Vec<Planted>,
    /// Whether the run ends quietly, once that has been decided (see
    /// `Exec::quiet`).
    quiet_decided: Option<bool>,
    /// Whether the disk showed a compaction pass cut off when it was read
    /// after the last death, with the server down.
    pass_cut: bool,
    /// How long the steps of each kind took that ran undisturbed, in
    /// microseconds (see `Step::kind`).
    timed: BTreeMap<&'static str, Vec<u64>>,
    outcome: RunOutcome,
}

/// Executes a plan and returns what it found. The run's server is always
/// gone when this returns.
pub async fn execute(plan: &Plan, settings: &RunSettings) -> RunOutcome {
    let mut exec = match Exec::new(plan, settings) {
        Ok(exec) => exec,
        Err(error) => {
            return RunOutcome {
                violations: vec![Violation::general(
                    Invariant::Harness,
                    format!("the run could not be set up: {error}"),
                )],
                ..RunOutcome::default()
            };
        }
    };
    // A stop has already recorded its reason.
    if exec.run().await.is_err() {
        exec.add_disk_state_to_a_stop().await;
    }
    exec.finish()
}

impl<'a> Exec<'a> {
    fn new(plan: &'a Plan, settings: &'a RunSettings) -> std::io::Result<Self> {
        let data_dir = settings.work_dir.join("data");
        std::fs::create_dir_all(&data_dir)?;
        std::fs::write(settings.work_dir.join("plan.json"), plan.to_json())?;
        let events = std::fs::File::create(settings.work_dir.join("events.log"))?;
        let port = free_port()?;
        Ok(Self {
            plan,
            settings,
            data_dir,
            log_path: settings.work_dir.join("server.log"),
            events: Some(events),
            started: Instant::now(),
            server: None,
            client: Client::new(port),
            port,
            log_offset: 0,
            armed: None,
            models: plan
                .namespaces
                .iter()
                .cloned()
                .map(NamespaceModel::new)
                .collect(),
            background: None,
            generations: BTreeMap::new(),
            deaths_seen: 0,
            planted: Vec::new(),
            pass_cut: false,
            quiet_decided: None,
            timed: BTreeMap::new(),
            outcome: RunOutcome::default(),
        })
    }

    /// A run that stopped without having looked at the disk (the server
    /// did not come back, or answered 500) gets the state of its manifests
    /// added: a manifest that does not parse, or names a file that is
    /// gone, is often the reason, and is then reported as what it is. The
    /// server is stopped first, so that no compaction pass repairs or
    /// replaces a manifest before it is read.
    async fn add_disk_state_to_a_stop(&mut self) {
        let seen = |invariant| {
            self.outcome
                .violations
                .iter()
                .any(|violation| violation.invariant == invariant)
        };
        if seen(Invariant::Manifest) || seen(Invariant::Harness) {
            return;
        }
        self.server = None;
        let found = self.disk_checks(false).await;
        for violation in &found {
            self.event(&format!(
                "VIOLATION {:?} on disk after the stop: {}",
                violation.invariant, violation.detail
            ));
        }
        self.outcome.violations.extend(found);
    }

    fn finish(mut self) -> RunOutcome {
        if let Some(handle) = self.background.take() {
            handle.abort();
        }
        // Dropping the process kills it.
        self.server = None;
        self.outcome.stats.final_traces = self.models.iter().map(|m| m.live.len() as u64).sum();
        self.outcome.stats.final_spans = self.models.iter().map(NamespaceModel::live_spans).sum();
        let summary = format!(
            "run ended: {} violations, {} deaths",
            self.outcome.violations.len(),
            self.outcome.deaths.len()
        );
        self.event(&summary);
        self.outcome
    }

    /// Appends a line to the run's event log, for whoever debugs a failure.
    fn event(&mut self, text: &str) {
        let elapsed = self.started.elapsed().as_millis();
        if let Some(events) = &mut self.events {
            let _ = writeln!(events, "[{elapsed:>7} ms] {text}");
        }
    }

    /// Records a violation and ends the run.
    fn fail(&mut self, violation: Violation) -> Stop {
        self.event(&format!(
            "VIOLATION {:?}: {}",
            violation.invariant, violation.detail
        ));
        self.outcome.violations.push(violation);
        Stop
    }

    fn fail_availability(&mut self, detail: String) -> Stop {
        let tail = self.log_tail();
        self.fail(Violation::general(
            Invariant::Availability,
            format!("{detail}; end of the server log: {tail}"),
        ))
    }

    fn log_tail(&self) -> String {
        let text = log_since(&self.log_path, self.log_offset);
        let start = text.len().saturating_sub(LOG_TAIL_BYTES);
        let start = (start..text.len())
            .find(|index| text.is_char_boundary(*index))
            .unwrap_or(text.len());
        text[start..].trim().replace('\n', " | ")
    }

    async fn run(&mut self) -> Result<(), Stop> {
        let plan = self.plan;
        self.start_server(plan.mode.failpoint_spec())?;
        self.wait_ready().await?;
        for (index, step) in plan.steps.iter().enumerate() {
            if self.quiet() && *step != Step::Verify {
                self.event(&format!("step {index} is left out: the run ends quietly"));
                continue;
            }
            self.run_step(index).await?;
        }
        // A crash point can still fall during the final settling; after the
        // recovery the settling starts again, and no crash point is armed
        // any more.
        loop {
            match self.finale().await? {
                Flow::Alive | Flow::Abandoned(..) => break,
                Flow::Died(cut) => self.recover(cut).await?,
            }
        }
        if let PlanMode::Failpoint { name, nth } = &plan.mode
            && !self.outcome.failpoint_hit
        {
            return Err(self.fail(Violation::general(
                Invariant::FailpointNotReached,
                format!(
                    "the server never reported reaching crash point {name} for the {nth}. time: either the server no longer passes that point where it did, or the plan does not take it there"
                ),
            )));
        }
        self.check_quarantine().await
    }

    /// One step of the plan, with what the plan does to it, and the
    /// recovery if the server died in it.
    async fn run_step(&mut self, index: usize) -> Result<(), Stop> {
        let interrupt = self.interrupt_at(index);
        let started = Instant::now();
        match self.step(index, interrupt).await? {
            Flow::Alive => {
                // Only a step nothing was done to shows how long its kind
                // takes; a compaction left in flight shows nothing.
                let timed =
                    interrupt.is_none() && self.plan.steps[index] != Step::Compact { wait: false };
                if timed {
                    self.timed
                        .entry(self.plan.steps[index].kind())
                        .or_default()
                        .push(started.elapsed().as_micros() as u64);
                }
                Ok(())
            }
            Flow::Died(cut) => {
                let landing = self.kill_landing(index);
                let effects = self.outcome.stats.in_doubt_took_effect;
                let recovered = self.recover(cut).await;
                let took_effect = self.outcome.stats.in_doubt_took_effect > effects;
                self.count_kill(landing, took_effect);
                if landing.is_some() && self.pass_cut {
                    self.outcome.stats.kills_cutting_a_pass += 1;
                }
                recovered
            }
            Flow::Abandoned(cut, resend) => self.settle_abandoned(cut, resend).await,
        }
    }

    /// Where the kill that just ended step `index` landed; `None` when the
    /// server died at its crash point instead.
    fn kill_landing(&mut self, index: usize) -> Option<Landing> {
        let death = self.outcome.deaths.last()?;
        if !death.cause.starts_with("kill -9") {
            return None;
        }
        let landing = match (&self.plan.steps[index], death.request.as_str()) {
            (Step::Verify, _) | (_, "none") => Landing::Idle,
            (_, "answered before the kill") => Landing::AfterAnswer,
            (Step::Compact { .. }, _) => Landing::InCompaction,
            _ => Landing::InFlight,
        };
        let compacting = self
            .background
            .as_ref()
            .is_some_and(|compaction| !compaction.is_finished());
        self.outcome.stats.kills_with_compaction_under_way += u64::from(compacting);
        Some(landing)
    }

    fn count_kill(&mut self, landing: Option<Landing>, took_effect: bool) {
        let stats = &mut self.outcome.stats;
        match landing {
            None => {}
            Some(Landing::Idle) => stats.kills_idle += 1,
            Some(Landing::InCompaction) => stats.kills_in_compaction += 1,
            Some(Landing::AfterAnswer) => stats.kills_after_answer += 1,
            Some(Landing::InFlight) if took_effect => stats.kills_in_flight_with_effect += 1,
            Some(Landing::InFlight) => stats.kills_in_flight_without_effect += 1,
        }
    }

    /// The delay of a kill or an abandonment of this step: the plan's
    /// point in the typical time of such a step, once one has been timed
    /// in this run, and the plan's fixed delay otherwise.
    fn delay_us(&self, index: usize, fixed_us: u64, of_typical: Option<u32>) -> u64 {
        let Some(thousandths) = of_typical else {
            return fixed_us;
        };
        let step = &self.plan.steps[index];
        let typical_us = match self.timed.get(step.kind()) {
            Some(times) => {
                let mut sorted = times.clone();
                sorted.sort_unstable();
                sorted[sorted.len() / 2]
            }
            // Nothing of the kind has been timed yet. A compaction is
            // worth a guess, so that the kill falls into the pass; other
            // steps keep the plan's fixed delay.
            None if matches!(step, Step::Compact { .. }) => UNTIMED_COMPACTION_US,
            None => return fixed_us,
        };
        typical_us.saturating_mul(u64::from(thousandths)) / 1_000
    }

    /// Whether the run has reached its quiet end (see `Plan::quiet_end`):
    /// the plan asks for one, its last death lies behind, and something
    /// acknowledged was live at that moment. The last is decided once,
    /// when the death has been recovered from: a run whose deletes had
    /// emptied the store, or whose only writes were cut off, goes on
    /// writing instead, because a quiet end there would leave a run that
    /// compares nothing.
    fn quiet(&mut self) -> bool {
        let last_death_behind = match self.plan.mode {
            PlanMode::Failpoint { .. } => self.outcome.failpoint_hit,
            PlanMode::Random => self.deaths_seen >= self.plan.kills.len(),
        };
        if !self.plan.quiet_end || !last_death_behind {
            return false;
        }
        let something_live = self.models.iter().any(|model| model.live_spans() > 0);
        *self.quiet_decided.get_or_insert(something_live)
    }

    /// What the plan does to the request of this step: a kill, or giving up
    /// on it while the server keeps running, or nothing.
    fn interrupt_at(&self, index: usize) -> Option<Interrupt> {
        let kill = self
            .plan
            .kills
            .iter()
            .find(|kill| kill.step == index)
            .map(|kill| {
                Interrupt::Kill(PlannedKill {
                    step: index,
                    delay_us: self.delay_us(index, kill.delay_us, kill.of_typical),
                })
            });
        let abandon = self
            .plan
            .abandons
            .iter()
            .filter(|_| !self.settings.lacks.abandon_safety)
            .find(|abandon| abandon.step == index)
            .map(|abandon| Interrupt::Abandon {
                delay_us: self.delay_us(index, abandon.delay_us, abandon.of_typical),
                resend: abandon.resend,
            });
        kill.or(abandon)
    }

    /// The harness binary, for the child processes the harness runs besides
    /// the server.
    fn harness_path(&self) -> PathBuf {
        match &self.settings.exe {
            ServerExe::Harness(path) => path.clone(),
            ServerExe::External(_) => crate::server::harness_exe(),
        }
    }
}

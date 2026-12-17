//! The plan of one run: everything the harness will do to its server,
//! decided from the run's seed before the server is started.
//!
//! The same mode and seed always give the same plan, byte for byte, which is
//! what makes a failed run reproducible: the reproduction command in the
//! report rebuilds this plan. What a seed cannot pin down is the instant
//! inside the server at which a `kill -9` lands; only the step and the delay
//! after sending its request are fixed. Crash-point runs do not have that
//! slack: the server kills itself at the n-th arrival at a named point.

use chrono::{DateTime, Utc};
use serde::Serialize;
use std::collections::BTreeSet;
use tracelake_core::Span;

use crate::otlp::Encoding;
use crate::rng::Rng;
use crate::server::ServerEnv;
use crate::spans::{
    Family, Namespace, Seat, json_span, otlp_span, revised, start_in_slot, trace_id,
};

/// The crash points of `tracelake_compact::failpoint`, with the largest
/// arrival number a plan arms each with. A crash-point plan ends with
/// [`TRIGGER_ROUNDS`] rounds that each reach every point several times
/// (see [`Planner::trigger_round`]), so every number up to these is reached
/// before the plan ends.
pub const FAILPOINTS: [(&str, u64); 4] = [
    (tracelake_compact::failpoint::AFTER_SEGMENT_CREATE, 5),
    (tracelake_compact::failpoint::AFTER_MANIFEST_PUBLISH, 10),
    (tracelake_compact::failpoint::BEFORE_HOT_KEY_DELETE, 5),
    (tracelake_compact::failpoint::RETENTION_REWRITE_MIDWAY, 9),
];

/// Rounds of "write, compact, write, compact, delete, compact" at the end
/// of a crash-point plan.
const TRIGGER_ROUNDS: usize = 3;

/// The version of the generator of random plans (see
/// `Plan::random_of_version`). A regression seed is recorded with the
/// version it failed under.
pub const PLAN_VERSION: u32 = 3;

/// Random streams of a seed that say where in its step a kill or an
/// abandonment falls. They are apart from the plan's main stream, so a
/// plan of version 2 has the steps, kills and recoveries of version 1.
const STREAM_KILL_MOMENT: u64 = 0x6b69_6c6c_0000_0001;
const STREAM_ABANDON_MOMENT: u64 = 0x6b69_6c6c_0000_0002;

/// The random stream that chooses the steps of the kills from version 3
/// on, and how much likelier than any other step a compaction with work to
/// do is chosen. Compaction is where the dangerous windows are; with this
/// weight about a third of the kills of the random part fall into a pass
/// that is writing segments, publishing, deleting hot keys or rewriting.
const STREAM_KILL_STEPS: u64 = 0x6b69_6c6c_0000_0003;
const WORKING_COMPACTION_WEIGHT: u64 = 9;

/// The highest moment of a kill of a compaction from version 3 on, in
/// thousandths of the typical time of a pass: nearly all of them fall
/// inside the pass.
const COMPACTION_MOMENT_MAX: u64 = 1_100;

/// Out of a hundred kills, how many keep the delay drawn with a uniform
/// order of magnitude, and the highest moment of the others, in
/// thousandths of the step's typical time.
const KEEP_DELAY_PERCENT: u64 = 20;
const MOMENT_MAX: u64 = 1_300;

/// The thousandths of a step's typical time that count as close around its
/// end.
const MOMENT_NEAR_END: (u64, u64) = (800, 1_100);

/// Out of a hundred plans, how many are drawn to end quietly (see
/// `Plan::quiet_end`). Of the random plans drawn, those whose last kill
/// lies in the first half of the plan do not, which leaves about one
/// random plan in six.
const QUIET_RANDOM_PERCENT: u64 = 25;
const QUIET_FAILPOINT_PERCENT: u64 = 50;

/// The random stream that decides whether a plan ends quietly. Quiet ends
/// were added after regression seeds had been recorded, so the decision
/// does not draw from the plan's main stream, which would have changed
/// every plan. The stream's number was also picked so that none of the
/// random seeds recorded until then is among the quiet ones: they keep the
/// runs they were recorded with.
const QUIET_STREAM: u64 = 0x7175_6965_7400_0003;

/// Steps of a random plan, fewest and most.
const RANDOM_STEPS: (u64, u64) = (14, 40);

/// Random steps before the trigger rounds of a crash-point plan.
const FAILPOINT_PREFIX_STEPS: (u64, u64) = (4, 12);

/// Random steps after the trigger rounds of a crash-point plan.
const FAILPOINT_SUFFIX_STEPS: (u64, u64) = (2, 6);

/// Most spans of one trace sent in one batch.
const MAX_CHUNK_SPANS: u64 = 8;

/// Longest delay between sending a request and killing the server, in
/// microseconds, by how long such a request usually takes on a debug build.
const KILL_DELAY_WRITE_US: u64 = 150_000;
const KILL_DELAY_DELETE_US: u64 = 60_000;
const KILL_DELAY_COMPACT_US: u64 = 600_000;
const KILL_DELAY_VERIFY_US: u64 = 300_000;

/// Page sizes of the searches that list every trace. Small pages make every
/// check follow cursors; the large one reads the namespace in one page.
const SEARCH_PAGE_SIZES: [usize; 4] = [3, 7, 20, 200];

/// Longest wait before a server is killed again while it starts up.
const STARTUP_KILL_MAX_MS: u64 = 1_500;

/// What kind of run a plan is for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanMode {
    /// The harness kills the server at moments chosen by the seed.
    Random,
    /// The server kills itself the `nth` time it reaches crash point `name`.
    Failpoint { name: String, nth: u64 },
}

impl PlanMode {
    /// The value of `TRACELAKE_FAILPOINT` for the run's first server.
    pub fn failpoint_spec(&self) -> Option<String> {
        match self {
            PlanMode::Random => None,
            PlanMode::Failpoint { name, nth } => Some(format!("{name}:{nth}")),
        }
    }
}

/// How a span batch is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Route {
    /// `POST /v1/spans`.
    Json,
    /// `POST /otlp/v1/traces`.
    Otlp { encoding: Encoding, gzip: bool },
}

impl Route {
    /// The family of the spans this route carries.
    pub fn family(self) -> Family {
        match self {
            Route::Json => Family::Json,
            Route::Otlp { .. } => Family::Otlp,
        }
    }

    /// A short name for logs and the report.
    pub fn label(self) -> &'static str {
        match self {
            Route::Json => "JSON",
            Route::Otlp {
                encoding: Encoding::Protobuf,
                gzip: false,
            } => "OTLP protobuf",
            Route::Otlp {
                encoding: Encoding::Protobuf,
                gzip: true,
            } => "OTLP protobuf gzip",
            Route::Otlp {
                encoding: Encoding::Json,
                gzip: false,
            } => "OTLP JSON",
            Route::Otlp {
                encoding: Encoding::Json,
                gzip: true,
            } => "OTLP JSON gzip",
        }
    }
}

/// Why a batch is written; all kinds are sent and checked the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteKind {
    /// The first spans of new traces, or the next spans of traces that
    /// arrive in several batches.
    New,
    /// More spans for a trace that was complete, often long after it was
    /// compacted; some start late enough to move the trace past a retention
    /// cutoff.
    Late,
    /// Spans sent before, sent again unchanged. This must change nothing.
    Resend,
    /// New versions of stored spans: same ids and start time, other content.
    Update,
}

/// One thing the harness does to the server.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum Step {
    /// Send a span batch into one namespace.
    Write {
        kind: WriteKind,
        namespace: usize,
        route: Route,
        spans: Vec<Span>,
    },
    /// `POST /v1/compact`. With `wait` the harness reads the answer before
    /// the next step; without, the request stays in flight while the next
    /// steps run.
    Compact { wait: bool },
    /// `DELETE` one trace.
    Delete { namespace: usize, trace_id: String },
    /// `POST /v1/retention` with this cutoff.
    Retention {
        namespace: usize,
        before: DateTime<Utc>,
    },
    /// Check every invariant against the running server, without a kill.
    Verify,
}

impl Step {
    /// A short name for logs and the report.
    pub fn label(&self) -> String {
        match self {
            Step::Write {
                kind, route, spans, ..
            } => {
                let kind = match kind {
                    WriteKind::New => "write",
                    WriteKind::Late => "late write",
                    WriteKind::Resend => "re-send",
                    WriteKind::Update => "update",
                };
                format!("{kind} of {} spans ({})", spans.len(), route.label())
            }
            Step::Compact { wait: true } => "POST /v1/compact".to_string(),
            Step::Compact { wait: false } => "POST /v1/compact left in flight".to_string(),
            Step::Delete { .. } => "DELETE trace".to_string(),
            Step::Retention { .. } => "POST /v1/retention".to_string(),
            Step::Verify => "verification".to_string(),
        }
    }

    /// The kind of the step, for timing: steps of one kind take about the
    /// same time.
    pub fn kind(&self) -> &'static str {
        match self {
            Step::Write { .. } => "write",
            Step::Compact { .. } => "compact",
            Step::Delete { .. } => "delete",
            Step::Retention { .. } => "retention",
            Step::Verify => "verify",
        }
    }

    fn kill_delay_max_us(&self) -> u64 {
        match self {
            Step::Write { .. } => KILL_DELAY_WRITE_US,
            Step::Compact { .. } => KILL_DELAY_COMPACT_US,
            Step::Delete { .. } | Step::Retention { .. } => KILL_DELAY_DELETE_US,
            Step::Verify => KILL_DELAY_VERIFY_US,
        }
    }
}

/// A moment at which the harness kills the server with `kill -9`: the
/// step's request is sent, and some time later the server is killed,
/// whether or not it has answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct KillPoint {
    pub step: usize,
    /// Microseconds between sending and the kill, when `of_typical` is
    /// not set or cannot be used yet.
    pub delay_us: u64,
    /// When set: the kill comes this many thousandths into the time a
    /// step of this kind has typically taken in the run so far (its
    /// median), so that it lands while the server is at work on the
    /// request; above 1000 it lands after the answer. Until a step of the
    /// kind has been timed, `delay_us` is used. Plans of version 1 never
    /// set it; it is left out of their JSON.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub of_typical: Option<u32>,
}

/// A request the harness gives up on, as a client whose own timeout fired
/// would: the step's request is sent, and `delay_us` microseconds later the
/// harness closes the connection without waiting for the answer. The server
/// stays up. Like a request cut off by a kill, the request is then in
/// doubt, and is settled by reading what it touched.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AbandonPoint {
    pub step: usize,
    pub delay_us: u64,
    /// As for a kill: see `KillPoint::of_typical`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub of_typical: Option<u32>,
    /// Send the request again once its first outcome has been read.
    pub resend: bool,
}

/// What the harness does after a death of the server, before it goes on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Recovery {
    /// Send the request that the death cut off again, as a retrying client
    /// would, once its first outcome has been read and checked.
    pub resend: bool,
    /// Start the server and kill it again after this many milliseconds,
    /// while it is still starting up, before the restart that counts.
    pub startup_kill_ms: Option<u64>,
    /// Put an undecodable span into the hot store while the server is down.
    pub plant_unreadable: bool,
}

/// Everything one run does.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Plan {
    pub mode: PlanMode,
    pub seed: u64,
    pub env: ServerEnv,
    pub namespaces: Vec<Namespace>,
    pub steps: Vec<Step>,
    /// Kills by the harness, ordered by step. Empty for a crash-point plan,
    /// whose one death is the server's own.
    pub kills: Vec<KillPoint>,
    /// Requests the harness abandons while the server stays up, ordered by
    /// step; never on a step that has a kill.
    pub abandons: Vec<AbandonPoint>,
    /// One entry per death of the server, in order.
    pub recoveries: Vec<Recovery>,
    /// Page size of the searches that list every trace.
    pub search_page: usize,
    /// Whether the run ends quietly: after its last death (the crash point,
    /// or the last planned kill) no step writes, deletes or compacts any
    /// more. Only verifications follow, and the final settling. What the
    /// death left half done, a rewrite of segments after a delete above
    /// all, must then be finished by the server's recovery alone, and not
    /// on the way by the next ordinary write to the same namespace. Left
    /// out of the JSON when false, so that the plans of seeds recorded
    /// before this existed keep their fingerprints.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub quiet_end: bool,
}

impl Plan {
    /// The plan of a random kill run.
    pub fn random(seed: u64) -> Self {
        Self::random_of_version(seed, PLAN_VERSION)
    }

    /// The plan of a random kill run as version `version` of the
    /// generator built it. A seed recorded with an older version stands
    /// for the run of that version, so it is replayed with it.
    ///
    /// Version 1 drew every kill and abandonment as a time after sending
    /// with a uniform order of magnitude, which put half of them into the
    /// first millisecond, before the server had read the request. Version
    /// 2 keeps that for a fifth of them and puts the others at a point of
    /// the time such a step typically takes (see `moment`). Version 3
    /// also chooses the killed steps anew, with a compaction that has work
    /// to do several times as likely as another step, and places every
    /// kill of a compaction inside its pass.
    pub fn random_of_version(seed: u64, version: u32) -> Self {
        let mut planner = Planner::new(seed, random_env);
        let steps = planner.rng.range(RANDOM_STEPS.0, RANDOM_STEPS.1);
        planner.random_steps(steps);
        if version >= 3 && planner.nothing_live() {
            // A plan whose deletes have emptied every namespace by its
            // last step would end with nothing to compare.
            planner.write_new();
        }
        let mut kills = planner.kill_points();
        if version >= 3 {
            kills = planner.kills_toward_compaction(kills.len());
        }
        let abandons = planner.abandon_points(&kills);
        let mut plan = planner.finish(PlanMode::Random, kills, true);
        plan.abandons = abandons;
        // A quiet end after a kill near the start would leave a run that
        // has written next to nothing; only a plan whose last kill lies in
        // its second half may end quietly.
        let last_kill = plan.kills.iter().map(|kill| kill.step).max();
        let late = last_kill.is_some_and(|last| last * 2 >= plan.steps.len());
        plan.quiet_end = late && ends_quietly(seed, QUIET_RANDOM_PERCENT);
        if version >= 2 {
            let compaction = |step: usize| matches!(plan.steps[step], Step::Compact { .. });
            for kill in &mut plan.kills {
                let place = Place {
                    step: kill.step,
                    compaction: compaction(kill.step),
                    inside_the_pass: version >= 3,
                };
                kill.of_typical = moment(seed, STREAM_KILL_MOMENT, place);
            }
            for abandon in &mut plan.abandons {
                let place = Place {
                    step: abandon.step,
                    compaction: compaction(abandon.step),
                    inside_the_pass: false,
                };
                abandon.of_typical = moment(seed, STREAM_ABANDON_MOMENT, place);
            }
        }
        plan
    }

    /// The plan of a run that dies at crash point `name`. Returns `None`
    /// for a name that is not a crash point.
    pub fn failpoint(name: &str, seed: u64) -> Option<Self> {
        let (name, max_nth) = FAILPOINTS.iter().find(|(known, _)| *known == name)?;
        let mut planner = Planner::new(seed, failpoint_env);
        let nth = planner.rng.range(1, *max_nth);
        let prefix = planner
            .rng
            .range(FAILPOINT_PREFIX_STEPS.0, FAILPOINT_PREFIX_STEPS.1);
        planner.random_steps(prefix);
        for _ in 0..TRIGGER_ROUNDS {
            planner.trigger_round();
        }
        let suffix = planner
            .rng
            .range(FAILPOINT_SUFFIX_STEPS.0, FAILPOINT_SUFFIX_STEPS.1);
        planner.random_steps(suffix);
        let mode = PlanMode::Failpoint {
            name: (*name).to_string(),
            nth,
        };
        let mut plan = planner.finish(mode, Vec::new(), false);
        plan.quiet_end = ends_quietly(seed, QUIET_FAILPOINT_PERCENT);
        Some(plan)
    }

    /// The plan of a self-test run: a fixed shape that has acknowledged spans
    /// both in a segment and in the hot store when the server is killed the
    /// first time, and deletes a trace and writes more between the first
    /// kill and the second, so that each kind of damage the self-test does
    /// to the data directory has something to destroy. Both kills fall on
    /// an idle server, and compaction only runs where the plan says.
    pub fn self_test(seed: u64) -> Self {
        let mut planner = Planner::new(seed, |_| ServerEnv {
            compact_interval_ms: 0,
            manifest_lease_ms: 200,
            orphan_grace_ms: 50,
            compact_max_spans: None,
            compact_max_segments: None,
        });
        planner.namespaces.truncate(1);
        let first = planner.whole_traces(2);
        planner.whole_traces(2);
        planner.steps.push(Step::Compact { wait: true });
        planner.whole_traces(2);
        planner.whole_traces(1);
        let first_kill = planner.steps.len();
        planner.steps.push(Step::Verify);
        planner.delete_trace(first);
        planner.whole_traces(2);
        planner.steps.push(Step::Compact { wait: true });
        let second_kill = planner.steps.len();
        planner.steps.push(Step::Verify);
        planner.whole_traces(1);
        planner.steps.push(Step::Verify);
        let kills = vec![
            KillPoint {
                step: first_kill,
                delay_us: 0,
                of_typical: None,
            },
            KillPoint {
                step: second_kill,
                delay_us: 0,
                of_typical: None,
            },
        ];
        let mut plan = planner.finish(PlanMode::Random, kills, false);
        plan.recoveries.fill(Recovery {
            resend: false,
            startup_kill_ms: None,
            plant_unreadable: false,
        });
        plan
    }

    /// The plan as JSON, for `--print-plan` and for comparing two plans.
    pub fn to_json(&self) -> String {
        serde_json::to_string_pretty(self).unwrap_or_else(|error| format!("plan: {error}"))
    }

    /// A fingerprint of the whole plan: 64-bit FNV-1a over its JSON. Two
    /// plans with the same fingerprint do the same things. A regression
    /// seed is recorded with it, so that a change to the plan generator
    /// that would quietly turn the seed into another run is noticed.
    pub fn fingerprint(&self) -> String {
        format!("{:#018x}", crate::rng::hash_text(&self.to_json()))
    }

    /// Spans in all of the plan's batches.
    pub fn planned_spans(&self) -> usize {
        self.steps
            .iter()
            .map(|step| match step {
                Step::Write { spans, .. } => spans.len(),
                _ => 0,
            })
            .sum()
    }
}

/// The step a kill or an abandonment is on, for `moment`.
#[derive(Debug, Clone, Copy)]
struct Place {
    step: usize,
    compaction: bool,
    inside_the_pass: bool,
}

/// Where in the typical time of its step a kill or an abandonment falls,
/// in thousandths, or `None` for the fifth that keep their drawn delay.
/// The highest values lie past the typical end of the step, so that some
/// kills follow the answer closely.
///
/// A compaction does its work all along the request, so its kills are
/// spread evenly over it. A write, a delete or a retention run takes effect
/// in one step shortly before its answer (the hot store makes the batch
/// durable, then the server answers), so half of their kills are drawn
/// close around the typical end of the request, where a kill can fall
/// between the two.
///
/// From version 3 on every kill of a compaction is placed, and inside the
/// pass (`inside_the_pass`).
fn moment(seed: u64, stream: u64, place: Place) -> Option<u32> {
    let Place {
        step, compaction, ..
    } = place;
    let mut rng = Rng::derive(seed, stream, step as u64);
    if compaction && place.inside_the_pass {
        return Some(rng.range(0, COMPACTION_MOMENT_MAX) as u32);
    }
    if rng.chance(KEEP_DELAY_PERCENT) {
        return None;
    }
    let (low, high) = match (compaction, rng.weighted(&[30, 50, 20])) {
        (true, _) => (0, MOMENT_MAX),
        (false, 0) => (0, MOMENT_NEAR_END.0 - 1),
        (false, 1) => MOMENT_NEAR_END,
        (false, _) => (MOMENT_NEAR_END.1 + 1, MOMENT_MAX),
    };
    Some(rng.range(low, high) as u32)
}

/// For every step, whether it is a compaction that has something to do:
/// a write, a delete or a retention run lies between it and the compaction
/// before it. (Background compaction, where it is on, may have done part
/// of that work already.)
pub fn compactions_with_work(steps: &[Step]) -> Vec<bool> {
    let mut pending = false;
    steps
        .iter()
        .map(|step| match step {
            Step::Compact { .. } => std::mem::take(&mut pending),
            Step::Verify => false,
            Step::Write { .. } | Step::Delete { .. } | Step::Retention { .. } => {
                pending = true;
                false
            }
        })
        .collect()
}

fn ends_quietly(seed: u64, percent: u64) -> bool {
    Rng::derive(seed, QUIET_STREAM, 0).chance(percent)
}

fn random_env(rng: &mut Rng) -> ServerEnv {
    ServerEnv {
        compact_interval_ms: [0, 25, 60, 150, 400][rng.weighted(&[40, 10, 15, 20, 15])],
        manifest_lease_ms: *rng.pick(&[200, 400, 800]),
        orphan_grace_ms: [1, 50, 300, 1500][rng.weighted(&[30, 30, 30, 10])],
        compact_max_spans: rng.chance(30).then(|| rng.range(4, 40)),
        compact_max_segments: rng.chance(15).then(|| rng.range(1, 3)),
    }
}

/// A crash-point run keeps the segment count of a pass unbounded, so that
/// the trigger rounds reach their points as often as [`FAILPOINTS`] assumes.
fn failpoint_env(rng: &mut Rng) -> ServerEnv {
    ServerEnv {
        compact_interval_ms: [0, 60, 200][rng.weighted(&[50, 25, 25])],
        manifest_lease_ms: *rng.pick(&[200, 400, 800]),
        orphan_grace_ms: [1, 50, 300][rng.weighted(&[34, 33, 33])],
        compact_max_spans: rng.chance(20).then(|| rng.range(4, 40)),
        compact_max_segments: None,
    }
}

/// A trace as the plan has written it so far, assuming every write lands.
struct PlannedTrace {
    namespace: usize,
    trace_no: u32,
    trace_id: String,
    /// Spans the trace is meant to have before it counts as complete.
    target_spans: u32,
    /// The current version of every span sent, with its family.
    spans: Vec<(Span, Family)>,
    /// Deleted or expired by an earlier step: no later step writes to it.
    gone: bool,
}

impl PlannedTrace {
    fn latest_start(&self) -> Option<DateTime<Utc>> {
        self.spans.iter().map(|(span, _)| span.start_time).max()
    }

    fn writable(&self) -> bool {
        !self.gone
    }
}

struct Planner {
    rng: Rng,
    seed: u64,
    env: ServerEnv,
    namespaces: Vec<Namespace>,
    traces: Vec<PlannedTrace>,
    steps: Vec<Step>,
    /// Number of the next new trace; trace numbers are unique in a run, so
    /// every trace has its own slot on the time line.
    next_trace_no: u32,
    revision: u32,
}

impl Planner {
    fn new(seed: u64, env: impl Fn(&mut Rng) -> ServerEnv) -> Self {
        let mut rng = Rng::new(seed);
        let env = env(&mut rng);
        let mut namespaces = vec![Namespace {
            tenant_id: "chaos".to_string(),
            namespace: "alpha".to_string(),
        }];
        if rng.chance(50) {
            namespaces.push(Namespace {
                tenant_id: "chaos".to_string(),
                namespace: "beta".to_string(),
            });
        }
        Self {
            rng,
            seed,
            env,
            namespaces,
            traces: Vec::new(),
            steps: Vec::new(),
            next_trace_no: 1,
            revision: 0,
        }
    }

    fn finish(mut self, mode: PlanMode, kills: Vec<KillPoint>, may_plant: bool) -> Plan {
        let deaths = kills.len().max(1);
        let recoveries = (0..deaths)
            .map(|_| Recovery {
                resend: self.rng.chance(50),
                startup_kill_ms: self
                    .rng
                    .chance(15)
                    .then(|| self.rng.range(0, STARTUP_KILL_MAX_MS)),
                plant_unreadable: may_plant && self.rng.chance(20),
            })
            .collect();
        Plan {
            mode,
            seed: self.seed,
            env: self.env,
            namespaces: self.namespaces,
            steps: self.steps,
            kills,
            abandons: Vec::new(),
            recoveries,
            search_page: *self.rng.pick(&SEARCH_PAGE_SIZES),
            quiet_end: false,
        }
    }

    /// One to three kill points on distinct steps, each with a delay whose
    /// order of magnitude is uniform, so the first microseconds of a request
    /// are hit as often as its end.
    fn kill_points(&mut self) -> Vec<KillPoint> {
        let wanted = 1 + self.rng.weighted(&[50, 35, 15]);
        let mut steps = BTreeSet::new();
        while steps.len() < wanted.min(self.steps.len()) {
            steps.insert(self.rng.index(self.steps.len()));
        }
        steps
            .into_iter()
            .map(|step| KillPoint {
                step,
                delay_us: self.rng.log_uniform(self.steps[step].kill_delay_max_us()),
                of_typical: None,
            })
            .collect()
    }

    /// The kills of version 3: as many as `kill_points` drew, on steps
    /// chosen again from a stream of their own, a compaction that has
    /// something to compact `WORKING_COMPACTION_WEIGHT` times as likely
    /// as any other step.
    fn kills_toward_compaction(&self, count: usize) -> Vec<KillPoint> {
        let mut rng = Rng::derive(self.seed, STREAM_KILL_STEPS, 0);
        let weights: Vec<u64> = compactions_with_work(&self.steps)
            .into_iter()
            .map(|working| {
                if working {
                    WORKING_COMPACTION_WEIGHT
                } else {
                    1
                }
            })
            .collect();
        let mut steps = BTreeSet::new();
        while steps.len() < count.min(self.steps.len()) {
            steps.insert(rng.weighted(&weights));
        }
        steps
            .into_iter()
            .map(|step| KillPoint {
                step,
                delay_us: rng.log_uniform(self.steps[step].kill_delay_max_us()),
                of_typical: None,
            })
            .collect()
    }

    /// Up to two requests to abandon, on steps that send a request and have
    /// no kill.
    fn abandon_points(&mut self, kills: &[KillPoint]) -> Vec<AbandonPoint> {
        let wanted = self.rng.weighted(&[40, 40, 20]);
        let candidates: Vec<usize> = (0..self.steps.len())
            .filter(|step| {
                !matches!(
                    self.steps[*step],
                    Step::Verify | Step::Compact { wait: false }
                ) && kills.iter().all(|kill| kill.step != *step)
            })
            .collect();
        let mut steps = BTreeSet::new();
        while steps.len() < wanted.min(candidates.len()) {
            steps.insert(*self.rng.pick(&candidates));
        }
        steps
            .into_iter()
            .map(|step| AbandonPoint {
                step,
                delay_us: self.rng.log_uniform(self.steps[step].kill_delay_max_us()),
                of_typical: None,
                resend: self.rng.chance(50),
            })
            .collect()
    }

    fn random_steps(&mut self, count: u64) {
        for _ in 0..count {
            if self.steps.is_empty() {
                self.write_new();
                continue;
            }
            // Explicit compaction matters most when nothing compacts in the
            // background.
            let compact = if self.env.compact_interval_ms == 0 {
                16
            } else {
                8
            };
            match self.rng.weighted(&[30, 10, 8, 8, compact, 9, 5, 3]) {
                0 => self.write_new(),
                1 => self.write_late(),
                2 => self.write_resend(),
                3 => self.write_update(),
                4 => {
                    let wait = self.rng.chance(70);
                    self.steps.push(Step::Compact { wait });
                }
                5 => self.delete(),
                6 => self.retention(),
                _ => self.steps.push(Step::Verify),
            }
        }
    }

    fn route(&mut self) -> Route {
        if self.rng.chance(50) {
            return Route::Json;
        }
        self.otlp_route()
    }

    fn otlp_route(&mut self) -> Route {
        Route::Otlp {
            encoding: if self.rng.chance(50) {
                Encoding::Protobuf
            } else {
                Encoding::Json
            },
            gzip: self.rng.chance(30),
        }
    }

    fn same_family_route(&mut self, family: Family) -> Route {
        match family {
            Family::Json => Route::Json,
            Family::Otlp => self.otlp_route(),
        }
    }

    fn new_trace(&mut self, namespace: usize) -> usize {
        let trace_no = self.next_trace_no;
        self.next_trace_no += 1;
        let target_spans = match self.rng.weighted(&[15, 50, 30, 5]) {
            0 => 1,
            1 => self.rng.range(2, 6),
            2 => self.rng.range(7, 20),
            _ => self.rng.range(30, 60),
        } as u32;
        self.traces.push(PlannedTrace {
            namespace,
            trace_no,
            trace_id: trace_id(self.seed, namespace, trace_no),
            target_spans,
            spans: Vec::new(),
            gone: false,
        });
        self.traces.len() - 1
    }

    /// Generates the next `count` spans of a trace, starting in slot
    /// `slot_no` of the time line, and records them as sent.
    fn next_spans(&mut self, trace: usize, count: u32, family: Family, slot_no: u32) -> Vec<Span> {
        let namespace = self.namespaces[self.traces[trace].namespace].clone();
        let trace_id = self.traces[trace].trace_id.clone();
        let trace_no = self.traces[trace].trace_no;
        let mut spans = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let seat = Seat {
                namespace: &namespace,
                trace_id: &trace_id,
                trace_no,
                span_no: self.traces[trace].spans.len() as u32 + 1,
                start_ns: start_in_slot(&mut self.rng, slot_no),
            };
            let span = match family {
                Family::Json => json_span(&mut self.rng, &seat),
                Family::Otlp => otlp_span(&mut self.rng, &seat),
            };
            self.traces[trace].spans.push((span.clone(), family));
            spans.push(span);
        }
        spans
    }

    /// The first spans of one to three traces of one namespace: new traces,
    /// or the next part of traces that are not complete yet.
    fn write_new(&mut self) {
        let namespace = self.rng.index(self.namespaces.len());
        let route = self.route();
        let mut spans = Vec::new();
        let mut chosen = BTreeSet::new();
        for _ in 0..self.rng.range(1, 3) {
            let unfinished: Vec<usize> = (0..self.traces.len())
                .filter(|index| {
                    let trace = &self.traces[*index];
                    trace.namespace == namespace
                        && trace.writable()
                        && (trace.spans.len() as u32) < trace.target_spans
                        && !chosen.contains(index)
                })
                .collect();
            let trace = if !unfinished.is_empty() && self.rng.chance(60) {
                *self.rng.pick(&unfinished)
            } else {
                self.new_trace(namespace)
            };
            chosen.insert(trace);
            let remaining = self.traces[trace].target_spans - self.traces[trace].spans.len() as u32;
            let count = self.rng.range(1, u64::from(remaining).min(MAX_CHUNK_SPANS)) as u32;
            let slot_no = self.traces[trace].trace_no;
            spans.extend(self.next_spans(trace, count, route.family(), slot_no));
        }
        self.steps.push(Step::Write {
            kind: WriteKind::New,
            namespace,
            route,
            spans,
        });
    }

    /// Writes `count` new traces of namespace 0, each complete in this one
    /// batch. Returns the first of them.
    fn whole_traces(&mut self, count: usize) -> usize {
        let namespace = 0;
        let route = self.route();
        let mut spans = Vec::new();
        let mut first = self.traces.len();
        for index in 0..count {
            let trace = self.new_trace(namespace);
            if index == 0 {
                first = trace;
            }
            let spans_wanted = self.rng.range(2, 4) as u32;
            self.traces[trace].target_spans = spans_wanted;
            let slot_no = self.traces[trace].trace_no;
            spans.extend(self.next_spans(trace, spans_wanted, route.family(), slot_no));
        }
        self.steps.push(Step::Write {
            kind: WriteKind::New,
            namespace,
            route,
            spans,
        });
        first
    }

    /// One or two more spans for a trace that already has spans. Half of
    /// them start in the slot of the newest trace, which moves the trace's
    /// latest start past any retention cutoff chosen so far.
    fn write_late(&mut self) {
        let candidates: Vec<usize> = (0..self.traces.len())
            .filter(|index| self.traces[*index].writable() && !self.traces[*index].spans.is_empty())
            .collect();
        if candidates.is_empty() {
            return self.write_new();
        }
        let trace = *self.rng.pick(&candidates);
        let route = self.route();
        let count = self.rng.range(1, 2) as u32;
        let slot_no = if self.rng.chance(50) {
            self.next_trace_no + self.rng.range(0, 2) as u32
        } else {
            self.traces[trace].trace_no
        };
        let spans = self.next_spans(trace, count, route.family(), slot_no);
        self.steps.push(Step::Write {
            kind: WriteKind::Late,
            namespace: self.traces[trace].namespace,
            route,
            spans,
        });
    }

    /// The current version of a span the plan has sent, unless its trace is
    /// gone.
    fn current(&self, namespace: usize, sent: &Span) -> Option<&(Span, Family)> {
        self.traces
            .iter()
            .find(|trace| trace.namespace == namespace && trace.trace_id == sent.trace_id)
            .filter(|trace| trace.writable())
            .and_then(|trace| {
                trace
                    .spans
                    .iter()
                    .find(|(span, _)| span.span_id == sent.span_id)
            })
    }

    /// The spans of an earlier batch again, as they are stored now.
    fn write_resend(&mut self) {
        let earlier: Vec<usize> = (0..self.steps.len())
            .filter(|index| matches!(self.steps[*index], Step::Write { .. }))
            .collect();
        let Step::Write {
            namespace,
            route,
            spans,
            ..
        } = &self.steps[*self.rng.pick(&earlier)]
        else {
            return self.write_new();
        };
        let (namespace, family) = (*namespace, route.family());
        let again: Vec<Span> = spans
            .iter()
            .filter_map(|sent| self.current(namespace, sent))
            .map(|(span, _)| span.clone())
            .collect();
        if again.is_empty() {
            return self.write_new();
        }
        let route = self.same_family_route(family);
        self.steps.push(Step::Write {
            kind: WriteKind::Resend,
            namespace,
            route,
            spans: again,
        });
    }

    /// New versions of one to three stored spans of one namespace and
    /// family.
    fn write_update(&mut self) {
        let namespace = self.rng.index(self.namespaces.len());
        let family = if self.rng.chance(50) {
            Family::Json
        } else {
            Family::Otlp
        };
        let mut candidates: Vec<(usize, usize)> = Vec::new();
        for (trace_index, trace) in self.traces.iter().enumerate() {
            if trace.namespace != namespace || !trace.writable() {
                continue;
            }
            for (span_index, (_, span_family)) in trace.spans.iter().enumerate() {
                if *span_family == family {
                    candidates.push((trace_index, span_index));
                }
            }
        }
        if candidates.is_empty() {
            return self.write_new();
        }
        let mut chosen = BTreeSet::new();
        for _ in 0..self.rng.range(1, 3) {
            chosen.insert(*self.rng.pick(&candidates));
        }
        let mut spans = Vec::new();
        for (trace_index, span_index) in chosen {
            self.revision += 1;
            let current = self.traces[trace_index].spans[span_index].0.clone();
            let next = revised(&mut self.rng, &current, family, self.revision);
            self.traces[trace_index].spans[span_index].0 = next.clone();
            spans.push(next);
        }
        let route = self.same_family_route(family);
        self.steps.push(Step::Write {
            kind: WriteKind::Update,
            namespace,
            route,
            spans,
        });
    }

    /// Whether no namespace holds a trace with spans that was not deleted,
    /// taking every write of the plan as stored.
    fn nothing_live(&self) -> bool {
        (0..self.namespaces.len()).all(|namespace| self.live_traces(namespace).is_empty())
    }

    fn live_traces(&self, namespace: usize) -> Vec<usize> {
        (0..self.traces.len())
            .filter(|index| {
                let trace = &self.traces[*index];
                trace.namespace == namespace && trace.writable() && !trace.spans.is_empty()
            })
            .collect()
    }

    fn delete(&mut self) {
        let namespace = self.rng.index(self.namespaces.len());
        let candidates = self.live_traces(namespace);
        if candidates.is_empty() {
            return self.write_new();
        }
        let trace = *self.rng.pick(&candidates);
        self.delete_trace(trace);
    }

    fn delete_trace(&mut self, trace: usize) {
        self.traces[trace].gone = true;
        self.steps.push(Step::Delete {
            namespace: self.traces[trace].namespace,
            trace_id: self.traces[trace].trace_id.clone(),
        });
    }

    /// A retention run whose cutoff lies between the latest starts of the
    /// namespace's traces, so that some expire and some do not.
    fn retention(&mut self) {
        let namespace = self.rng.index(self.namespaces.len());
        let mut candidates = self.live_traces(namespace);
        if candidates.len() < 2 {
            return self.write_new();
        }
        candidates.sort_by_key(|index| self.traces[*index].latest_start());
        let keep_from = self.rng.range(1, candidates.len() as u64 - 1) as usize;
        let Some(before) = self.traces[candidates[keep_from]].latest_start() else {
            return self.write_new();
        };
        self.retention_before(namespace, before);
    }

    fn retention_before(&mut self, namespace: usize, before: DateTime<Utc>) {
        for trace in &mut self.traces {
            let expires = trace.latest_start().is_some_and(|latest| latest < before);
            if trace.namespace == namespace && expires {
                trace.gone = true;
            }
        }
        self.steps.push(Step::Retention { namespace, before });
    }

    /// One round that reaches every crash point: two new traces are written
    /// and compacted into one segment, more traces are written and compacted
    /// into a second one, then the first trace is removed (by DELETE, or by
    /// a retention run that also takes everything older) and a third
    /// compaction rewrites its segment, which still holds the second trace.
    ///
    /// Per round that is at least two new segments, four manifest publishes,
    /// two deletions of hot span keys, and eight removed files of the
    /// rewritten segment, whatever the random steps before it did.
    fn trigger_round(&mut self) {
        let namespace = 0;
        let route = self.route();
        let mut first_batch = Vec::new();
        let mut pair = Vec::new();
        for _ in 0..2 {
            let trace = self.new_trace(namespace);
            let count = self.rng.range(2, 4) as u32;
            self.traces[trace].target_spans = count;
            let slot_no = self.traces[trace].trace_no;
            first_batch.extend(self.next_spans(trace, count, route.family(), slot_no));
            pair.push(trace);
        }
        self.steps.push(Step::Write {
            kind: WriteKind::New,
            namespace,
            route,
            spans: first_batch,
        });
        self.steps.push(Step::Compact { wait: true });

        let route = self.route();
        let trace = self.new_trace(namespace);
        let count = self.rng.range(1, 4) as u32;
        self.traces[trace].target_spans = count;
        let slot_no = self.traces[trace].trace_no;
        let second_batch = self.next_spans(trace, count, route.family(), slot_no);
        self.steps.push(Step::Write {
            kind: WriteKind::New,
            namespace,
            route,
            spans: second_batch,
        });
        self.steps.push(Step::Compact { wait: true });
        self.remove_first_of(namespace, &pair);
        self.steps.push(Step::Compact { wait: true });
    }

    /// Removes the first trace of a pair and keeps the second: by a
    /// retention run when their start times allow it and the seed says so,
    /// by DELETE otherwise.
    fn remove_first_of(&mut self, namespace: usize, pair: &[usize]) {
        let survivor_start = self.traces[pair[1]].latest_start();
        let victim_start = self.traces[pair[0]].latest_start();
        match (self.rng.chance(30), survivor_start) {
            // The pair's second trace starts one slot later, so a cutoff at
            // its earliest possible start takes the first and leaves it.
            (true, Some(survivor)) if victim_start.is_some_and(|victim| victim < survivor) => {
                let before = self.traces[pair[1]]
                    .spans
                    .iter()
                    .map(|(span, _)| span.start_time)
                    .min()
                    .unwrap_or(survivor);
                self.retention_before(namespace, before);
            }
            _ => self.delete_trace(pair[0]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn the_same_seed_gives_the_same_plan_byte_for_byte() {
        for seed in [0, 1, 42, u64::MAX] {
            assert_eq!(Plan::random(seed).to_json(), Plan::random(seed).to_json());
            for (name, _) in FAILPOINTS {
                let first = Plan::failpoint(name, seed).expect("plan");
                let second = Plan::failpoint(name, seed).expect("plan");
                assert_eq!(first.to_json(), second.to_json());
            }
        }
        assert_ne!(Plan::random(1).to_json(), Plan::random(2).to_json());
    }

    #[test]
    fn the_fingerprint_follows_the_plan() {
        assert_eq!(Plan::random(5).fingerprint(), Plan::random(5).fingerprint());
        assert_ne!(Plan::random(5).fingerprint(), Plan::random(6).fingerprint());
        let mut changed = Plan::random(5);
        changed.search_page += 1;
        assert_ne!(changed.fingerprint(), Plan::random(5).fingerprint());
        assert_eq!(Plan::random(5).fingerprint().len(), 18);
    }

    #[test]
    fn an_unknown_crash_point_has_no_plan() {
        assert!(Plan::failpoint("after_lunch", 1).is_none());
    }

    #[test]
    fn random_plans_have_kills_on_distinct_steps_and_a_recovery_for_each() {
        for seed in 0..300 {
            let plan = Plan::random(seed);
            assert!((1..=3).contains(&plan.kills.len()), "seed {seed}");
            assert_eq!(plan.recoveries.len(), plan.kills.len());
            let steps: BTreeSet<usize> = plan.kills.iter().map(|kill| kill.step).collect();
            assert_eq!(steps.len(), plan.kills.len());
            assert!(plan.kills.iter().all(|kill| kill.step < plan.steps.len()));
            assert!(
                plan.kills
                    .windows(2)
                    .all(|pair| pair[0].step < pair[1].step)
            );
            assert!(matches!(plan.steps[0], Step::Write { .. }));
        }
    }

    #[test]
    fn abandoned_requests_are_on_steps_that_send_one_and_have_no_kill() {
        let mut abandoned = 0;
        for seed in 0..300 {
            let plan = Plan::random(seed);
            assert!(plan.abandons.len() <= 2);
            for abandon in &plan.abandons {
                assert!(
                    plan.kills.iter().all(|kill| kill.step != abandon.step),
                    "seed {seed}"
                );
                assert!(!matches!(
                    plan.steps[abandon.step],
                    Step::Verify | Step::Compact { wait: false }
                ));
                abandoned += 1;
            }
            for (name, _) in FAILPOINTS {
                assert!(
                    Plan::failpoint(name, seed)
                        .expect("plan")
                        .abandons
                        .is_empty()
                );
            }
        }
        assert!(abandoned > 100, "{abandoned}");
    }

    /// Labels of steps that some plan among a few hundred must contain.
    const WANTED_STEPS: [&str; 13] = [
        "New JSON",
        "New OTLP protobuf",
        "New OTLP JSON gzip",
        "Late OTLP JSON",
        "Resend JSON",
        "Resend OTLP protobuf gzip",
        "Update JSON",
        "Update OTLP protobuf",
        "POST /v1/compact",
        "POST /v1/compact left in flight",
        "DELETE trace",
        "POST /v1/retention",
        "verification",
    ];

    #[test]
    fn version_two_only_adds_where_in_the_step_a_kill_falls() {
        let mut placed = 0;
        let mut kept = 0;
        for seed in 0..200 {
            let first = Plan::random_of_version(seed, 1);
            let second = Plan::random_of_version(seed, 2);
            assert!(!first.to_json().contains("of_typical"));
            assert!(first.kills.iter().all(|kill| kill.of_typical.is_none()));
            // Taking the moments away gives the plan of version 1 again.
            let mut stripped = second.clone();
            for kill in &mut stripped.kills {
                placed += usize::from(kill.of_typical.is_some());
                kept += usize::from(kill.of_typical.is_none());
                assert!(
                    kill.of_typical
                        .is_none_or(|moment| moment <= MOMENT_MAX as u32)
                );
                kill.of_typical = None;
            }
            for abandon in &mut stripped.abandons {
                abandon.of_typical = None;
            }
            assert_eq!(stripped, first);
        }
        // About four kills in five are placed within the step.
        assert!(
            placed > 3 * kept && kept > 20,
            "{placed} placed, {kept} kept"
        );
    }

    #[test]
    fn version_three_sends_a_third_of_the_kills_into_working_compactions() {
        let (mut kills, mut in_compaction) = (0, 0);
        for seed in 0..400 {
            let first = Plan::random_of_version(seed, 1);
            let third = Plan::random(seed);
            // The same steps, with one more write where the plan would
            // otherwise end with nothing live, and one to three kills.
            assert_eq!(third.steps[..first.steps.len()], first.steps[..]);
            assert!(third.steps.len() <= first.steps.len() + 1);
            assert_eq!(third.env, first.env);
            assert!((1..=3).contains(&third.kills.len()));
            let working = compactions_with_work(&third.steps);
            for kill in &third.kills {
                kills += 1;
                if working[kill.step] {
                    in_compaction += 1;
                    // Placed, and inside the pass or just behind it.
                    let moment = kill.of_typical.expect("a placed kill");
                    assert!(u64::from(moment) <= COMPACTION_MOMENT_MAX);
                }
            }
        }
        let share = in_compaction * 100 / kills;
        assert!((30..=45).contains(&share), "{share}% of {kills} kills");
    }

    #[test]
    fn a_compaction_has_work_when_something_was_written_or_deleted_before_it() {
        let plan = (0..50)
            .map(Plan::random)
            .find(|plan| {
                plan.steps
                    .iter()
                    .filter(|s| matches!(s, Step::Compact { .. }))
                    .count()
                    >= 3
            })
            .expect("a plan with compactions");
        let working = compactions_with_work(&plan.steps);
        let mut pending = false;
        for (step, working) in plan.steps.iter().zip(working) {
            match step {
                Step::Compact { .. } => {
                    assert_eq!(working, pending);
                    pending = false;
                }
                Step::Verify => assert!(!working),
                _ => {
                    assert!(!working);
                    pending = true;
                }
            }
        }
    }

    #[test]
    fn a_share_of_the_plans_ends_quietly_and_only_those_say_so() {
        let random: Vec<Plan> = (0..400).map(Plan::random).collect();
        let quiet = random.iter().filter(|plan| plan.quiet_end).count();
        assert!((35..100).contains(&quiet), "{quiet} of 400 random plans");
        for plan in &random {
            assert_eq!(plan.to_json().contains("quiet_end"), plan.quiet_end);
            // A quiet end never follows a kill in the first half of a plan.
            let last = plan
                .kills
                .iter()
                .map(|kill| kill.step)
                .max()
                .expect("a kill");
            assert!(!plan.quiet_end || last * 2 >= plan.steps.len());
        }
        let at_crash_points = (0..200)
            .filter_map(|seed| Plan::failpoint("retention_rewrite_midway", seed))
            .filter(|plan| plan.quiet_end)
            .count();
        assert!((70..130).contains(&at_crash_points), "{at_crash_points}");
        assert!(!Plan::self_test(1).quiet_end);
    }

    #[test]
    fn plans_use_every_kind_of_step_route_and_environment() {
        let mut labels = BTreeSet::new();
        let mut intervals = BTreeSet::new();
        let mut two_namespaces = 0;
        let mut plants = 0;
        let mut startup_kills = 0;
        for seed in 0..300 {
            let plan = Plan::random(seed);
            intervals.insert(plan.env.compact_interval_ms);
            two_namespaces += usize::from(plan.namespaces.len() == 2);
            plants += plan
                .recoveries
                .iter()
                .filter(|r| r.plant_unreadable)
                .count();
            startup_kills += plan
                .recoveries
                .iter()
                .filter(|r| r.startup_kill_ms.is_some())
                .count();
            for step in &plan.steps {
                let label = match step {
                    Step::Write { kind, route, .. } => format!("{kind:?} {}", route.label()),
                    other => other.label(),
                };
                labels.insert(label);
            }
        }
        for wanted in WANTED_STEPS {
            assert!(
                labels.contains(wanted),
                "no plan has a step '{wanted}': {labels:?}"
            );
        }
        assert!(intervals.contains(&0) && intervals.len() >= 4);
        assert!(two_namespaces > 50 && two_namespaces < 250);
        assert!(plants > 0 && startup_kills > 0);
    }

    /// Replays a plan as if every write landed and returns, per namespace,
    /// the ids of traces removed so far; panics when a step writes to one.
    fn replay(plan: &Plan) -> BTreeMap<usize, BTreeSet<String>> {
        let mut latest: BTreeMap<(usize, String), DateTime<Utc>> = BTreeMap::new();
        let mut gone: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
        for (index, step) in plan.steps.iter().enumerate() {
            match step {
                Step::Write {
                    namespace, spans, ..
                } => {
                    assert!(!spans.is_empty(), "step {index} writes nothing");
                    for span in spans {
                        assert!(
                            !gone.entry(*namespace).or_default().contains(&span.trace_id),
                            "seed {}: step {index} writes to a deleted trace",
                            plan.seed
                        );
                        let entry = latest
                            .entry((*namespace, span.trace_id.clone()))
                            .or_insert(span.start_time);
                        *entry = (*entry).max(span.start_time);
                    }
                }
                Step::Delete {
                    namespace,
                    trace_id,
                } => {
                    latest.remove(&(*namespace, trace_id.clone()));
                    gone.entry(*namespace).or_default().insert(trace_id.clone());
                }
                Step::Retention { namespace, before } => {
                    let expired = expired_by(&latest, *namespace, *before);
                    let live = latest.keys().filter(|(ns, _)| ns == namespace).count();
                    let at = format!("seed {}: step {index}", plan.seed);
                    assert!(!expired.is_empty(), "{at} expires nothing");
                    assert!(expired.len() < live, "{at} expires everything");
                    for key in expired {
                        latest.remove(&key);
                        gone.entry(*namespace).or_default().insert(key.1);
                    }
                }
                Step::Compact { .. } | Step::Verify => {}
            }
        }
        gone
    }

    /// The traces of a namespace whose latest span starts before the cutoff.
    fn expired_by(
        latest: &BTreeMap<(usize, String), DateTime<Utc>>,
        namespace: usize,
        before: DateTime<Utc>,
    ) -> Vec<(usize, String)> {
        latest
            .iter()
            .filter(|((ns, _), start)| *ns == namespace && **start < before)
            .map(|(key, _)| key.clone())
            .collect()
    }

    #[test]
    fn no_plan_writes_to_a_trace_after_deleting_it_and_retention_takes_some_not_all() {
        for seed in 0..400 {
            replay(&Plan::random(seed));
            for (name, _) in FAILPOINTS {
                replay(&Plan::failpoint(name, seed).expect("plan"));
            }
        }
    }

    #[test]
    fn updates_and_resends_keep_ids_and_start_times() {
        for seed in 0..200 {
            let plan = Plan::random(seed);
            let mut starts: BTreeMap<(usize, String, String), DateTime<Utc>> = BTreeMap::new();
            for step in &plan.steps {
                let Step::Write {
                    kind,
                    namespace,
                    spans,
                    ..
                } = step
                else {
                    continue;
                };
                for span in spans {
                    let key = (*namespace, span.trace_id.clone(), span.span_id.clone());
                    match kind {
                        WriteKind::New | WriteKind::Late => {
                            assert!(
                                starts.insert(key, span.start_time).is_none(),
                                "a new span id"
                            );
                        }
                        WriteKind::Resend | WriteKind::Update => {
                            assert_eq!(starts.get(&key), Some(&span.start_time), "seed {seed}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_crash_point_plan_ends_with_rounds_that_reach_its_point() {
        for seed in 0..100 {
            for (name, max_nth) in FAILPOINTS {
                let plan = Plan::failpoint(name, seed).expect("plan");
                let PlanMode::Failpoint { nth, .. } = &plan.mode else {
                    panic!("a crash-point plan");
                };
                assert!((1..=max_nth).contains(nth));
                assert!(plan.kills.is_empty());
                assert_eq!(plan.recoveries.len(), 1);
                assert!(!plan.recoveries[0].plant_unreadable);
                assert_eq!(plan.env.compact_max_segments, None);
                let waited = plan
                    .steps
                    .iter()
                    .filter(|step| matches!(step, Step::Compact { wait: true }))
                    .count();
                let removals = plan
                    .steps
                    .iter()
                    .filter(|step| matches!(step, Step::Delete { .. } | Step::Retention { .. }))
                    .count();
                assert!(waited >= 3 * TRIGGER_ROUNDS, "seed {seed}");
                assert!(removals >= TRIGGER_ROUNDS, "seed {seed}");
            }
        }
    }

    #[test]
    fn every_otlp_batch_of_a_plan_can_be_encoded() {
        for seed in 0..200 {
            for step in &Plan::random(seed).steps {
                if let Step::Write {
                    route: Route::Otlp { .. },
                    spans,
                    ..
                } = step
                {
                    crate::otlp::export_request(spans).expect("an OTLP batch inside the subset");
                }
            }
        }
    }
}

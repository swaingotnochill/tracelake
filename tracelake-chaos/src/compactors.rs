//! Two compactors in one directory: only one of them may ever publish.
//!
//! Two separate processes (this binary in its hidden compactor mode), each
//! with its own hot store and its own owner id, write spans and compact in
//! a loop into the same segments directory and the same namespace, starting
//! at the same moment. The check passes when every manifest that was ever
//! seen was published by one and the same owner, the other process was
//! refused every time with the lock error and wrote no file, the final
//! manifest passes invariant d, and every span the winner reports as
//! compacted is in a segment, identical.
//!
//! A third of the checks go on in another way: the harness kills the
//! publishing process with `kill -9`, and the other one must take the
//! directory over once the dead owner's lease has run out. In another third
//! the publisher is not killed but stopped for longer than its lease and
//! then let go on: the other one takes the directory over meanwhile, and
//! the one that wakes up, usually in the middle of a pass, must not write
//! over or replace what the other published. In both, no process may take
//! the directory while the lease of the other is still running.

use serde::{Deserialize, Serialize};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::local::LocalFileSystem;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tracelake_compact::manifest_lock::LockFile;
use tracelake_compact::{CompactError, Compactor, LocalManifests};
use tracelake_core::{SegmentFileKind, SegmentManifest, Span, decode_trace_pack};
use tracelake_ingest::TraceLakeDb;

use crate::check::{Invariant, Violation, span_difference};
use crate::exec::{Death, RunOutcome, RunSettings, RunStats};
use crate::manifest::{MANIFEST_FILE, check_namespace_dir, namespace_dir, unreferenced_files};
use crate::rng::Rng;
use crate::server::{ServerExe, harness_exe};
use crate::spans::{Namespace, Seat, json_span, start_in_slot, trace_id};

/// First argument that makes the binary run as one of the two compactors.
pub const COMPACTOR_MODE: &str = "__compactor";

/// Owner ids of the two processes.
const OWNERS: [&str; 2] = ["compactor-a", "compactor-b"];

/// Part of the owner a refusal names when the directory is not held by a
/// lease but by a process that is inside a publish at that moment and keeps
/// the directory's advisory lock for it. Such a refusal is as good as one
/// that names the owner.
const ADVISORY_REFUSAL: &str = "advisory lock";

/// File whose appearance starts both compactors at the same moment.
const GO_FILE: &str = "go";

/// Traces and spans per trace each compactor writes before each attempt.
const TRACES_PER_ROUND: u32 = 2;
const SPANS_PER_TRACE: u32 = 3;

/// How long both compactors run when neither is killed: longer than the
/// longest lease of such a check, so the owner keeps the directory only by
/// renewing its lease.
const RUN_MS: u64 = 4_000;

/// Leases of a check in which both compactors live to the end. A lease
/// must be long against the stalls of a loaded machine: an owner that
/// cannot renew its lease in time loses the directory, rightly, and then
/// two live processes have published. With two seconds and more that has
/// not been seen; with 300 ms and less it happens.
const LIVE_LEASES_MS: [u64; 2] = [2_000, 3_000];

/// Leases of a takeover check, which asserts nothing about who publishes
/// while both live, only that nobody takes a directory before its lease
/// has run out.
const TAKEOVER_LEASES_MS: [u64; 3] = [150, 300, 1_000];

/// In a takeover check: the earliest moment at which the publisher is
/// killed or stopped, and how long the other process gets, beyond the
/// lease of the old owner, to take the directory over and finish a pass in
/// it. On a busy machine one pass can take many seconds; the harness does
/// not wait this long when the other process is through earlier.
const KILL_AFTER_MS: u64 = 800;
const TAKEOVER_PATIENCE_MS: u64 = 30_000;

/// How long both processes go on after the check has seen what it was
/// waiting for. A pass that is under way is finished in any case.
const AFTER_MS: u64 = 500;

/// The longest a compactor process runs if nothing tells it to end.
const MAX_RUN_MS: u64 = 120_000;

/// File whose appearance tells both compactors to end after their pass.
const STOP_FILE: &str = "stop";

/// How long an attempt waits for the directory's advisory lock before it
/// reports that another process keeps it, with some room.
const ADVISORY_WAIT_MS: u64 = 1_500;

/// How long a process may take to stop on SIGSTOP.
const STOP_PATIENCE: Duration = Duration::from_secs(10);

/// Longest pause of a compactor between two attempts.
const MAX_PAUSE_MS: u64 = 25;

/// How often the harness looks at the manifest and the lock file.
const OBSERVE_EVERY: Duration = Duration::from_millis(2);

/// How long the two processes may take to open their hot stores, and how
/// long past their planned end the harness waits before it calls them hung.
const READY_TIMEOUT: Duration = Duration::from_secs(60);
const EXIT_PATIENCE: Duration = Duration::from_secs(60);

/// Streams of a check's seed.
const STREAM_SPANS: u64 = 100;
const STREAM_PAUSES: u64 = 200;

fn shared_namespace() -> Namespace {
    Namespace {
        tenant_id: "chaos".to_string(),
        namespace: "shared".to_string(),
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

/// The spans compactor `writer` writes in round `round`. The harness
/// generates them again to compare them with what the segments hold.
fn round_spans(seed: u64, writer: usize, round: u32) -> Vec<Span> {
    let namespace = shared_namespace();
    let mut rng = Rng::derive(seed, STREAM_SPANS + writer as u64, u64::from(round));
    let mut spans = Vec::new();
    for trace in 0..TRACES_PER_ROUND {
        // Trace numbers of the two writers never meet.
        let trace_no = 1 + round * TRACES_PER_ROUND + trace;
        let id = trace_id(seed, writer + 1, trace_no);
        for span_no in 1..=SPANS_PER_TRACE {
            let seat = Seat {
                namespace: &namespace,
                trace_id: &id,
                trace_no,
                span_no,
                start_ns: start_in_slot(&mut rng, trace_no),
            };
            spans.push(json_span(&mut rng, &seat));
        }
    }
    spans
}

/// One attempt of a compactor to compact, as it reports it on a line of its
/// standard output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Attempt {
    round: u32,
    /// When the attempt ended, milliseconds since the Unix epoch.
    at_ms: u64,
    /// `published`, `locked`, or `error`.
    result: String,
    /// For `locked`: the owner the lock error names. For `error`: the error.
    detail: String,
}

/// What the compactor mode is started with.
struct Job {
    data_dir: PathBuf,
    go_file: PathBuf,
    writer: usize,
    seed: u64,
    lease_ms: u64,
    run_ms: u64,
}

impl Job {
    fn arguments(&self) -> Vec<String> {
        vec![
            COMPACTOR_MODE.to_string(),
            self.data_dir.display().to_string(),
            self.go_file.display().to_string(),
            self.writer.to_string(),
            self.seed.to_string(),
            self.lease_ms.to_string(),
            self.run_ms.to_string(),
        ]
    }

    fn parse(arguments: &[String]) -> Result<Self, String> {
        let [data_dir, go_file, writer, seed, lease_ms, run_ms] = arguments else {
            return Err(format!("{COMPACTOR_MODE} takes six arguments"));
        };
        let number = |text: &String| {
            text.parse::<u64>()
                .map_err(|_| format!("not a number: {text}"))
        };
        Ok(Self {
            data_dir: PathBuf::from(data_dir),
            go_file: PathBuf::from(go_file),
            writer: number(writer)? as usize,
            seed: number(seed)?,
            lease_ms: number(lease_ms)?,
            run_ms: number(run_ms)?,
        })
    }
}

/// The compactor mode: opens an own hot store in the shared data directory,
/// waits for the go file, then writes spans and compacts until the stop
/// file appears (or its time is up), reporting each attempt on a line of
/// standard output.
pub async fn compactor_main(arguments: &[String]) -> Result<(), String> {
    let job = Job::parse(arguments)?;
    let owner = OWNERS.get(job.writer).ok_or("writer must be 0 or 1")?;
    let store: Arc<dyn ObjectStore> = Arc::new(
        LocalFileSystem::new_with_prefix(&job.data_dir).map_err(|error| error.to_string())?,
    );
    // SlateDB fences a second writer on one hot store, so each compactor
    // has its own.
    let db = TraceLakeDb::open(Arc::clone(&store), &format!("hot-{owner}"))
        .await
        .map_err(|error| error.to_string())?;
    let local =
        LocalManifests::new(&job.data_dir, *owner).with_lease(Duration::from_millis(job.lease_ms));
    let compactor =
        Compactor::new(store, crate::manifest::SEGMENTS_DIR).with_local_manifests(local);

    println!("ready");
    while !job.go_file.exists() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let end = Instant::now() + Duration::from_millis(job.run_ms);
    let stop_file = job.go_file.with_file_name(STOP_FILE);
    let mut pauses = Rng::derive(job.seed, STREAM_PAUSES + job.writer as u64, 0);
    let mut round = 0;
    while Instant::now() < end && !stop_file.exists() {
        db.put_spans(&round_spans(job.seed, job.writer, round))
            .await
            .map_err(|error| error.to_string())?;
        let (result, detail) = match compactor.compact(&db).await {
            Ok(_) => ("published", String::new()),
            Err(CompactError::ManifestLocked { owner, .. }) => ("locked", owner),
            Err(error) => ("error", error.to_string()),
        };
        let attempt = Attempt {
            round,
            at_ms: unix_ms(),
            result: result.to_string(),
            detail,
        };
        let line = serde_json::to_string(&attempt).map_err(|error| error.to_string())?;
        println!("{line}");
        let _ = std::io::stdout().flush();
        round += 1;
        tokio::time::sleep(Duration::from_millis(pauses.range(0, MAX_PAUSE_MS))).await;
    }
    Ok(())
}

/// One of the two compactor processes, as the harness holds it.
struct Worker {
    child: Child,
    output: PathBuf,
    exited: bool,
}

impl Worker {
    fn start(exe: &Path, job: &Job, work_dir: &Path) -> std::io::Result<Self> {
        let owner = OWNERS[job.writer];
        let output = work_dir.join(format!("{owner}.jsonl"));
        let log = std::fs::File::create(work_dir.join(format!("{owner}.log")))?;
        // A killed compactor leaves the temporary directory of the text
        // index it was building; keep it inside the check's work directory.
        let temp_dir = work_dir.join("compactor-tmp");
        std::fs::create_dir_all(&temp_dir)?;
        let child = Command::new(exe)
            .args(job.arguments())
            .env("TMPDIR", &temp_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::from(std::fs::File::create(&output)?))
            .stderr(Stdio::from(log))
            .spawn()?;
        Ok(Self {
            child,
            output,
            exited: false,
        })
    }

    fn lines(&self) -> Vec<String> {
        std::fs::read_to_string(&self.output)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    fn ready(&self) -> bool {
        self.lines().first().map(String::as_str) == Some("ready")
    }

    fn attempts(&self) -> Vec<Attempt> {
        self.lines()
            .iter()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    fn has_exited(&mut self) -> bool {
        if !self.exited {
            self.exited = matches!(self.child.try_wait(), Ok(Some(_)) | Err(_));
        }
        self.exited
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// What the harness saw on disk while the two processes ran.
#[derive(Default)]
struct Observed {
    /// Every (generation, owner) a read of the manifest showed, in order.
    manifests: Vec<(u64, String)>,
    /// Every owner a read of the lock file showed, with the time of the
    /// read in milliseconds since the Unix epoch.
    lock_owners: Vec<(u64, String)>,
    /// Every change of the lock file's owner that was seen.
    handovers: Vec<Handover>,
    /// The lock file as the last read showed it.
    last_lock: Option<LockFile>,
}

/// The lock file went from one owner to another.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Handover {
    /// When the harness first read the new owner's lock file, in
    /// milliseconds since the Unix epoch. The new owner wrote it before.
    seen_at_ms: u64,
    from: String,
    to: String,
    /// The end of the old owner's lease as the last read before showed it.
    /// The old owner may have moved it further since, never back.
    lease_end_ms: u64,
}

impl Observed {
    /// The process the newest manifest names as its publisher.
    fn publisher(&self) -> Option<usize> {
        let (_, owner) = self.manifests.last()?;
        OWNERS.iter().position(|known| known == owner)
    }

    fn look(&mut self, dir: &Path) {
        if let Ok(bytes) = std::fs::read(dir.join(MANIFEST_FILE))
            && let Ok(manifest) = serde_json::from_slice::<SegmentManifest>(&bytes)
        {
            let seen = (manifest.generation, manifest.owner);
            if self.manifests.last() != Some(&seen) {
                self.manifests.push(seen);
            }
        }
        if let Ok(Some(lock)) = tracelake_compact::manifest_lock::read_lock_file(dir) {
            self.saw_lock(unix_ms(), lock);
        }
    }

    fn saw_lock(&mut self, at_ms: u64, lock: LockFile) {
        if let Some(last) = &self.last_lock
            && last.owner != lock.owner
        {
            self.handovers.push(Handover {
                seen_at_ms: at_ms,
                from: last.owner.clone(),
                to: lock.owner.clone(),
                lease_end_ms: last.lease_expires_unix_ms,
            });
        }
        if self.lock_owners.last().map(|(_, owner)| owner) != Some(&lock.owner) {
            self.lock_owners.push((at_ms, lock.owner.clone()));
        }
        self.last_lock = Some(lock);
    }
}

/// What a check does to the publisher, once a manifest shows which of the
/// two processes that is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// Nothing: both compactors live to the end.
    Lives,
    /// `kill -9`: the other must take the directory over.
    Killed,
    /// Stopped for longer than its lease, then let go on: the other takes
    /// the directory over meanwhile, and the one that wakes up, often in
    /// the middle of a pass, must not harm what the other published.
    Stalled,
}

/// The plan of one check, from its seed.
struct Check {
    seed: u64,
    lease_ms: u64,
    fate: Fate,
}

impl Check {
    fn new(seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let fate = match rng.below(3) {
            0 => Fate::Lives,
            1 => Fate::Killed,
            _ => Fate::Stalled,
        };
        let leases: &[u64] = match fate {
            Fate::Lives => &LIVE_LEASES_MS,
            Fate::Killed | Fate::Stalled => &TAKEOVER_LEASES_MS,
        };
        Self {
            seed,
            lease_ms: *rng.pick(leases),
            fate,
        }
    }

    fn describe(&self) -> String {
        let fate = match self.fate {
            Fate::Lives => "",
            Fate::Killed => ", publisher killed",
            Fate::Stalled => ", publisher stopped for longer than its lease and woken",
        };
        format!("lease {} ms{fate}", self.lease_ms)
    }
}

/// What the check of this seed does, in words: its lease and what happens
/// to the publisher. A regression seed of this part is recorded with it,
/// as a seed of the random part is with its plan's fingerprint.
pub fn describe(seed: u64) -> String {
    Check::new(seed).describe()
}

/// Runs one two-compactor check. Returns its outcome and what it observed.
pub async fn run(seed: u64, settings: &RunSettings) -> (RunOutcome, Vec<String>) {
    let check = Check::new(seed);
    let mut outcome = RunOutcome::default();
    let mut notes = vec![check.describe()];
    if let Err(problem) = run_check(&check, settings, &mut outcome, &mut notes).await {
        outcome
            .violations
            .push(Violation::general(Invariant::Harness, problem));
    }
    (outcome, notes)
}

async fn run_check(
    check: &Check,
    settings: &RunSettings,
    outcome: &mut RunOutcome,
    notes: &mut Vec<String>,
) -> Result<(), String> {
    let exe = match &settings.exe {
        ServerExe::Harness(path) => path.clone(),
        ServerExe::External(_) => harness_exe(),
    };
    let data_dir = settings.work_dir.join("data");
    std::fs::create_dir_all(&data_dir).map_err(|error| error.to_string())?;
    let go_file = settings.work_dir.join(GO_FILE);
    let mut workers = Vec::new();
    for writer in 0..OWNERS.len() {
        let job = Job {
            data_dir: data_dir.clone(),
            go_file: go_file.clone(),
            writer,
            seed: check.seed,
            lease_ms: check.lease_ms,
            run_ms: MAX_RUN_MS,
        };
        workers.push(
            Worker::start(&exe, &job, &settings.work_dir)
                .map_err(|error| format!("a compactor process could not be started: {error}"))?,
        );
    }
    run_workers(check, workers, &data_dir, &go_file, outcome, notes).await
}

/// Lets the started compactor processes go at the same moment, watches
/// them to their end, and judges what they did.
async fn run_workers(
    check: &Check,
    mut workers: Vec<Worker>,
    data_dir: &Path,
    go_file: &Path,
    outcome: &mut RunOutcome,
    notes: &mut Vec<String>,
) -> Result<(), String> {
    wait_ready(&mut workers).await?;
    std::fs::write(go_file, b"go").map_err(|error| error.to_string())?;

    let dir = namespace_dir(data_dir, &shared_namespace());
    let mut watch = Watch::new(check, go_file.with_file_name(STOP_FILE));
    watch.run(&mut workers, &dir).await?;
    if let (Fate::Killed, Some(publisher)) = (check.fate, watch.publisher) {
        outcome.deaths.push(Death {
            step: None,
            during: format!("compaction loop of {}", OWNERS[publisher]),
            cause: "kill -9 by the harness".to_string(),
            delay_us: None,
            request: "none".to_string(),
        });
    }
    if let Some((from_ms, to_ms)) = watch.stopped {
        notes.push(format!(
            "the publisher was stopped for {} ms",
            to_ms.saturating_sub(from_ms)
        ));
    }
    let attempts: Vec<Vec<Attempt>> = workers.iter().map(Worker::attempts).collect();
    let facts = Facts {
        check,
        data_dir,
        attempts: &attempts,
        observed: &watch.observed,
        publisher: watch.publisher,
        stopped: watch.stopped,
    };
    let violations = facts.judge(notes, &mut outcome.stats);
    outcome.violations.extend(violations);
    Ok(())
}

/// The harness while the two processes run: it reads the manifest and the
/// lock file over and over, kills or stops the process that the manifest
/// names as its publisher at the planned moment, and tells the processes to
/// end when the check has seen what it was waiting for. Nothing here
/// depends on how fast the machine is: the other process gets as long as
/// it needs to take over, within a generous limit.
struct Watch<'a> {
    check: &'a Check,
    observed: Observed,
    started: Instant,
    stop_file: PathBuf,
    /// The process that was killed or stopped, and when, on the harness's
    /// clock and in milliseconds since the Unix epoch.
    publisher: Option<usize>,
    disturbed_at: Option<(Instant, u64)>,
    /// Whether the publisher is stopped at this moment.
    asleep: bool,
    /// From when to when it was stopped, once it has been woken, in
    /// milliseconds since the Unix epoch.
    stopped: Option<(u64, u64)>,
    /// When the harness saw what it was waiting for; the processes are
    /// told to end a little later.
    seen_enough: Option<Instant>,
    told_to_end: bool,
}

impl<'a> Watch<'a> {
    fn new(check: &'a Check, stop_file: PathBuf) -> Self {
        Self {
            check,
            observed: Observed::default(),
            started: Instant::now(),
            stop_file,
            publisher: None,
            disturbed_at: None,
            asleep: false,
            stopped: None,
            seen_enough: None,
            told_to_end: false,
        }
    }

    /// Watches until both processes have ended.
    async fn run(&mut self, workers: &mut [Worker], dir: &Path) -> Result<(), String> {
        let deadline = self.started + Duration::from_millis(MAX_RUN_MS) + EXIT_PATIENCE;
        while !workers.iter_mut().all(Worker::has_exited) {
            self.observed.look(dir);
            self.interfere(workers).await?;
            self.wake(workers)?;
            self.end_when_done(workers)?;
            if Instant::now() > deadline {
                return Err("the compactor processes did not end in time".to_string());
            }
            tokio::time::sleep(OBSERVE_EVERY).await;
        }
        self.observed.look(dir);
        Ok(())
    }

    /// Kills or stops the publisher, once, when the planned moment has come
    /// and a manifest shows who the publisher is.
    async fn interfere(&mut self, workers: &mut [Worker]) -> Result<(), String> {
        let due = self.started.elapsed() >= Duration::from_millis(KILL_AFTER_MS);
        if self.check.fate == Fate::Lives || self.publisher.is_some() || !due {
            return Ok(());
        }
        let Some(publisher) = self.observed.publisher() else {
            return Ok(());
        };
        if self.check.fate == Fate::Killed {
            let _ = workers[publisher].child.kill();
        } else {
            stop(&workers[publisher]).await?;
            self.asleep = true;
        }
        self.publisher = Some(publisher);
        self.disturbed_at = Some((Instant::now(), unix_ms()));
        Ok(())
    }

    /// Whether the other process has finished a pass that published, or
    /// was refused because of the advisory lock, since the publisher was
    /// killed or stopped; and whether the time it had for that is over.
    fn other_is_through(&self, workers: &[Worker]) -> (bool, bool) {
        let (Some(publisher), Some((at, at_ms))) = (self.publisher, self.disturbed_at) else {
            return (false, false);
        };
        let through = workers[1 - publisher].attempts().iter().any(|attempt| {
            attempt.at_ms >= at_ms
                && (attempt.result == "published"
                    || (self.asleep && attempt.detail.contains(ADVISORY_REFUSAL)))
        });
        let patience = Duration::from_millis(self.check.lease_ms + TAKEOVER_PATIENCE_MS);
        (through, at.elapsed() >= patience)
    }

    /// Lets a stopped publisher go on once the other process has taken the
    /// directory over and finished a pass in it, or cannot because the
    /// publisher was stopped inside a publish, or has had all its time.
    fn wake(&mut self, workers: &[Worker]) -> Result<(), String> {
        if !self.asleep {
            return Ok(());
        }
        let (through, out_of_time) = self.other_is_through(workers);
        let (Some(publisher), Some((_, from_ms))) = (self.publisher, self.disturbed_at) else {
            return Ok(());
        };
        if through || out_of_time {
            signal(&workers[publisher], "CONT")?;
            self.stopped = Some((from_ms, unix_ms()));
            self.asleep = false;
            self.seen_enough = Some(Instant::now());
        }
        Ok(())
    }

    /// Tells both processes to end, by the stop file, a moment after the
    /// check has seen what it was waiting for. A pass that is under way
    /// is finished first in any case.
    fn end_when_done(&mut self, workers: &[Worker]) -> Result<(), String> {
        if self.told_to_end {
            return Ok(());
        }
        let never_published = self.publisher.is_none()
            && self.started.elapsed() >= Duration::from_millis(TAKEOVER_PATIENCE_MS);
        match self.check.fate {
            Fate::Lives if self.started.elapsed() >= Duration::from_millis(RUN_MS) => {
                self.seen_enough.get_or_insert(self.started);
            }
            Fate::Killed if self.seen_enough.is_none() => {
                let (through, out_of_time) = self.other_is_through(workers);
                if through || out_of_time || never_published {
                    self.seen_enough = Some(Instant::now());
                }
            }
            Fate::Stalled if never_published => {
                self.seen_enough.get_or_insert(Instant::now());
            }
            _ => {}
        }
        let settled = Duration::from_millis(AFTER_MS);
        if self.seen_enough.is_some_and(|at| at.elapsed() >= settled) {
            std::fs::write(&self.stop_file, b"stop").map_err(|error| error.to_string())?;
            self.told_to_end = true;
        }
        Ok(())
    }
}

/// Sends a signal to a compactor process with kill(1).
fn signal(worker: &Worker, name: &str) -> Result<(), String> {
    let sent = Command::new("kill")
        .arg(format!("-{name}"))
        .arg(worker.child.id().to_string())
        .status();
    match sent {
        Ok(status) if status.success() => Ok(()),
        Ok(status) => Err(format!("kill -{name} ended with {status}")),
        Err(error) => Err(format!("kill -{name} could not be run: {error}")),
    }
}

/// Stops a process and waits until every thread of it has stopped: a thread
/// inside a system call, such as a flush to disk, stops only when the call
/// returns, which can take some tenths of a second.
async fn stop(worker: &Worker) -> Result<(), String> {
    signal(worker, "STOP")?;
    let deadline = Instant::now() + STOP_PATIENCE;
    while !all_threads_stopped(worker.child.id()) {
        if Instant::now() > deadline {
            return Err("a compactor process did not stop on SIGSTOP".to_string());
        }
        tokio::time::sleep(OBSERVE_EVERY).await;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn all_threads_stopped(pid: u32) -> bool {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return false;
    };
    tasks.filter_map(Result::ok).all(|task| {
        std::fs::read_to_string(task.path().join("stat"))
            .ok()
            .and_then(|stat| thread_state(&stat))
            == Some('T')
    })
}

/// On systems without procfs, `ps` reports the whole process state; a
/// process stopped by SIGSTOP is in state `T` (possibly with modifiers).
#[cfg(not(target_os = "linux"))]
fn all_threads_stopped(pid: u32) -> bool {
    let output = Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output();
    let Ok(output) = output else {
        return false;
    };
    if !output.status.success() {
        return false;
    }
    String::from_utf8_lossy(&output.stdout)
        .trim_start()
        .starts_with('T')
}

/// The state letter in the text of `/proc/<pid>/stat`: the field after the
/// command name, which stands in parentheses and may hold spaces and
/// parentheses of its own.
#[cfg(any(target_os = "linux", test))]
fn thread_state(stat: &str) -> Option<char> {
    stat.rsplit_once(')')?.1.trim_start().chars().next()
}

async fn wait_ready(workers: &mut [Worker]) -> Result<(), String> {
    let deadline = Instant::now() + READY_TIMEOUT;
    while !workers.iter().all(Worker::ready) {
        if workers.iter_mut().any(Worker::has_exited) {
            return Err("a compactor process ended before it was ready; see its log".to_string());
        }
        if Instant::now() > deadline {
            return Err(
                "the compactor processes did not open their hot stores in time".to_string(),
            );
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}

/// Everything one check gathered, ready to be judged.
struct Facts<'a> {
    check: &'a Check,
    data_dir: &'a Path,
    attempts: &'a [Vec<Attempt>],
    observed: &'a Observed,
    /// The process that was killed or stopped, in a takeover check.
    publisher: Option<usize>,
    /// From when to when the publisher was stopped, in milliseconds since
    /// the Unix epoch.
    stopped: Option<(u64, u64)>,
}

impl Facts<'_> {
    fn violation(&self, detail: String) -> Violation {
        Violation::of_namespace(Invariant::OneCompactor, &shared_namespace(), detail)
    }

    fn published(&self, writer: usize) -> Vec<&Attempt> {
        self.attempts[writer]
            .iter()
            .filter(|attempt| attempt.result == "published")
            .collect()
    }

    fn judge(&self, notes: &mut Vec<String>, stats: &mut RunStats) -> Vec<Violation> {
        let mut violations = Vec::new();
        for (writer, owner) in OWNERS.iter().enumerate() {
            let refused = self.attempts[writer]
                .iter()
                .filter(|a| a.result == "locked")
                .count();
            notes.push(format!(
                "{owner} published {} times and was refused {refused} times",
                self.published(writer).len()
            ));
            for attempt in self.attempts[writer].iter().filter(|a| a.result == "error") {
                violations.push(self.violation(format!(
                    "{owner} failed in round {} with an error that is not the lock error: {}",
                    attempt.round, attempt.detail
                )));
            }
            // The killed process was the publisher, so it was at work; on
            // a slow machine the kill can land before its first pass has
            // returned and reported itself.
            let killed = self.check.fate == Fate::Killed && self.publisher == Some(writer);
            if self.attempts[writer].is_empty() && !killed {
                violations.push(self.violation(format!("{owner} made no attempt at all")));
            }
        }
        match (self.check.fate, self.publisher) {
            (Fate::Lives, _) => violations.extend(self.judge_single_publisher()),
            (_, Some(first)) => violations.extend(self.judge_takeover(first)),
            (_, None) => violations.push(self.violation(
                "no manifest appeared before the processes ended, so no publisher could be killed or stopped".to_string(),
            )),
        }
        violations.extend(self.judge_directory(stats));
        violations
    }

    /// While both live: exactly one owner publishes, every manifest and
    /// every lock file names it, and the other is refused every time.
    fn judge_single_publisher(&self) -> Vec<Violation> {
        let mut violations = Vec::new();
        let publishers: Vec<usize> = (0..OWNERS.len())
            .filter(|writer| !self.published(*writer).is_empty())
            .collect();
        let [winner] = publishers[..] else {
            violations.push(self.violation(format!(
                "{} compactors published; exactly one must",
                publishers.len()
            )));
            return violations;
        };
        let loser = 1 - winner;
        for attempt in &self.attempts[loser] {
            let by_winner =
                attempt.detail == OWNERS[winner] || attempt.detail.contains(ADVISORY_REFUSAL);
            if attempt.result == "locked" && !by_winner {
                violations.push(self.violation(format!(
                    "{} was refused in round {} by a lock of '{}', not of {}",
                    OWNERS[loser], attempt.round, attempt.detail, OWNERS[winner]
                )));
            }
        }
        for (generation, owner) in &self.observed.manifests {
            if owner != OWNERS[winner] {
                violations.push(self.violation(format!(
                    "manifest generation {generation} was published by {owner}, the others by {}",
                    OWNERS[winner]
                )));
            }
        }
        for (_, owner) in &self.observed.lock_owners {
            if owner != OWNERS[winner] {
                violations.push(self.violation(format!(
                    "the lock file named {owner} while {} was publishing",
                    OWNERS[winner]
                )));
            }
        }
        violations
    }

    /// After the publisher was killed, or stopped for longer than its
    /// lease: the other must get the directory once the lease is out. And
    /// at no time, before or after, may a process take the directory while
    /// the lease of the other is still running. (With these short leases a
    /// live owner that a loaded machine keeps from renewing in time may
    /// lose the directory before it is killed; that is the lease at work,
    /// not two owners at once.) What a woken process may have harmed is
    /// judged with the directory: every published span must still be there.
    fn judge_takeover(&self, first: usize) -> Vec<Violation> {
        let mut violations = Vec::new();
        let second = 1 - first;
        for handover in &self.observed.handovers {
            if handover.seen_at_ms < handover.lease_end_ms {
                violations.push(self.violation(format!(
                    "the lock file named {} while the lease of {} had {} ms left",
                    handover.to,
                    handover.from,
                    handover.lease_end_ms - handover.seen_at_ms
                )));
            }
        }
        let took_over = !self.published(second).is_empty()
            || self
                .observed
                .manifests
                .iter()
                .any(|(_, owner)| owner == OWNERS[second]);
        if !took_over && !self.stopped_inside_a_publish(second) {
            violations.push(self.violation(format!(
                "{} never got the directory although {} was {} for {} ms and the lease is {} ms",
                OWNERS[second],
                OWNERS[first],
                if self.check.fate == Fate::Killed {
                    "dead"
                } else {
                    "stopped"
                },
                self.check.lease_ms + TAKEOVER_PATIENCE_MS,
                self.check.lease_ms
            )));
        }
        violations
    }

    /// Whether the publisher was stopped while it was inside a publish. It
    /// keeps the directory's advisory lock then, nobody can take the
    /// directory over, rightly, and the other process is refused because
    /// of that lock for as long as the stop lasts. The refusal of an
    /// attempt is reported up to a second after the attempt began.
    fn stopped_inside_a_publish(&self, other: usize) -> bool {
        let Some((from_ms, to_ms)) = self.stopped else {
            return false;
        };
        self.attempts[other].iter().any(|attempt| {
            attempt.result == "locked"
                && attempt.detail.contains(ADVISORY_REFUSAL)
                && (from_ms..=to_ms + ADVISORY_WAIT_MS).contains(&attempt.at_ms)
        })
    }

    /// Generations never go down, the final manifest passes invariant d,
    /// every span reported as compacted is in a segment and identical, and
    /// a compactor that never published left no file behind.
    fn judge_directory(&self, stats: &mut RunStats) -> Vec<Violation> {
        let mut violations = Vec::new();
        let namespace = shared_namespace();
        for pair in self.observed.manifests.windows(2) {
            if pair[1].0 < pair[0].0 {
                violations.push(self.violation(format!(
                    "the manifest generation went down from {} to {}",
                    pair[0].0, pair[1].0
                )));
            }
        }
        let check = check_namespace_dir(self.data_dir, &namespace, None);
        violations.extend(check.violations.iter().cloned());
        match stored_spans(self.data_dir, &namespace) {
            Ok(stored) => violations.extend(self.judge_stored(&stored, stats)),
            Err(problem) => violations.push(self.violation(problem)),
        }
        if self.check.fate == Fate::Lives {
            // The refused compactor writes no file at all, and the winner
            // removes what it replaces: nothing unreferenced may be left.
            let dir = namespace_dir(self.data_dir, &namespace);
            for file in
                unreferenced_files(&dir, &check.referenced, SystemTime::now()).unwrap_or_default()
            {
                violations.push(self.violation(format!(
                    "{} is named by no manifest although no process was killed or stopped",
                    file.path.display()
                )));
            }
        }
        violations
    }

    /// Every span a compactor reports as compacted is in a segment,
    /// identical. A successful pass compacts every hot span, so that is
    /// everything the process wrote up to its last published round.
    fn judge_stored(
        &self,
        stored: &BTreeMap<(String, String), Span>,
        stats: &mut RunStats,
    ) -> Vec<Violation> {
        let namespace = shared_namespace();
        let mut violations = Vec::new();
        let mut expected_traces = BTreeSet::new();
        for (writer, owner) in OWNERS.iter().enumerate() {
            let Some(last) = self
                .published(writer)
                .iter()
                .map(|attempt| attempt.round)
                .max()
            else {
                continue;
            };
            for span in (0..=last).flat_map(|round| round_spans(self.check.seed, writer, round)) {
                expected_traces.insert(span.trace_id.clone());
                stats.spans_verified += 1;
                let problem = match stored.get(&(span.trace_id.clone(), span.span_id.clone())) {
                    Some(found) if *found == span => continue,
                    Some(found) => format!(
                        "a span {owner} compacted is not identical in its segment: {}",
                        span_difference(&span, found)
                    ),
                    None => format!("a span {owner} reported as compacted is in no segment"),
                };
                violations.push(Violation::of_span(
                    Invariant::OneCompactor,
                    &namespace,
                    &span.trace_id,
                    &span.span_id,
                    problem,
                ));
            }
        }
        stats.traces_verified += expected_traces.len() as u64;
        stats.verifications += 1;
        violations
    }
}

/// Every span in the namespace's segments, by (trace id, span id); a later
/// segment's copy replaces an earlier one's.
fn stored_spans(
    data_dir: &Path,
    namespace: &Namespace,
) -> Result<BTreeMap<(String, String), Span>, String> {
    let path = namespace_dir(data_dir, namespace).join(MANIFEST_FILE);
    let bytes = std::fs::read(&path).map_err(|error| format!("no final manifest: {error}"))?;
    let manifest: SegmentManifest =
        serde_json::from_slice(&bytes).map_err(|error| format!("final manifest: {error}"))?;
    let mut stored = BTreeMap::new();
    for entry in &manifest.segments {
        let Some(pack_file) = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
        else {
            continue;
        };
        let bytes = std::fs::read(data_dir.join(&pack_file.path))
            .map_err(|error| format!("{}: {error}", pack_file.path))?;
        let pack =
            decode_trace_pack(&bytes).map_err(|error| format!("{}: {error}", pack_file.path))?;
        for trace_id in pack.trace_ids().map_err(|error| error.to_string())? {
            let spans = pack
                .read_trace(&trace_id)
                .map_err(|error| error.to_string())?
                .unwrap_or_default();
            for span in spans {
                stored.insert((trace_id.clone(), span.span_id.clone()), span);
            }
        }
    }
    Ok(stored)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attempt(round: u32, at_ms: u64, result: &str, detail: &str) -> Attempt {
        Attempt {
            round,
            at_ms,
            result: result.to_string(),
            detail: detail.to_string(),
        }
    }

    fn facts<'a>(
        check: &'a Check,
        attempts: &'a [Vec<Attempt>],
        observed: &'a Observed,
        publisher: Option<usize>,
    ) -> Facts<'a> {
        Facts {
            check,
            data_dir: Path::new("/nonexistent"),
            attempts,
            observed,
            publisher,
            stopped: None,
        }
    }

    fn plain_check() -> Check {
        Check {
            seed: 1,
            lease_ms: 300,
            fate: Fate::Lives,
        }
    }

    fn observed(manifests: &[(u64, &str)], locks: &[(u64, &str)]) -> Observed {
        Observed {
            manifests: manifests
                .iter()
                .map(|(g, o)| (*g, (*o).to_string()))
                .collect(),
            lock_owners: locks.iter().map(|(t, o)| (*t, (*o).to_string())).collect(),
            ..Observed::default()
        }
    }

    fn lock(owner: &str, lease_expires_unix_ms: u64) -> LockFile {
        LockFile {
            owner: owner.to_string(),
            lease_expires_unix_ms,
        }
    }

    #[test]
    fn checks_of_every_kind_come_up_and_only_live_ones_have_long_leases() {
        let mut fates = Vec::new();
        for seed in 0..60 {
            let check = Check::new(seed);
            assert_eq!(
                check.fate == Fate::Lives,
                LIVE_LEASES_MS.contains(&check.lease_ms),
                "{}",
                check.describe()
            );
            // A live owner must have to renew its lease to keep it.
            assert!(check.fate != Fate::Lives || check.lease_ms < RUN_MS);
            fates.push(check.fate);
        }
        for fate in [Fate::Lives, Fate::Killed, Fate::Stalled] {
            assert!(fates.iter().filter(|seen| **seen == fate).count() > 5);
        }
    }

    #[test]
    fn the_state_of_a_thread_is_read_past_a_command_name_with_parentheses() {
        assert_eq!(thread_state("4242 (tokio-runtime-w) T 1 4242"), Some('T'));
        assert_eq!(thread_state("7 (a (b) c) S 1 7 7"), Some('S'));
        assert_eq!(thread_state("no parentheses"), None);
    }

    #[test]
    fn the_two_writers_never_share_a_trace_and_rounds_are_repeatable() {
        let first = round_spans(7, 0, 3);
        assert_eq!(first, round_spans(7, 0, 3));
        assert_eq!(first.len() as u32, TRACES_PER_ROUND * SPANS_PER_TRACE);
        let ids = |spans: &[Span]| -> BTreeSet<String> {
            spans.iter().map(|span| span.trace_id.clone()).collect()
        };
        assert!(ids(&first).is_disjoint(&ids(&round_spans(7, 1, 3))));
        assert!(ids(&first).is_disjoint(&ids(&round_spans(7, 0, 4))));
    }

    #[test]
    fn job_arguments_round_trip() {
        let job = Job {
            data_dir: PathBuf::from("/data"),
            go_file: PathBuf::from("/work/go"),
            writer: 1,
            seed: 99,
            lease_ms: 300,
            run_ms: 2500,
        };
        let arguments = job.arguments();
        assert_eq!(arguments[0], COMPACTOR_MODE);
        let parsed = Job::parse(&arguments[1..]).expect("arguments parse");
        assert_eq!(
            (parsed.writer, parsed.seed, parsed.lease_ms, parsed.run_ms),
            (1, 99, 300, 2500)
        );
        assert!(Job::parse(&arguments[2..]).is_err());
    }

    #[test]
    fn one_publisher_and_one_refused_compactor_pass() {
        let check = plain_check();
        let attempts = vec![
            vec![
                attempt(0, 10, "published", ""),
                attempt(1, 20, "published", ""),
            ],
            vec![
                attempt(0, 12, "locked", "compactor-a"),
                attempt(1, 22, "locked", "compactor-a"),
            ],
        ];
        let observed = observed(
            &[(1, "compactor-a"), (4, "compactor-a")],
            &[(5, "compactor-a")],
        );
        let facts = facts(&check, &attempts, &observed, None);
        assert!(facts.judge_single_publisher().is_empty());
    }

    #[test]
    fn two_publishers_are_flagged() {
        let check = plain_check();
        let attempts = vec![
            vec![attempt(0, 10, "published", "")],
            vec![
                attempt(0, 12, "locked", "compactor-a"),
                attempt(1, 22, "published", ""),
            ],
        ];
        let observed = observed(&[(1, "compactor-a"), (4, "compactor-b")], &[]);
        let violations = facts(&check, &attempts, &observed, None).judge_single_publisher();
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].invariant, Invariant::OneCompactor);
        assert!(violations[0].detail.contains("2 compactors published"));
    }

    #[test]
    fn a_manifest_or_lock_of_the_refused_owner_is_flagged() {
        let check = plain_check();
        let attempts = vec![
            vec![attempt(0, 10, "published", "")],
            vec![attempt(0, 12, "locked", "somebody-else")],
        ];
        let observed = observed(
            &[(1, "compactor-a"), (2, "compactor-b")],
            &[(5, "compactor-a"), (6, "compactor-b")],
        );
        let violations = facts(&check, &attempts, &observed, None).judge_single_publisher();
        let details: Vec<&str> = violations.iter().map(|v| v.detail.as_str()).collect();
        assert_eq!(details.len(), 3, "{details:?}");
        assert!(details[0].contains("by a lock of 'somebody-else'"));
        assert!(details[1].contains("generation 2 was published by compactor-b"));
        assert!(details[2].contains("the lock file named compactor-b"));
    }

    #[test]
    fn errors_other_than_the_lock_error_and_idle_compactors_are_flagged() {
        let check = plain_check();
        let attempts = vec![vec![attempt(0, 10, "error", "disk full")], Vec::new()];
        let observed = Observed::default();
        let mut notes = Vec::new();
        let violations =
            facts(&check, &attempts, &observed, None).judge(&mut notes, &mut RunStats::default());
        let details: Vec<&str> = violations.iter().map(|v| v.detail.as_str()).collect();
        assert!(
            details.iter().any(|detail| detail.contains("disk full")),
            "{details:?}"
        );
        assert!(
            details
                .iter()
                .any(|detail| detail.contains("compactor-b made no attempt"))
        );
        assert!(
            details
                .iter()
                .any(|detail| detail.contains("0 compactors published"))
        );
        assert_eq!(notes.len(), 2);
    }

    #[test]
    fn a_takeover_inside_a_running_lease_or_none_after_the_kill_is_flagged() {
        let check = Check {
            seed: 1,
            lease_ms: 300,
            fate: Fate::Killed,
        };
        let good = vec![
            vec![attempt(0, 100, "published", "")],
            vec![
                attempt(0, 110, "locked", "compactor-a"),
                attempt(9, 900, "published", ""),
            ],
        ];
        // The owner's lease ran to 800; the other is first seen at 880.
        let mut late = Observed::default();
        late.saw_lock(50, lock("compactor-a", 350));
        late.saw_lock(500, lock("compactor-a", 800));
        late.saw_lock(880, lock("compactor-b", 1_180));
        assert_eq!(late.handovers.len(), 1);
        assert!(
            facts(&check, &good, &late, Some(0))
                .judge_takeover(0)
                .is_empty()
        );

        // The other is seen at 690 although the owner's lease ran to 800.
        let mut early = Observed::default();
        early.saw_lock(500, lock("compactor-a", 800));
        early.saw_lock(690, lock("compactor-b", 990));
        let violations = facts(&check, &good, &early, Some(0)).judge_takeover(0);
        assert_eq!(violations.len(), 1);
        assert!(
            violations[0].detail.contains(
                "the lock file named compactor-b while the lease of compactor-a had 110 ms left"
            ),
            "{violations:?}"
        );

        // A publisher killed inside its first pass never reported an
        // attempt; it is not an idle compactor.
        let unreported = vec![Vec::new(), good[1].clone()];
        let violations = facts(&check, &unreported, &late, Some(0))
            .judge(&mut Vec::new(), &mut RunStats::default());
        assert!(
            violations
                .iter()
                .all(|violation| !violation.detail.contains("made no attempt")),
            "{violations:?}"
        );

        let never = vec![
            vec![attempt(0, 100, "published", "")],
            vec![attempt(0, 110, "locked", "compactor-a")],
        ];
        let violations = facts(&check, &never, &Observed::default(), Some(0)).judge_takeover(0);
        assert_eq!(violations.len(), 1);
        assert!(violations[0].detail.contains("never got the directory"));

        // A publisher stopped inside a publish keeps the advisory lock: the
        // other cannot take the directory over, and need not.
        let stalled = Check {
            seed: 1,
            lease_ms: 300,
            fate: Fate::Stalled,
        };
        let refused = vec![
            vec![attempt(0, 100, "published", "")],
            vec![attempt(
                4,
                1_700,
                "locked",
                "a process that keeps the directory's advisory lock",
            )],
        ];
        let nothing_seen = Observed::default();
        let mut kept = facts(&stalled, &refused, &nothing_seen, Some(0));
        kept.stopped = Some((600, 2_900));
        assert!(kept.judge_takeover(0).is_empty());
        // Such a refusal from before the stop says nothing about it.
        kept.stopped = Some((2_000, 4_000));
        assert_eq!(kept.judge_takeover(0).len(), 1);
    }
}

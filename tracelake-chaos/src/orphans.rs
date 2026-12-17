//! Orphan files: unreferenced files under `segments/` are removed once they
//! are older than the grace period, and nothing else is.
//!
//! One check makes real orphans and plants more. A server armed with the
//! crash point `after_segment_create` dies with the files of a segment
//! written, under their staged names, and no manifest naming them. While it
//! is down the harness puts further files beside them: segment files and
//! manifest temporary files that look old, a segment file that is fresh, a
//! staged file that is fresh, and files with names the cleaner does not
//! know. After the restart the cleaner, which runs at start-up, must remove
//! the old unreferenced files and every staged file, whatever its age, and
//! only those; after the grace period and a compaction pass the fresh
//! segment file must be gone too. Throughout, every file a manifest names
//! is intact and every acknowledged span can be fetched.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};
use tracelake_core::Span;

use crate::check::{Invariant, Violation, check_trace};
use crate::client::{Client, Request};
use crate::exec::{Death, RunOutcome, RunSettings};
use crate::manifest::{FileClass, check_namespace_dir, namespace_dir, unreferenced_files};
use crate::rng::Rng;
use crate::server::{
    Launch, ServerEnv, ServerProcess, ended_by_sigkill, failpoint_line, free_port, log_since,
};
use crate::spans::{Namespace, Seat, json_span, start_in_slot, trace_id};

/// The crash point that leaves a segment's files without a manifest entry,
/// armed for its second arrival: the first compaction publishes a segment,
/// the second dies after writing its files.
const FAILPOINT: &str = "after_segment_create:2";

/// How long a planted "old" file claims to have existed.
const OLD_AGE: Duration = Duration::from_secs(3_600);

/// The cleaner must have run this long before a fresh file reaches the
/// grace period, for "the fresh file was spared" to be a finding and not a
/// coincidence of timing.
const FRESH_MARGIN: Duration = Duration::from_millis(500);

/// How long the cleaner gets, beyond the dead owner's lease, to remove what
/// it must after a start, and after a compaction pass.
const CLEANER_PATIENCE: Duration = Duration::from_secs(15);

const READY_TIMEOUT: Duration = Duration::from_secs(60);
const REQUEST_PATIENCE: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(25);

/// Planted files with old modification times that the cleaner must remove.
const OLD_REMOVABLE: [&str; 7] = [
    "segment-000777.tracepack",
    "segment-000777.bloom",
    "segment-000778.columns#4711",
    "segment-000779.summary.18a4f-2c-1.staged#4713",
    "manifest.json#4712",
    "manifest.json.tmp",
    "manifest.lock.tmp",
];

/// A planted staged file with a fresh modification time. Nothing but a
/// compaction that holds the directory writes such a name, and none is at
/// work when the cleaner runs, so it goes at once.
const FRESH_STAGED: &str = "segment-000889.tracepack.18a4f-2c-0.staged";

/// A planted file with a fresh modification time: spared until the grace
/// period has passed.
const FRESH_REMOVABLE: &str = "segment-000888.tracepack";

/// Planted old files whose names the cleaner does not know; it must never
/// touch them. The last one only looks like a staged file: its token is
/// not one a compaction writes.
const UNKNOWN: [&str; 3] = [
    "notes.txt",
    "segment-000999.backup",
    "segment-000999.tracepack.COPY.staged",
];

const PLANTED_CONTENT: &[u8] = b"planted by the chaos harness";

fn namespace() -> Namespace {
    Namespace {
        tenant_id: "chaos".to_string(),
        namespace: "orphans".to_string(),
    }
}

fn batch(seed: u64, first_trace: u32, traces: u32) -> Vec<Span> {
    let namespace = namespace();
    let mut rng = Rng::derive(seed, u64::from(first_trace), 0);
    let mut spans = Vec::new();
    for trace_no in first_trace..first_trace + traces {
        let id = trace_id(seed, 0, trace_no);
        for span_no in 1..=3 {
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

/// Runs one orphan check. Returns its outcome and what it observed.
pub async fn run(seed: u64, settings: &RunSettings) -> (RunOutcome, Vec<String>) {
    let mut check = match Check::new(seed, settings) {
        Ok(check) => check,
        Err(problem) => {
            let outcome = RunOutcome {
                violations: vec![Violation::general(Invariant::Harness, problem)],
                ..RunOutcome::default()
            };
            return (outcome, Vec::new());
        }
    };
    if let Err(problem) = check.run().await {
        check
            .outcome
            .violations
            .push(Violation::general(Invariant::Harness, problem));
    }
    (check.outcome, check.notes)
}

struct Check<'a> {
    seed: u64,
    settings: &'a RunSettings,
    env: ServerEnv,
    data_dir: PathBuf,
    log_path: PathBuf,
    port: u16,
    server: Option<ServerProcess>,
    client: Client,
    /// Every acknowledged span, by trace id and span id.
    stored: BTreeMap<String, BTreeMap<String, Span>>,
    outcome: RunOutcome,
    notes: Vec<String>,
}

impl<'a> Check<'a> {
    fn new(seed: u64, settings: &'a RunSettings) -> Result<Self, String> {
        let mut rng = Rng::new(seed);
        let env = ServerEnv {
            compact_interval_ms: 0,
            manifest_lease_ms: *rng.pick(&[200, 400]),
            orphan_grace_ms: *rng.pick(&[3_000, 4_000, 5_000]),
            compact_max_spans: None,
            compact_max_segments: None,
        };
        let data_dir = settings.work_dir.join("data");
        std::fs::create_dir_all(&data_dir).map_err(|error| error.to_string())?;
        let port = free_port().map_err(|error| error.to_string())?;
        Ok(Self {
            seed,
            settings,
            notes: vec![format!(
                "grace {} ms, lease {} ms",
                env.orphan_grace_ms, env.manifest_lease_ms
            )],
            env,
            data_dir,
            log_path: settings.work_dir.join("server.log"),
            port,
            server: None,
            client: Client::new(port),
            stored: BTreeMap::new(),
            outcome: RunOutcome::default(),
        })
    }

    fn dir(&self) -> PathBuf {
        namespace_dir(&self.data_dir, &namespace())
    }

    fn fail(&mut self, detail: String) {
        self.outcome.violations.push(Violation::of_namespace(
            Invariant::Orphans,
            &namespace(),
            detail,
        ));
    }

    async fn start(&mut self, failpoint: Option<&str>) -> Result<(), String> {
        self.server = None;
        let launch = Launch {
            exe: &self.settings.exe,
            data_dir: &self.data_dir,
            log_path: &self.log_path,
            env: &self.env,
            port: self.port,
            failpoint,
        };
        self.server = Some(
            ServerProcess::start(&launch)
                .map_err(|error| format!("the server could not be started: {error}"))?,
        );
        self.client = Client::new(self.port);
        self.client.wait_ready(&namespace(), READY_TIMEOUT).await
    }

    async fn write(&mut self, spans: &[Span]) -> Result<(), String> {
        let reply = self
            .client
            .send_patiently(&Request::post_spans(spans), REQUEST_PATIENCE)
            .await?;
        if reply.status != 200 {
            return Err(format!(
                "POST /v1/spans was answered {}: {}",
                reply.status,
                reply.text()
            ));
        }
        for span in spans {
            self.stored
                .entry(span.trace_id.clone())
                .or_default()
                .insert(span.span_id.clone(), span.clone());
        }
        Ok(())
    }

    async fn compact(&mut self) -> Result<(), String> {
        let reply = self
            .client
            .send_patiently(&Request::compact(), REQUEST_PATIENCE)
            .await?;
        if reply.status != 200 {
            return Err(format!(
                "POST /v1/compact was answered {}: {}",
                reply.status,
                reply.text()
            ));
        }
        Ok(())
    }

    async fn run(&mut self) -> Result<(), String> {
        self.make_real_orphans().await?;
        let real = self.real_orphans()?;
        let planted_at = self.plant()?;
        self.notes.push(format!(
            "{} files planted beside them",
            OLD_REMOVABLE.len() + 2 + UNKNOWN.len()
        ));

        self.start(None).await?;
        let mut doomed: Vec<PathBuf> = real;
        let planted = OLD_REMOVABLE.iter().chain(std::iter::once(&FRESH_STAGED));
        doomed.extend(planted.map(|name| self.dir().join(name)));
        self.doomed_files_go_at_start_up(&doomed, planted_at).await;
        self.check_intact("after the start-up clean").await?;

        // Past the grace period the fresh file is an orphan like the rest;
        // the cleaner that follows a compaction pass must take it.
        let grace = Duration::from_millis(self.env.orphan_grace_ms);
        let age = SystemTime::now()
            .duration_since(planted_at)
            .unwrap_or_default();
        tokio::time::sleep((grace + FRESH_MARGIN).saturating_sub(age)).await;
        self.compact().await?;
        self.fresh_file_goes_after_the_grace().await;
        self.check_intact("after the grace period and a compaction pass")
            .await?;
        self.nothing_unreferenced_is_left();
        Ok(())
    }

    /// Writes and compacts one segment, then lets the crash point kill the
    /// server after it wrote the files of a second one.
    async fn make_real_orphans(&mut self) -> Result<(), String> {
        self.start(Some(FAILPOINT)).await?;
        let first = batch(self.seed, 1, 3);
        self.write(&first).await?;
        self.compact().await?;
        let second = batch(self.seed, 4, 2);
        self.write(&second).await?;
        // This compaction does not come back: the server dies in it.
        let _ = self.client.send(&Request::compact()).await;
        let deadline = Instant::now() + READY_TIMEOUT;
        let status = loop {
            let exited = self
                .server
                .as_mut()
                .and_then(|server| server.exited().ok().flatten());
            if let Some(status) = exited {
                break status;
            }
            if Instant::now() > deadline {
                return Err("the server did not die at its crash point".to_string());
            }
            tokio::time::sleep(POLL).await;
        };
        let name = FAILPOINT.split(':').next().unwrap_or(FAILPOINT);
        if !ended_by_sigkill(status)
            || !log_since(&self.log_path, 0).contains(&failpoint_line(name))
        {
            return Err(format!(
                "the server ended ({status}) but not at crash point {name}"
            ));
        }
        self.server = None;
        self.outcome.failpoint_hit = true;
        self.outcome.deaths.push(Death {
            step: None,
            during: "second POST /v1/compact".to_string(),
            cause: format!("crash point {name}"),
            delay_us: None,
            request: "in flight".to_string(),
        });
        Ok(())
    }

    /// Finds the files the killed compaction left without a manifest entry.
    /// Staged files stay as fresh as they are: the start-up clean has to
    /// remove them at any age. A file under its final name is made to look
    /// old, so that the clean has to remove it too.
    fn real_orphans(&mut self) -> Result<Vec<PathBuf>, String> {
        let check = check_namespace_dir(&self.data_dir, &namespace(), None);
        self.outcome.violations.extend(check.violations);
        let orphans = unreferenced_files(&self.dir(), &check.referenced, SystemTime::now())
            .map_err(|error| error.to_string())?;
        if orphans.is_empty() {
            return Err("the crash point left no unreferenced segment file".to_string());
        }
        let mut paths = Vec::new();
        let mut staged = 0;
        for orphan in orphans {
            if orphan.class == FileClass::Staged {
                staged += 1;
            } else {
                set_age(&orphan.path, OLD_AGE)?;
            }
            paths.push(orphan.path);
        }
        self.notes.push(format!(
            "the crash point left {} files, {staged} of them under staged names",
            paths.len()
        ));
        Ok(paths)
    }

    /// Plants the old, fresh, and unknown files. Returns when the fresh
    /// ones were written.
    fn plant(&mut self) -> Result<SystemTime, String> {
        let dir = self.dir();
        for name in OLD_REMOVABLE.iter().chain(&UNKNOWN) {
            let path = dir.join(name);
            std::fs::write(&path, PLANTED_CONTENT).map_err(|error| error.to_string())?;
            set_age(&path, OLD_AGE)?;
        }
        for name in [FRESH_STAGED, FRESH_REMOVABLE] {
            std::fs::write(dir.join(name), PLANTED_CONTENT).map_err(|error| error.to_string())?;
        }
        Ok(SystemTime::now())
    }

    /// After the restart the old unreferenced files and the staged files
    /// disappear, while the fresh segment file is still younger than the
    /// grace period and stays.
    async fn doomed_files_go_at_start_up(&mut self, old: &[PathBuf], planted_at: SystemTime) {
        let started = Instant::now();
        let patience = CLEANER_PATIENCE + Duration::from_millis(self.env.manifest_lease_ms);
        let mut left: Vec<&PathBuf> = old.iter().collect();
        while !left.is_empty() && started.elapsed() < patience {
            tokio::time::sleep(POLL).await;
            left.retain(|path| path.exists());
        }
        let fresh_age = SystemTime::now()
            .duration_since(planted_at)
            .unwrap_or_default();
        let fresh_exists = self.dir().join(FRESH_REMOVABLE).exists();
        if let Some(path) = left.first() {
            self.fail(format!(
                "{} of {} old or staged unreferenced files are still there {} ms after the start (first: {})",
                left.len(),
                old.len(),
                started.elapsed().as_millis(),
                path.display()
            ));
            return;
        }
        self.notes.push(format!(
            "the start-up clean removed {} old or staged files within {} ms",
            old.len(),
            started.elapsed().as_millis()
        ));
        let grace = Duration::from_millis(self.env.orphan_grace_ms);
        if fresh_age + FRESH_MARGIN >= grace {
            // Counted and shown in the report: a check that was left out
            // must not look like one that passed.
            self.outcome.stats.undecided_checks += 1;
            self.notes.push(format!(
                "NOT DECIDED whether the fresh file was spared: the start-up clean was only seen done when the file was {} ms old, too close to the grace period of {} ms",
                fresh_age.as_millis(),
                grace.as_millis()
            ));
        } else if fresh_exists {
            self.notes.push(format!(
                "the fresh file ({} ms old) was spared",
                fresh_age.as_millis()
            ));
        } else {
            self.fail(format!(
                "{FRESH_REMOVABLE} was removed when it was {} ms old; the grace period is {} ms",
                fresh_age.as_millis(),
                grace.as_millis()
            ));
        }
    }

    async fn fresh_file_goes_after_the_grace(&mut self) {
        let path = self.dir().join(FRESH_REMOVABLE);
        let started = Instant::now();
        while path.exists() && started.elapsed() < CLEANER_PATIENCE {
            tokio::time::sleep(POLL).await;
        }
        if path.exists() {
            self.fail(format!(
                "{FRESH_REMOVABLE} is past the grace period and was not removed within {} ms of a compaction pass",
                started.elapsed().as_millis()
            ));
        } else {
            self.notes
                .push("the fresh file was removed after the grace period".to_string());
        }
    }

    /// The files with unknown names are untouched, every file a manifest
    /// names is intact (invariant d), and every acknowledged span is there.
    async fn check_intact(&mut self, when: &str) -> Result<(), String> {
        let dir = self.dir();
        for name in UNKNOWN {
            let content = std::fs::read(dir.join(name)).ok();
            if content.as_deref() != Some(PLANTED_CONTENT) {
                self.fail(format!(
                    "{when}: {name}, a file the cleaner does not know, was removed or changed"
                ));
            }
        }
        let check = check_namespace_dir(&self.data_dir, &namespace(), None);
        self.outcome.violations.extend(check.violations);
        self.outcome.stats.verifications += 1;
        let target = namespace();
        for (trace_id, expected) in self.stored.clone() {
            let request = Request::fetch(&target, &trace_id);
            let reply = self
                .client
                .send_patiently(&request, REQUEST_PATIENCE)
                .await?;
            let fetched = reply.fetched()?;
            self.outcome
                .violations
                .extend(check_trace(&target, &trace_id, &expected, &fetched));
            self.outcome.stats.traces_verified += 1;
            self.outcome.stats.spans_verified += expected.len() as u64;
        }
        Ok(())
    }

    /// At the end no segment file or manifest temporary file is left that
    /// the manifest does not name.
    fn nothing_unreferenced_is_left(&mut self) {
        let check = check_namespace_dir(&self.data_dir, &namespace(), None);
        let left = unreferenced_files(&self.dir(), &check.referenced, SystemTime::now())
            .unwrap_or_default();
        if let Some(file) = left.first() {
            self.fail(format!(
                "{} unreferenced files are left at the end (first: {}, {} ms old)",
                left.len(),
                file.path.display(),
                file.age.as_millis()
            ));
        }
    }
}

/// Sets a file's modification time to `age` ago.
fn set_age(path: &Path, age: Duration) -> Result<(), String> {
    let file = std::fs::File::options()
        .write(true)
        .open(path)
        .map_err(|error| format!("{}: {error}", path.display()))?;
    file.set_modified(SystemTime::now() - age)
        .map_err(|error| format!("{}: {error}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::classify_file;
    use crate::scratch::ScratchDir;

    #[test]
    fn planted_names_are_what_the_cleaner_must_and_must_not_take() {
        for name in OLD_REMOVABLE
            .iter()
            .chain(std::iter::once(&FRESH_REMOVABLE))
        {
            assert!(
                matches!(
                    classify_file(name),
                    FileClass::SegmentData | FileClass::Staged | FileClass::ManifestTemp
                ),
                "{name}"
            );
        }
        assert_eq!(classify_file(FRESH_STAGED), FileClass::Staged);
        assert_eq!(classify_file(FRESH_REMOVABLE), FileClass::SegmentData);
        for name in UNKNOWN {
            assert_eq!(classify_file(name), FileClass::Unknown, "{name}");
        }
    }

    #[test]
    fn a_file_can_be_made_to_look_old() {
        let dir = ScratchDir::for_test("orphans-age");
        let path = dir.path().join("segment-000001.bloom");
        std::fs::write(&path, b"x").expect("write");
        set_age(&path, OLD_AGE).expect("set the time");
        let modified = std::fs::metadata(&path)
            .expect("metadata")
            .modified()
            .expect("time");
        let age = SystemTime::now()
            .duration_since(modified)
            .expect("in the past");
        assert!(age >= OLD_AGE && age < OLD_AGE + Duration::from_secs(60));
    }

    #[test]
    fn batches_are_repeatable_and_do_not_share_traces() {
        let first = batch(5, 1, 3);
        assert_eq!(first, batch(5, 1, 3));
        assert_eq!(first.len(), 9);
        let second = batch(5, 4, 2);
        assert!(
            first
                .iter()
                .all(|a| second.iter().all(|b| a.trace_id != b.trace_id))
        );
    }
}

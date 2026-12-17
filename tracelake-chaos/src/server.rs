//! The server under test: a child process of the harness.
//!
//! By default the child is this same binary started in its hidden serve
//! mode, which calls `tracelake_server::serve::serve_from_env` with the
//! crash points compiled in. The harness configures it only through
//! environment variables, sends its output to a log file, and ends it with
//! SIGKILL, the signal of `kill -9`.

use serde::Serialize;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};

/// First argument that makes the binary run as the server under test.
pub const SERVE_MODE: &str = "__serve";

/// Signal number of `kill -9`.
const SIGKILL: i32 = 9;

/// Ports the harness gives to servers: above 19000 as the machine's rules
/// ask, and below the range the kernel picks outgoing ports from.
const PORT_MIN: u32 = 19_200;
const PORT_SPAN: u32 = 12_000;

/// How many candidate ports are tried before giving up.
const PORT_TRIES: u32 = 500;

/// The environment variables a plan sets for its server. Everything else
/// about the server is left at its default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ServerEnv {
    /// `TRACELAKE_COMPACT_INTERVAL_MS`: 0 leaves compaction to the plan's
    /// own `POST /v1/compact`; a short interval makes background compaction
    /// race with every other request.
    pub compact_interval_ms: u64,
    /// `TRACELAKE_MANIFEST_LEASE_MS`: how long a killed server's manifest
    /// lock keeps its successor from publishing.
    pub manifest_lease_ms: u64,
    /// `TRACELAKE_ORPHAN_GRACE_MS`: age after which an unreferenced file
    /// under `segments/` is removed.
    pub orphan_grace_ms: u64,
    /// `TRACELAKE_COMPACT_MAX_SPANS`: spans per segment, so that one pass
    /// writes several segments. `None` keeps the server's default.
    pub compact_max_spans: Option<u64>,
    /// `TRACELAKE_COMPACT_MAX_SEGMENTS`: segments per pass, so that a pass
    /// leaves spans hot for the next one. `None` keeps the default.
    pub compact_max_segments: Option<u64>,
}

/// Which program is the server under test.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerExe {
    /// The harness binary at this path, in its serve mode.
    Harness(PathBuf),
    /// Another `tracelake-server` binary (`--server-bin`). It has the crash
    /// points only if it was built with the `failpoints` feature.
    External(PathBuf),
}

impl ServerExe {
    /// The running harness binary, in its serve mode.
    pub fn this_binary() -> Self {
        ServerExe::Harness(harness_exe())
    }
}

/// Everything needed to start one server process.
#[derive(Debug, Clone)]
pub struct Launch<'a> {
    pub exe: &'a ServerExe,
    pub data_dir: &'a Path,
    pub log_path: &'a Path,
    pub env: &'a ServerEnv,
    pub port: u16,
    /// Value of `TRACELAKE_FAILPOINT` (`<name>` or `<name>:<n>`), or none.
    pub failpoint: Option<&'a str>,
}

impl Launch<'_> {
    /// The command that starts the server, with nothing in its environment
    /// but what the server needs and what the plan sets.
    fn command(&self) -> Command {
        let mut command = match self.exe {
            ServerExe::Harness(path) => {
                let mut command = Command::new(path);
                command.arg(SERVE_MODE);
                command
            }
            ServerExe::External(path) => Command::new(path),
        };
        command.env_clear();
        for name in ["PATH", "HOME", "TMPDIR"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        // A killed server cannot remove the temporary directories of its
        // text indexes. Inside the run's work directory they go with the
        // run, and do not pile up in the system's temporary directory.
        let temp_dir = self.data_dir.with_file_name("server-tmp");
        if std::fs::create_dir_all(&temp_dir).is_ok() {
            command.env("TMPDIR", &temp_dir);
        }
        let env = self.env;
        command
            .env("RUST_BACKTRACE", "1")
            .env("TRACELAKE_ADDR", format!("127.0.0.1:{}", self.port))
            .env("TRACELAKE_DATA_DIR", self.data_dir)
            // The web viewer is not under test: point it at nothing.
            .env("TRACELAKE_UI_DIR", self.data_dir.join("no-viewer"))
            .env(
                "TRACELAKE_COMPACT_INTERVAL_MS",
                env.compact_interval_ms.to_string(),
            )
            .env(
                "TRACELAKE_MANIFEST_LEASE_MS",
                env.manifest_lease_ms.to_string(),
            )
            .env("TRACELAKE_ORPHAN_GRACE_MS", env.orphan_grace_ms.to_string());
        if let Some(max_spans) = env.compact_max_spans {
            command.env("TRACELAKE_COMPACT_MAX_SPANS", max_spans.to_string());
        }
        if let Some(max_segments) = env.compact_max_segments {
            command.env("TRACELAKE_COMPACT_MAX_SEGMENTS", max_segments.to_string());
        }
        if let Some(failpoint) = self.failpoint {
            command.env("TRACELAKE_FAILPOINT", failpoint);
        }
        command
    }
}

/// A running (or just ended) server process.
#[derive(Debug)]
pub struct ServerProcess {
    child: Child,
    /// The child's standard input. The child in serve mode exits when this
    /// closes, so a harness that is itself killed leaves no server behind.
    _stdin: Option<ChildStdin>,
    pub port: u16,
}

impl ServerProcess {
    /// Starts a server process. Its standard output and error are appended
    /// to the log file, after a line that marks the start.
    pub fn start(launch: &Launch<'_>) -> std::io::Result<Self> {
        let mut log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(launch.log_path)?;
        writeln!(
            log,
            "=== chaos harness: starting the server on port {}{}",
            launch.port,
            launch
                .failpoint
                .map(|failpoint| format!(" with TRACELAKE_FAILPOINT={failpoint}"))
                .unwrap_or_default()
        )?;
        let mut child = launch
            .command()
            .stdin(Stdio::piped())
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .spawn()?;
        let stdin = child.stdin.take();
        Ok(Self {
            child,
            _stdin: stdin,
            port: launch.port,
        })
    }

    /// The process id.
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Sends SIGKILL (`kill -9`) and waits until the process is gone.
    /// Returns how it ended; a process that had already ended by itself
    /// reports its own exit.
    pub fn kill(&mut self) -> std::io::Result<ExitStatus> {
        // An error here means the process has already been waited for.
        let _ = self.child.kill();
        self.child.wait()
    }

    /// How the process ended, if it has.
    pub fn exited(&mut self) -> std::io::Result<Option<ExitStatus>> {
        self.child.try_wait()
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        let _ = self.kill();
    }
}

/// Whether a process was ended by SIGKILL.
pub fn ended_by_sigkill(status: ExitStatus) -> bool {
    exit_signal(status) == Some(SIGKILL)
}

#[cfg(unix)]
fn exit_signal(status: ExitStatus) -> Option<i32> {
    std::os::unix::process::ExitStatusExt::signal(&status)
}

#[cfg(not(unix))]
fn exit_signal(_status: ExitStatus) -> Option<i32> {
    None
}

/// The path this binary is started from as a child. On Linux that is
/// `/proc/self/exe`, which keeps naming the running program even when a
/// rebuild replaces the file during a long run.
pub fn harness_exe() -> PathBuf {
    let proc_exe = PathBuf::from("/proc/self/exe");
    if proc_exe.exists() {
        return proc_exe;
    }
    std::env::current_exe().unwrap_or(proc_exe)
}

/// A port on 127.0.0.1 that is free now. Ports are handed out in turn, so
/// two runs of this process never get the same one; the start of the
/// sequence depends on the process id, so two harness processes rarely
/// collide. A server that still finds its port taken is started again on
/// another one.
pub fn free_port() -> std::io::Result<u16> {
    static NEXT: AtomicU32 = AtomicU32::new(u32::MAX);
    let _ = NEXT.compare_exchange(
        u32::MAX,
        std::process::id().wrapping_mul(7919) % PORT_SPAN,
        Ordering::SeqCst,
        Ordering::SeqCst,
    );
    for _ in 0..PORT_TRIES {
        let offset = NEXT.fetch_add(1, Ordering::SeqCst) % PORT_SPAN;
        let port = (PORT_MIN + offset) as u16;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return Ok(port);
        }
    }
    Err(std::io::Error::other(format!(
        "no free port found in {PORT_MIN}..{}",
        PORT_MIN + PORT_SPAN
    )))
}

/// The serve mode: runs the TraceLake server from its environment until the
/// process is killed. Also ends the process when standard input closes,
/// which happens when the harness that started it is gone.
pub async fn serve() {
    std::thread::spawn(|| {
        use std::io::Read;
        let mut byte = [0u8; 1];
        loop {
            match std::io::stdin().read(&mut byte) {
                Ok(0) | Err(_) => std::process::exit(0),
                Ok(_) => {}
            }
        }
    });
    tracelake_server::serve::serve_from_env().await;
}

/// The text a server wrote to its log from byte `from` on.
pub fn log_since(log_path: &Path, from: u64) -> String {
    let bytes = std::fs::read(log_path).unwrap_or_default();
    let start = (from as usize).min(bytes.len());
    String::from_utf8_lossy(&bytes[start..]).into_owned()
}

/// Current length of a log file in bytes; 0 when it does not exist yet.
pub fn log_len(log_path: &Path) -> u64 {
    std::fs::metadata(log_path).map_or(0, |metadata| metadata.len())
}

/// The line a crash point prints before it kills the process.
pub fn failpoint_line(name: &str) -> String {
    format!("failpoint {name} reached")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn free_ports_differ_and_lie_in_the_allowed_range() {
        let first = free_port().expect("a port");
        let second = free_port().expect("a port");
        assert_ne!(first, second);
        for port in [first, second] {
            assert!(u32::from(port) >= PORT_MIN && u32::from(port) < PORT_MIN + PORT_SPAN);
        }
    }

    #[test]
    fn the_server_gets_only_the_plans_settings() {
        let env = ServerEnv {
            compact_interval_ms: 60,
            manifest_lease_ms: 400,
            orphan_grace_ms: 50,
            compact_max_spans: Some(12),
            compact_max_segments: None,
        };
        let exe = ServerExe::Harness(PathBuf::from("/bin/harness"));
        let launch = Launch {
            exe: &exe,
            data_dir: Path::new("/work/data"),
            log_path: Path::new("/work/server.log"),
            env: &env,
            port: 19999,
            failpoint: Some("after_segment_create:2"),
        };
        let command = launch.command();
        assert_eq!(command.get_args().collect::<Vec<_>>(), vec![SERVE_MODE]);
        let set: std::collections::BTreeMap<String, String> = command
            .get_envs()
            .filter_map(|(name, value)| {
                Some((name.to_str()?.to_string(), value?.to_str()?.to_string()))
            })
            .filter(|(name, _)| name.starts_with("TRACELAKE_"))
            .collect();
        let expected = [
            ("TRACELAKE_ADDR", "127.0.0.1:19999"),
            ("TRACELAKE_COMPACT_INTERVAL_MS", "60"),
            ("TRACELAKE_COMPACT_MAX_SPANS", "12"),
            ("TRACELAKE_DATA_DIR", "/work/data"),
            ("TRACELAKE_FAILPOINT", "after_segment_create:2"),
            ("TRACELAKE_MANIFEST_LEASE_MS", "400"),
            ("TRACELAKE_ORPHAN_GRACE_MS", "50"),
            ("TRACELAKE_UI_DIR", "/work/data/no-viewer"),
        ];
        let expected: std::collections::BTreeMap<String, String> = expected
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect();
        assert_eq!(set, expected);
    }

    #[test]
    fn the_log_is_read_from_an_offset() {
        let dir = crate::scratch::ScratchDir::for_test("server-log");
        let log = dir.path().join("server.log");
        assert_eq!(log_len(&log), 0);
        std::fs::write(&log, "first start\n").expect("write");
        let offset = log_len(&log);
        std::fs::write(
            &log,
            "first start\nfailpoint after_segment_create reached (hit 1)\n",
        )
        .expect("write");
        let tail = log_since(&log, offset);
        assert!(tail.contains(&failpoint_line("after_segment_create")));
        assert!(!tail.contains("first start"));
    }
}

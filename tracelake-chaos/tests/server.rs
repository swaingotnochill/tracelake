//! Tests against the real server: the harness binary in its serve mode.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tracelake_chaos::check::{Fetched, check_trace};
use tracelake_chaos::client::{Client, Request};
use tracelake_chaos::exec::{Lacks, RunSettings, execute};
use tracelake_chaos::otlp::Encoding;
use tracelake_chaos::plan::Plan;
use tracelake_chaos::rng::Rng;
use tracelake_chaos::scratch::ScratchDir;
use tracelake_chaos::server::{Launch, ServerEnv, ServerExe, ServerProcess, free_port};
use tracelake_chaos::spans::{Namespace, Seat, json_span, otlp_span, start_in_slot, trace_id};
use tracelake_core::Span;

static SERVER_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn harness() -> ServerExe {
    ServerExe::Harness(PathBuf::from(env!("CARGO_BIN_EXE_tracelake-chaos")))
}

fn quiet_env() -> ServerEnv {
    ServerEnv {
        compact_interval_ms: 0,
        manifest_lease_ms: 300,
        orphan_grace_ms: 50,
        compact_max_spans: None,
        compact_max_segments: None,
    }
}

fn namespace() -> Namespace {
    Namespace {
        tenant_id: "chaos".to_string(),
        namespace: "round-trip".to_string(),
    }
}

struct TestServer {
    process: ServerProcess,
    client: Client,
    dir: ScratchDir,
}

async fn start_in(dir: ScratchDir) -> TestServer {
    let port = free_port().expect("a free port");
    let data_dir = dir.path().join("data");
    let log_path = dir.path().join("server.log");
    let env = quiet_env();
    let exe = harness();
    let process = ServerProcess::start(&Launch {
        exe: &exe,
        data_dir: &data_dir,
        log_path: &log_path,
        env: &env,
        port,
        failpoint: None,
    })
    .expect("the server starts");
    let client = Client::new(port);
    let probe = Request::fetch(&namespace(), "probe");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Ok(reply) = client.send(&probe).await
            && reply.status == 404
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the server did not come up: {}",
            std::fs::read_to_string(&log_path).unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    TestServer {
        process,
        client,
        dir,
    }
}

async fn start(label: &str) -> TestServer {
    start_in(ScratchDir::for_test(label)).await
}

/// `traces` traces of `spans_each` spans, made by `make`.
fn generate(
    seed: u64,
    traces: u32,
    spans_each: u32,
    make: fn(&mut Rng, &Seat<'_>) -> Span,
) -> Vec<Span> {
    let namespace = namespace();
    let mut rng = Rng::new(seed);
    let mut spans = Vec::new();
    for trace_no in 1..=traces {
        let id = trace_id(seed, 0, trace_no);
        for span_no in 1..=spans_each {
            let seat = Seat {
                namespace: &namespace,
                trace_id: &id,
                trace_no,
                span_no,
                start_ns: start_in_slot(&mut rng, trace_no),
            };
            spans.push(make(&mut rng, &seat));
        }
    }
    spans
}

fn by_trace(spans: &[Span]) -> BTreeMap<String, BTreeMap<String, Span>> {
    let mut traces: BTreeMap<String, BTreeMap<String, Span>> = BTreeMap::new();
    for span in spans {
        traces
            .entry(span.trace_id.clone())
            .or_default()
            .insert(span.span_id.clone(), span.clone());
    }
    traces
}

/// Fetches every trace and compares it with what was sent.
async fn assert_stored(server: &TestServer, spans: &[Span], when: &str) {
    let namespace = namespace();
    for (id, expected) in by_trace(spans) {
        let reply = server
            .client
            .send(&Request::fetch(&namespace, &id))
            .await
            .expect("fetch");
        let fetched = reply.fetched().expect("a trace or a 404");
        let violations = check_trace(&namespace, &id, &expected, &fetched);
        assert!(violations.is_empty(), "{when}: {violations:#?}");
        assert!(matches!(fetched, Fetched::Found(_)));
    }
}

async fn compact(server: &TestServer) {
    let reply = server
        .client
        .send(&Request::compact())
        .await
        .expect("compact");
    assert_eq!(reply.status, 200, "{}", reply.text());
}

/// The harness derives every OTLP request from the span it expects the
/// server to store. This is the proof that the derivation agrees with the
/// server's mapping: spans sent through all four OTLP encodings come back
/// exactly in their expected form, from the hot store and from segments.
#[tokio::test(flavor = "multi_thread")]
async fn otlp_spans_come_back_in_their_expected_form_hot_and_compacted() {
    let _serial = SERVER_TESTS.lock().await;
    let server = start("otlp-round-trip").await;
    let spans = generate(0xA11CE, 60, 8, otlp_span);
    let routes = [
        (Encoding::Protobuf, false),
        (Encoding::Protobuf, true),
        (Encoding::Json, false),
        (Encoding::Json, true),
    ];
    for (batch, (encoding, gzip)) in spans.chunks(spans.len() / routes.len()).zip(routes) {
        let request = Request::export(batch, encoding, gzip).expect("spans inside the subset");
        let reply = server.client.send(&request).await.expect("export");
        assert_eq!(reply.status, 200, "{}", reply.text());
        assert_eq!(
            tracelake_chaos::otlp::rejected_spans(encoding, &reply.body),
            Ok(0),
            "{}",
            reply.text()
        );
    }
    assert_stored(&server, &spans, "hot").await;
    compact(&server).await;
    assert_stored(&server, &spans, "compacted").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn json_spans_come_back_exactly_as_sent_hot_and_compacted() {
    let _serial = SERVER_TESTS.lock().await;
    let server = start("json-round-trip").await;
    let spans = generate(0xB0B, 40, 6, json_span);
    for batch in spans.chunks(80) {
        let reply = server
            .client
            .send(&Request::post_spans(batch))
            .await
            .expect("post");
        assert_eq!(reply.status, 200, "{}", reply.text());
    }
    assert_stored(&server, &spans, "hot").await;
    compact(&server).await;
    assert_stored(&server, &spans, "compacted").await;
}

/// Acknowledged spans survive `kill -9` and a restart on the same
/// directory, and the restarted server is a new process.
#[tokio::test(flavor = "multi_thread")]
async fn acknowledged_spans_survive_a_kill_and_a_restart() {
    let _serial = SERVER_TESTS.lock().await;
    let mut server = start("kill-restart").await;
    let spans = generate(0xC0FFEE, 10, 5, json_span);
    let reply = server
        .client
        .send(&Request::post_spans(&spans))
        .await
        .expect("post");
    assert_eq!(reply.status, 200, "{}", reply.text());
    let first_pid = server.process.pid();
    let status = server.process.kill().expect("kill");
    assert!(
        tracelake_chaos::server::ended_by_sigkill(status),
        "{status}"
    );

    let TestServer { process, dir, .. } = server;
    drop(process);
    let server = start_in(dir).await;
    assert_ne!(server.process.pid(), first_pid);
    assert_stored(&server, &spans, "after the restart").await;
}

/// The serve mode ends when the harness that started it is gone, which it
/// notices by its standard input closing.
#[tokio::test(flavor = "multi_thread")]
async fn the_server_exits_when_its_harness_is_gone() {
    let _serial = SERVER_TESTS.lock().await;
    let dir = ScratchDir::for_test("orphaned-server");
    let port = free_port().expect("a free port");
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_tracelake-chaos"))
        .arg(tracelake_chaos::server::SERVE_MODE)
        .env("TRACELAKE_ADDR", format!("127.0.0.1:{port}"))
        .env("TRACELAKE_DATA_DIR", dir.path().join("data"))
        .env("TRACELAKE_COMPACT_INTERVAL_MS", "0")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("the server starts");
    let client = Client::new(port);
    let deadline = Instant::now() + Duration::from_secs(60);
    while client.send(&Request::namespaces()).await.is_err() {
        assert!(Instant::now() < deadline, "the server did not come up");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(child.stdin.take());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if child.try_wait().expect("wait").is_some() {
            break;
        }
        assert!(Instant::now() < deadline, "the server outlived its harness");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn settings(dir: &ScratchDir) -> RunSettings {
    RunSettings {
        exe: harness(),
        work_dir: dir.path().to_path_buf(),
        lacks: Lacks::default(),
        sabotage: None,
    }
}

/// A crash-point run: the server kills itself at the armed point, comes
/// back, and nothing is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_point_run_dies_at_its_point_and_passes() {
    let _serial = SERVER_TESTS.lock().await;
    let dir = ScratchDir::for_test("crash-point-run");
    let plan = Plan::failpoint("after_manifest_publish", 0xFA11).expect("a known crash point");
    let outcome = execute(&plan, &settings(&dir)).await;
    assert!(outcome.passed(), "{:#?}", outcome.violations);
    assert!(outcome.failpoint_hit);
    assert_eq!(outcome.deaths.len(), 1);
    assert!(outcome.deaths[0].cause.contains("after_manifest_publish"));
}

#[tokio::test(flavor = "multi_thread")]
async fn of_two_compactors_in_one_directory_only_one_publishes() {
    let _serial = SERVER_TESTS.lock().await;
    let dir = ScratchDir::for_test("two-compactors");
    let (outcome, notes) = tracelake_chaos::compactors::run(0xC0, &settings(&dir)).await;
    assert!(outcome.passed(), "{:#?} {notes:?}", outcome.violations);
    assert!(outcome.stats.spans_verified > 0, "{notes:?}");
    // Unless the check killed or stopped the publisher to watch the other
    // take over, the second compactor must not have published at all.
    let takeover = notes.iter().any(|note| note.contains(", publisher "));
    let one_idle = notes.iter().any(|note| note.contains("published 0 times"));
    assert!(takeover || one_idle, "{notes:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn orphan_files_are_removed_after_the_grace_period_and_nothing_else() {
    let _serial = SERVER_TESTS.lock().await;
    let dir = ScratchDir::for_test("orphans");
    let (outcome, notes) = tracelake_chaos::orphans::run(0x0F, &settings(&dir)).await;
    assert!(outcome.passed(), "{:#?} {notes:?}", outcome.violations);
    assert!(outcome.failpoint_hit);
    assert!(
        notes
            .iter()
            .any(|note| note.contains("removed after the grace period")),
        "{notes:?}"
    );
}

/// The harness notices every kind of damage the self-test does to a data
/// directory, and finds nothing when nothing was damaged.
#[tokio::test(flavor = "multi_thread")]
async fn the_self_test_notices_every_kind_of_damage() {
    let _serial = SERVER_TESTS.lock().await;
    let mut cases = tokio::task::JoinSet::new();
    for case in 0..tracelake_chaos::selftest::CASES.len() {
        cases.spawn(async move {
            let dir = ScratchDir::for_test("self-test");
            let seed = tracelake_chaos::selftest::seed_for_case(0x5E1F_0000, case);
            let (outcome, notes, _) = tracelake_chaos::selftest::run(seed, &settings(&dir)).await;
            (case, outcome, notes)
        });
    }
    while let Some(finished) = cases.join_next().await {
        let (case, outcome, notes) = finished.expect("a self-test case");
        assert!(
            outcome.passed(),
            "case {case}: {:#?} {notes:?}",
            outcome.violations
        );
    }
}

/// A whole random run, kills included, passes against the built-in server.
#[tokio::test(flavor = "multi_thread")]
async fn a_random_run_passes_against_the_built_in_server() {
    let _serial = SERVER_TESTS.lock().await;
    let dir = ScratchDir::for_test("random-run");
    let plan = Plan::random(0x5EED);
    let outcome = execute(&plan, &settings(&dir)).await;
    assert!(outcome.passed(), "{:#?}", outcome.violations);
    assert!(outcome.deaths.len() >= plan.kills.len());
    assert!(outcome.stats.verifications >= 2);
    assert!(outcome.stats.spans_verified > 0);
}

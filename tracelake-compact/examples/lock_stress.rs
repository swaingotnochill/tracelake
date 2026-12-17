//! Multi-process stress worker for the local manifest lock and the orphan
//! cleaner. Not part of the product: a verification tool.
//!
//! worker <data_dir> <owner> <lease_ms> <log_file>
//!     loops: put a few new spans into an own in-memory hot store, compact
//!     them into <data_dir>/segments/t/ns as <owner>, optionally run the
//!     orphan cleaner, and append one JSON line per step to <log_file>.
//!     Environment: STRESS_PAUSE_MS (5), STRESS_TRACES (2 traces per round),
//!     STRESS_SPANS (2 spans per trace), STRESS_MAX_HOT (40 traces),
//!     STRESS_GRACE_MS (unset: no cleaner), STRESS_DELETE_EVERY (0: never
//!     delete a compacted trace), STRESS_PASSES (0: for ever).
//!     With STRESS_MODE=records the worker writes records of table `tbl`
//!     and compacts them with the record compactor instead, so the shared
//!     directory is <data_dir>/segments/t/ns/tables/tbl.
//! dump <data_dir>
//!     prints, for the current manifest, the span ids each trace pack holds.

use chrono::{TimeZone, Utc};
use serde_json::json;
use slatedb::object_store::{ObjectStore, local::LocalFileSystem};
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracelake_compact::{
    CompactError, Compactor, LocalManifests, RecordCompactor, clean_orphans, read_manifest,
    read_record_manifest,
};
use tracelake_core::{
    FieldDef, FieldType, Record, SegmentFileKind, Span, SpanStatus, SpanType, TableSchema,
};
use tracelake_ingest::TraceLakeDb;

const TENANT: &str = "t";
const NAMESPACE: &str = "ns";
const BASE: &str = "segments";
const TABLE: &str = "tbl";

fn records_mode() -> bool {
    std::env::var("STRESS_MODE").is_ok_and(|mode| mode == "records")
}

fn table_schema() -> TableSchema {
    let field = |name: &str| FieldDef {
        name: name.to_string(),
        field_type: FieldType::String,
        required: true,
        default: None,
    };
    TableSchema {
        version: 1,
        table: TABLE.to_string(),
        primary_key: "id".to_string(),
        fields: vec![field("id"), field("v")],
    }
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_micros() as f64 / 1000.0)
        .unwrap_or(0.0)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn span(trace_id: &str, span_id: &str, second: u32) -> Span {
    Span {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        trace_id: trace_id.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        span_type: SpanType::Llm,
        name: span_id.to_string(),
        start_time: Utc
            .with_ymd_and_hms(2026, 6, 16, 10, second % 60, second % 60)
            .unwrap(),
        end_time: None,
        status: SpanStatus::Ok,
        attributes: serde_json::Value::Null,
        input: Some(json!({ "prompt": format!("hello from {span_id}") })),
        output: None,
        tokens: None,
        cost_usd: None,
        model: None,
        provider: None,
        error: None,
        tags: Vec::new(),
        scores: Vec::new(),
    }
}

struct Log(std::fs::File);

impl Log {
    fn line(&mut self, value: serde_json::Value) {
        let mut text = value.to_string();
        text.push('\n');
        // One write call per line: a kill leaves whole lines only.
        self.0.write_all(text.as_bytes()).expect("log should write");
    }
}

fn local_store(root: &str) -> Arc<dyn ObjectStore> {
    Arc::new(LocalFileSystem::new_with_prefix(root).expect("local store should open"))
}

async fn worker(args: &[String]) {
    let (data_dir, owner, lease_ms, log_path) = (&args[0], &args[1], &args[2], &args[3]);
    let lease = Duration::from_millis(lease_ms.parse().expect("lease ms"));
    let pause = Duration::from_millis(env_u64("STRESS_PAUSE_MS", 5));
    let traces_per_round = env_u64("STRESS_TRACES", 2);
    let spans_per_trace = env_u64("STRESS_SPANS", 2);
    let max_hot = env_u64("STRESS_MAX_HOT", 40) as usize;
    let delete_every = env_u64("STRESS_DELETE_EVERY", 0);
    let passes = env_u64("STRESS_PASSES", 0);
    let grace = std::env::var("STRESS_GRACE_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .map(Duration::from_millis);

    let mut log = Log(std::fs::File::options()
        .create(true)
        .append(true)
        .open(log_path)
        .expect("log should open"));
    let local = LocalManifests::new(data_dir.as_str(), owner.as_str()).with_lease(lease);
    let compactor = Compactor::new(local_store(data_dir), BASE).with_local_manifests(local.clone());
    let records = records_mode();
    let record_compactor =
        RecordCompactor::new(local_store(data_dir), BASE).with_local_manifests(local.clone());
    let schema = table_schema();
    if records {
        tracelake_compact::put_schema_with(
            &local_store(data_dir),
            BASE,
            TENANT,
            NAMESPACE,
            &schema,
            Some(&local),
        )
        .await
        .expect("schema should register");
    }
    // Record ids written since the last pass that reported success.
    let mut pending_records: Vec<String> = Vec::new();
    let db = TraceLakeDb::open_in_memory(&format!("/stress-{owner}"))
        .await
        .expect("db should open");
    log.line(
        json!({"ev": "start", "t": now_ms(), "owner": owner, "pid": std::process::id(),
        "lease_ms": lease.as_millis() as u64}),
    );

    // Traces written and not yet known to be compacted; traces compacted by
    // a pass that reported success.
    let mut hot: Vec<String> = Vec::new();
    let mut compacted: Vec<String> = Vec::new();
    let mut round = 0u64;
    loop {
        round += 1;
        if records && pending_records.len() < max_hot {
            // A table compaction takes only keys above the table's
            // watermark, so ids begin with the time.
            let stamp = now_ms() as u64;
            let ids: Vec<String> = (0..traces_per_round * spans_per_trace)
                .map(|number| format!("{stamp:015}.{owner}.r{round}.n{number}"))
                .collect();
            let rows: Vec<Record> = ids
                .iter()
                .map(|id| {
                    Record::new()
                        .set("id", json!(id))
                        .set("v", json!(format!("value of {id}")))
                })
                .collect();
            db.put_records(TENANT, NAMESPACE, &schema, &rows)
                .await
                .expect("records should write");
            log.line(json!({"ev": "put", "t": now_ms(), "round": round, "spans": ids}));
            pending_records.extend(ids);
        } else if !records && hot.len() < max_hot {
            let mut spans = Vec::new();
            for trace in 0..traces_per_round {
                let trace_id = format!("{owner}.r{round}.t{trace}");
                for number in 0..spans_per_trace {
                    spans.push(span(
                        &trace_id,
                        &format!("{trace_id}.s{number}"),
                        number as u32,
                    ));
                }
                hot.push(trace_id);
            }
            db.put_spans(&spans).await.expect("spans should write");
            log.line(json!({"ev": "put", "t": now_ms(), "round": round,
                "spans": spans.iter().map(|span| span.span_id.clone()).collect::<Vec<_>>()}));
        }
        if delete_every > 0 && round.is_multiple_of(delete_every) && !compacted.is_empty() {
            let id = compacted.remove(0);
            log.line(json!({"ev": "delete", "t": now_ms(), "round": round, "trace": id}));
            if records {
                db.delete_record(TENANT, NAMESPACE, &schema, &id)
                    .await
                    .expect("delete should write");
            } else {
                db.delete_trace(TENANT, NAMESPACE, &id)
                    .await
                    .expect("delete should write");
            }
        }

        let t0 = now_ms();
        let result = if records {
            record_compactor.compact(&db).await
        } else {
            compactor.compact(&db).await
        };
        let t1 = now_ms();
        match result {
            Ok(entries) => {
                let segments: Vec<_> = entries
                    .iter()
                    .map(|entry| {
                        json!({"id": entry.segment_id, "spans": entry.span_count,
                            "files": entry.files.iter().map(|file| json!({
                                "path": file.path, "size": file.size_bytes, "crc": file.crc32,
                            })).collect::<Vec<_>>()})
                    })
                    .collect();
                log.line(
                    json!({"ev": "pass", "t0": t0, "t1": t1, "round": round, "ok": true,
                    "segments": segments, "traces": hot}),
                );
                compacted.append(&mut hot);
                compacted.append(&mut pending_records);
            }
            Err(error) => {
                let (kind, detail) = match &error {
                    CompactError::ManifestLocked {
                        owner,
                        remaining_ms,
                    } => (
                        "locked",
                        json!({"holder": owner, "remaining_ms": remaining_ms}),
                    ),
                    CompactError::ManifestConflict { expected, actual } => {
                        ("conflict", json!({"expected": expected, "actual": actual}))
                    }
                    other => ("other", json!({"error": other.to_string()})),
                };
                // A pass that failed after its segment was published has
                // already deleted the hot spans: ask the store what is left.
                let left: std::collections::BTreeSet<String> = db
                    .scan_all_spans()
                    .await
                    .expect("hot store should scan")
                    .into_iter()
                    .map(|span| span.trace_id)
                    .collect();
                let gone: Vec<String> = hot
                    .iter()
                    .filter(|trace| !left.contains(*trace))
                    .cloned()
                    .collect();
                hot.retain(|trace| left.contains(trace));
                log.line(
                    json!({"ev": "pass", "t0": t0, "t1": t1, "round": round, "ok": false,
                    "kind": kind, "detail": detail, "gone_from_hot": gone}),
                );
                compacted.extend(gone);
            }
        }

        if let Some(grace) = grace {
            let t0 = now_ms();
            match clean_orphans(&local, BASE, grace).await {
                Ok(report) => {
                    if !report.deleted.is_empty() || !report.failed.is_empty() {
                        log.line(
                            json!({"ev": "clean", "t0": t0, "t1": now_ms(), "round": round,
                            "deleted": report.deleted.iter().map(|path| path.file_name()
                                .unwrap_or_default().to_string_lossy().into_owned())
                                .collect::<Vec<_>>(),
                            "young": report.young, "locked": report.locked.len(),
                            "failed": report.failed.iter().map(|(_, reason)| reason.clone())
                                .collect::<Vec<_>>()}),
                        );
                    }
                }
                Err(error) => {
                    log.line(json!({"ev": "clean_error", "t": now_ms(), "round": round,
                        "error": error.to_string()}));
                }
            }
        }
        if passes > 0 && round >= passes {
            log.line(json!({"ev": "done", "t": now_ms(), "round": round}));
            return;
        }
        tokio::time::sleep(pause).await;
    }
}

async fn dump(args: &[String]) {
    let store = local_store(&args[0]);
    let records = records_mode();
    let schema = table_schema();
    let manifest = if records {
        read_record_manifest(&store, BASE, TENANT, NAMESPACE, TABLE).await
    } else {
        read_manifest(&store, BASE, TENANT, NAMESPACE).await
    };
    let Some(manifest) = manifest.expect("manifest should read") else {
        println!("{}", json!({"manifest": null}));
        return;
    };
    let mut segments = BTreeMap::new();
    for entry in &manifest.segments {
        let pack = entry
            .files
            .iter()
            .find(|file| {
                file.kind
                    == if records {
                        SegmentFileKind::RecordPack
                    } else {
                        SegmentFileKind::TracePack
                    }
            })
            .expect("segment should have a pack");
        let spans: Result<Vec<String>, String> = async {
            let bytes = store
                .get(&slatedb::object_store::path::Path::from(pack.path.as_str()))
                .await
                .map_err(|error| error.to_string())?
                .bytes()
                .await
                .map_err(|error| error.to_string())?;
            if records {
                let rows = tracelake_core::decode_record_pack(&bytes)
                    .map_err(|error| error.to_string())?
                    .scan(&schema, &["id"])
                    .map_err(|error| error.to_string())?;
                return Ok(rows
                    .iter()
                    .map(|row| row.fields["id"].as_str().unwrap_or_default().to_string())
                    .collect());
            }
            let pack =
                tracelake_core::decode_trace_pack(&bytes).map_err(|error| error.to_string())?;
            let mut ids = Vec::new();
            for trace_id in pack.trace_ids().map_err(|error| error.to_string())? {
                for span in pack
                    .read_trace(&trace_id)
                    .map_err(|error| error.to_string())?
                    .unwrap_or_default()
                {
                    ids.push(span.span_id);
                }
            }
            Ok(ids)
        }
        .await;
        segments.insert(
            entry.segment_id.clone(),
            match spans {
                Ok(ids) if records => json!({"span_count": ids.len(), "spans": ids}),
                Ok(ids) => json!({"spans": ids, "span_count": entry.span_count}),
                Err(error) => json!({"error": error, "span_count": entry.span_count}),
            },
        );
    }
    println!(
        "{}",
        json!({"generation": manifest.generation, "owner": manifest.owner,
            "hot_deletes_pending": manifest.hot_deletes_pending,
            "deleted": manifest.deleted.len(), "segments": segments})
    );
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("worker") if args.len() == 5 => worker(&args[1..]).await,
        Some("dump") if args.len() == 2 => dump(&args[1..]).await,
        _ => {
            eprintln!("usage: lock_stress worker <data_dir> <owner> <lease_ms> <log_file>");
            eprintln!("       lock_stress dump <data_dir>");
            std::process::exit(2);
        }
    }
}

//! Unreadable hot spans: planting one while the server is down, and looking
//! into the quarantine afterwards.
//!
//! A hot store that holds a span value which does not decode must not stop
//! the server: the server moves the entry to a quarantine and serves
//! everything else. The harness plants such values through the test hook
//! `TraceLakeDb::put_unreadable_span_for_test`, which needs the hot store
//! open as a writer. It does both in child processes of its own (hidden
//! modes of this binary), so that the store is certainly closed again before
//! the server is started on it.

use serde::{Deserialize, Serialize};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::local::LocalFileSystem;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use tracelake_ingest::{TraceLakeDb, UNREADABLE_SPAN_FOR_TEST};

use crate::spans::Namespace;

/// First argument that makes the binary plant unreadable spans.
pub const PLANT_MODE: &str = "__plant";

/// First argument that makes the binary list the quarantine.
pub const QUARANTINE_MODE: &str = "__quarantine";

/// Path of the hot store inside a data directory.
const HOT_PATH: &str = "hot";

/// An unreadable span value the harness planted under a valid span key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Planted {
    pub namespace: Namespace,
    pub trace_id: String,
    pub span_id: String,
}

impl Planted {
    /// The key the hook stores the value under: the span key of these ids
    /// with start time 0.
    pub fn key(&self) -> Result<Vec<u8>, String> {
        tracelake_core::encode_span_key(
            &self.namespace.tenant_id,
            &self.namespace.namespace,
            &self.trace_id,
            0,
            &self.span_id,
        )
        .map_err(|error| error.to_string())
    }
}

/// One entry of the quarantine, as the quarantine mode prints it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Quarantined {
    /// The key the entry was stored under, as hexadecimal digits.
    pub key_hex: String,
    /// Whether the value is exactly the bytes the test hook writes.
    pub holds_planted_bytes: bool,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn open_store(data_dir: &str) -> Result<Arc<dyn ObjectStore>, String> {
    let store = LocalFileSystem::new_with_prefix(data_dir).map_err(|error| error.to_string())?;
    Ok(Arc::new(store))
}

/// The plant mode: `<data dir> <JSON list of Planted>`. Opens the hot store
/// as a writer, stores one unreadable value per entry, and closes it.
pub async fn plant_main(arguments: &[String]) -> Result<(), String> {
    let [data_dir, planted] = arguments else {
        return Err(format!(
            "{PLANT_MODE} takes a data directory and a JSON list"
        ));
    };
    let planted: Vec<Planted> = serde_json::from_str(planted).map_err(|error| error.to_string())?;
    let db = TraceLakeDb::open(open_store(data_dir)?, HOT_PATH)
        .await
        .map_err(|error| error.to_string())?;
    for entry in &planted {
        db.put_unreadable_span_for_test(
            &entry.namespace.tenant_id,
            &entry.namespace.namespace,
            &entry.trace_id,
            &entry.span_id,
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    db.close().await.map_err(|error| error.to_string())
}

/// The quarantine mode: `<data dir>`. Opens the hot store for reading and
/// prints every quarantined entry as one line of JSON.
pub async fn quarantine_main(arguments: &[String]) -> Result<(), String> {
    let [data_dir] = arguments else {
        return Err(format!("{QUARANTINE_MODE} takes a data directory"));
    };
    let db = TraceLakeDb::open_read_only(open_store(data_dir)?, HOT_PATH)
        .await
        .map_err(|error| error.to_string())?;
    let entries = db.quarantined().await.map_err(|error| error.to_string())?;
    for entry in entries {
        let line = Quarantined {
            key_hex: hex(&entry.key),
            holds_planted_bytes: entry.value == UNREADABLE_SPAN_FOR_TEST,
        };
        println!(
            "{}",
            serde_json::to_string(&line).map_err(|error| error.to_string())?
        );
    }
    db.close().await.map_err(|error| error.to_string())
}

/// Runs one of the two modes as a child process and returns its standard
/// output. The server must be down: the child opens its hot store.
fn run_child(exe: &Path, mode: &str, arguments: &[String]) -> Result<String, String> {
    let output = Command::new(exe)
        .arg(mode)
        .args(arguments)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| format!("{mode} could not be started: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "{mode} failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Plants unreadable span values in the hot store of a data directory whose
/// server is down.
pub fn plant(exe: &Path, data_dir: &Path, planted: &[Planted]) -> Result<(), String> {
    let list = serde_json::to_string(planted).map_err(|error| error.to_string())?;
    run_child(exe, PLANT_MODE, &[data_dir.display().to_string(), list]).map(|_| ())
}

/// Lists the quarantine of the hot store of a data directory.
pub fn quarantined(exe: &Path, data_dir: &Path) -> Result<Vec<Quarantined>, String> {
    let output = run_child(exe, QUARANTINE_MODE, &[data_dir.display().to_string()])?;
    output
        .lines()
        .map(|line| serde_json::from_str(line).map_err(|error| format!("{error}: {line}")))
        .collect()
}

/// The planted entries that are not in the quarantine with the bytes that
/// were planted: destroyed, changed, or still in the way.
pub fn missing_from_quarantine<'a>(
    planted: &'a [Planted],
    quarantine: &[Quarantined],
) -> Result<Vec<&'a Planted>, String> {
    let mut missing = Vec::new();
    for entry in planted {
        let key_hex = hex(&entry.key()?);
        let kept = quarantine
            .iter()
            .any(|found| found.key_hex == key_hex && found.holds_planted_bytes);
        if !kept {
            missing.push(entry);
        }
    }
    Ok(missing)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn planted(span_id: &str) -> Planted {
        Planted {
            namespace: Namespace {
                tenant_id: "chaos".to_string(),
                namespace: "alpha".to_string(),
            },
            trace_id: "00000000000000010000000000000001".to_string(),
            span_id: span_id.to_string(),
        }
    }

    #[test]
    fn a_planted_entry_must_be_in_the_quarantine_with_its_bytes() {
        let entries = [planted("ffffffff00000001"), planted("ffffffff00000002")];
        let kept = Quarantined {
            key_hex: hex(&entries[0].key().expect("key")),
            holds_planted_bytes: true,
        };
        let changed = Quarantined {
            key_hex: hex(&entries[1].key().expect("key")),
            holds_planted_bytes: false,
        };
        let missing = missing_from_quarantine(&entries, &[kept.clone(), changed]).expect("keys");
        assert_eq!(missing, vec![&entries[1]]);
        assert_eq!(
            missing_from_quarantine(&entries, &[kept]).expect("keys"),
            vec![&entries[1]]
        );
        assert!(
            missing_from_quarantine(&entries[..0], &[])
                .expect("keys")
                .is_empty()
        );
    }

    #[test]
    fn the_key_is_the_span_key_at_start_time_zero() {
        let key = String::from_utf8(planted("ffffffff00000001").key().expect("key")).expect("text");
        assert!(key.contains("chaos"), "{key}");
        assert!(key.contains("00000000000000010000000000000001"), "{key}");
        assert!(
            key.ends_with("ffffffff00000001") || key.contains("ffffffff00000001"),
            "{key}"
        );
    }
}

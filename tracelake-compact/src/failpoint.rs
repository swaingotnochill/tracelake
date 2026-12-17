//! Crash points for the chaos tests (`tracelake-chaos`).
//!
//! A crash point is a place in the compaction code where a test can make the
//! process die as if it had been killed with `kill -9`: nothing is flushed,
//! no destructor runs. They exist only in builds with the `failpoints`
//! feature; without it [`hit`] is an empty function and the environment
//! variable below is never read.
//!
//! `TRACELAKE_FAILPOINT=<name>` or `<name>:<n>` arms one point: the process
//! kills itself the n-th time (first when n is left out) it reaches the point
//! of that name.

/// Every file of a new segment is written; the manifest does not name it yet.
pub const AFTER_SEGMENT_CREATE: &str = "after_segment_create";
/// A manifest was just published (any publish: a new segment, a cleared
/// pending deletion, tombstones, a rewrite).
pub const AFTER_MANIFEST_PUBLISH: &str = "after_manifest_publish";
/// The hot keys of a published segment, or hot tombstones a manifest now
/// holds, are about to be deleted.
pub const BEFORE_HOT_KEY_DELETE: &str = "before_hot_key_delete";
/// A rewrite that removes deleted or expired traces from segments has
/// written some of its replacement segments and not yet published them.
pub const RETENTION_REWRITE_MIDWAY: &str = "retention_rewrite_midway";

/// The names [`hit`] is called with, in the order a compaction reaches them.
pub const ALL: [&str; 4] = [
    AFTER_SEGMENT_CREATE,
    AFTER_MANIFEST_PUBLISH,
    BEFORE_HOT_KEY_DELETE,
    RETENTION_REWRITE_MIDWAY,
];

/// Environment variable that arms one crash point.
pub const ENV: &str = "TRACELAKE_FAILPOINT";

/// Whether this build contains the crash points.
pub const fn compiled() -> bool {
    cfg!(feature = "failpoints")
}

/// Marks a crash point. Kills the process when the point is armed and this
/// is the hit it was armed for.
#[cfg(not(feature = "failpoints"))]
#[inline(always)]
pub fn hit(_name: &str) {}

/// Marks a crash point. Kills the process when the point is armed and this
/// is the hit it was armed for.
#[cfg(feature = "failpoints")]
pub fn hit(name: &str) {
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicU64, Ordering};

    static ARMED: OnceLock<Option<(String, u64)>> = OnceLock::new();
    static HITS: AtomicU64 = AtomicU64::new(0);

    let Some((armed, nth)) = ARMED.get_or_init(|| parse(&std::env::var(ENV).ok()?)) else {
        return;
    };
    if armed != name {
        return;
    }
    let hits = HITS.fetch_add(1, Ordering::SeqCst) + 1;
    if hits == *nth {
        eprintln!("failpoint {name} reached (hit {hits}): killing this process");
        kill_self();
    }
}

/// Reads `<name>` or `<name>:<n>`; n counts from 1.
#[cfg(feature = "failpoints")]
fn parse(value: &str) -> Option<(String, u64)> {
    let (name, nth) = match value.split_once(':') {
        Some((name, nth)) => (name, nth.parse().ok().filter(|nth| *nth > 0)?),
        None => (value, 1),
    };
    (!name.is_empty()).then(|| (name.to_string(), nth))
}

/// `kill -9` on this process, so it ends the way the chaos tests' own kills
/// end it; `abort` if that could not be sent.
#[cfg(feature = "failpoints")]
fn kill_self() -> ! {
    let _ = std::process::Command::new("kill")
        .args(["-9", &std::process::id().to_string()])
        .status();
    std::process::abort()
}

#[cfg(all(test, feature = "failpoints"))]
mod tests {
    use super::*;

    #[test]
    fn a_name_alone_means_the_first_hit() {
        assert_eq!(
            parse("after_segment_create"),
            Some(("after_segment_create".to_string(), 1))
        );
        assert_eq!(
            parse("after_manifest_publish:3"),
            Some(("after_manifest_publish".to_string(), 3))
        );
    }

    #[test]
    fn an_unusable_value_arms_nothing() {
        assert_eq!(parse(""), None);
        assert_eq!(parse(":2"), None);
        assert_eq!(parse("after_segment_create:0"), None);
        assert_eq!(parse("after_segment_create:x"), None);
    }
}

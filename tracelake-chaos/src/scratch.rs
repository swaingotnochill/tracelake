//! Directories the harness creates for its own work and removes again.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A directory that is removed, with everything in it, when the value is
/// dropped, unless [`ScratchDir::keep`] was called. The work directory of a
/// failed run is kept so that its data and server log can be inspected. It
/// is also left in place when the value is dropped by a panic: what a run
/// that broke inside the harness had done so far is then all there is to
/// look at.
#[derive(Debug)]
pub struct ScratchDir {
    path: PathBuf,
    keep: bool,
}

impl ScratchDir {
    /// Creates `parent/name`, replacing a directory left there by an earlier
    /// run of the same name.
    pub fn create(parent: &Path, name: &str) -> std::io::Result<Self> {
        let path = parent.join(name);
        match std::fs::remove_dir_all(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        std::fs::create_dir_all(&path)?;
        Ok(Self { path, keep: false })
    }

    /// The directory.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Leaves the directory in place when the value is dropped.
    pub fn keep(&mut self) {
        self.keep = true;
    }

    /// A fresh directory under the system's temporary directory, for a test.
    pub fn for_test(label: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "tracelake-chaos-test-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        match Self::create(&std::env::temp_dir(), &name) {
            Ok(dir) => dir,
            Err(error) => panic!("temporary directory {name}: {error}"),
        }
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        if !self.keep && !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scratch_directory_is_removed_unless_kept() {
        let removed = ScratchDir::for_test("scratch");
        let removed_path = removed.path().to_path_buf();
        std::fs::write(removed_path.join("file"), b"x").expect("write");
        drop(removed);
        assert!(!removed_path.exists());

        let mut kept = ScratchDir::for_test("scratch");
        let kept_path = kept.path().to_path_buf();
        kept.keep();
        drop(kept);
        assert!(kept_path.exists());
        std::fs::remove_dir_all(kept_path).expect("clean up");
    }

    #[test]
    fn a_scratch_directory_outlives_a_panic() {
        let (send, receive) = std::sync::mpsc::channel();
        let doomed = std::thread::spawn(move || {
            let dir = ScratchDir::for_test("scratch-panic");
            send.send(dir.path().to_path_buf()).expect("send");
            panic!("on purpose, to see the directory kept");
        });
        assert!(doomed.join().is_err());
        let path = receive.recv().expect("the path");
        assert!(path.exists());
        std::fs::remove_dir_all(path).expect("clean up");
    }

    #[test]
    fn creating_a_directory_again_empties_it() {
        let parent = ScratchDir::for_test("scratch");
        let first = ScratchDir::create(parent.path(), "run").expect("create");
        std::fs::write(first.path().join("old"), b"x").expect("write");
        std::mem::forget(first);
        let second = ScratchDir::create(parent.path(), "run").expect("create again");
        assert!(!second.path().join("old").exists());
    }
}

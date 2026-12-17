//! The damage the self-test does to a data directory while the server is
//! down (see `crate::selftest`). No real run comes here.

use super::*;
use std::path::Path;

impl Exec<'_> {
    /// Damages the data directory as the self-test asks. `deaths_seen` has
    /// already counted the death being recovered from. Every kind of
    /// damage is done right after the death, before the harness looks at
    /// the disk, except the one that is there to show what happens when
    /// the server starts on a broken manifest: that one is done `late`,
    /// after the look.
    pub(super) fn sabotage(&mut self, sabotage: Sabotage, late: bool) -> std::io::Result<()> {
        let first_death = self.deaths_seen == 1;
        if late != (sabotage == Sabotage::TruncateManifestLate) {
            return Ok(());
        }
        let snapshot = self.settings.work_dir.join("snapshot");
        let done = match (sabotage, first_death) {
            (Sabotage::DropHotStore, true) => {
                std::fs::remove_dir_all(self.data_dir.join("hot"))?;
                "removed the hot store".to_string()
            }
            (Sabotage::DropNewestWalFile, true) => drop_newest_wal_file(&self.data_dir)?,
            (Sabotage::RemoveSegmentFile, true) => {
                let path = stats_file(&self.data_dir)?;
                std::fs::remove_file(&path)?;
                format!("removed {}", path.display())
            }
            (Sabotage::CorruptSegmentFile, true) => corrupt_file(&stats_file(&self.data_dir)?)?,
            (Sabotage::TruncateManifest | Sabotage::TruncateManifestLate, true) => {
                truncate_manifest(&self.data_dir)?
            }
            (Sabotage::RollBack, true) => {
                copy_dir(&self.data_dir, &snapshot)?;
                "kept a copy of the data directory".to_string()
            }
            (Sabotage::RollBack, false) if snapshot.exists() => {
                std::fs::remove_dir_all(&self.data_dir)?;
                std::fs::rename(&snapshot, &self.data_dir)?;
                // The roll-back takes the manifests back too; the check
                // that generations never go down is not what is shown here.
                self.generations.clear();
                "put the data directory back to its state at the first death".to_string()
            }
            _ => return Ok(()),
        };
        self.event(&format!("SELF-TEST SABOTAGE: {done}"));
        Ok(())
    }
}

/// The directory of the first namespace that has segments.
fn first_namespace_dir(data_dir: &Path) -> std::io::Result<PathBuf> {
    let namespace = namespace_dirs(data_dir)?
        .into_iter()
        .next()
        .ok_or_else(|| std::io::Error::other("no namespace directory to damage"))?;
    Ok(manifest::namespace_dir(data_dir, &namespace))
}

/// A stats file of a segment. The manifest names it and no read needs it,
/// so only the check of the files themselves can notice damage to it.
fn stats_file(data_dir: &Path) -> std::io::Result<PathBuf> {
    std::fs::read_dir(first_namespace_dir(data_dir)?)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            path.extension()
                .is_some_and(|extension| extension == "stats")
        })
        .ok_or_else(|| std::io::Error::other("no segment file to damage"))
}

fn drop_newest_wal_file(data_dir: &Path) -> std::io::Result<String> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(data_dir.join("hot").join("wal"))?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .collect();
    files.sort();
    let newest = files
        .pop()
        .ok_or_else(|| std::io::Error::other("the hot store has no log file"))?;
    std::fs::remove_file(&newest)?;
    Ok(format!("removed {}", newest.display()))
}

fn corrupt_file(path: &Path) -> std::io::Result<String> {
    let mut bytes = std::fs::read(path)?;
    let middle = bytes.len() / 2;
    if let Some(byte) = bytes.get_mut(middle) {
        *byte ^= 0xFF;
    }
    std::fs::write(path, bytes)?;
    Ok(format!("changed one byte of {}", path.display()))
}

fn truncate_manifest(data_dir: &Path) -> std::io::Result<String> {
    let path = first_namespace_dir(data_dir)?.join(manifest::MANIFEST_FILE);
    let bytes = std::fs::read(&path)?;
    std::fs::write(&path, &bytes[..bytes.len() / 2])?;
    Ok(format!("cut {} in half", path.display()))
}

/// Copies a directory and everything below it.
fn copy_dir(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scratch::ScratchDir;

    #[test]
    fn a_directory_is_copied_with_everything_below_it() {
        let dir = ScratchDir::for_test("sabotage-copy");
        let from = dir.path().join("from");
        std::fs::create_dir_all(from.join("a/b")).expect("directories");
        std::fs::write(from.join("top"), b"1").expect("file");
        std::fs::write(from.join("a/b/deep"), b"2").expect("file");
        let to = dir.path().join("to");
        copy_dir(&from, &to).expect("copy");
        assert_eq!(std::fs::read(to.join("top")).expect("top"), b"1");
        assert_eq!(std::fs::read(to.join("a/b/deep")).expect("deep"), b"2");
    }

    #[test]
    fn one_byte_of_a_file_is_changed_and_its_length_kept() {
        let dir = ScratchDir::for_test("sabotage-corrupt");
        let path = dir.path().join("segment-000001.stats");
        std::fs::write(&path, b"abcdef").expect("file");
        corrupt_file(&path).expect("corrupt");
        let bytes = std::fs::read(&path).expect("read");
        assert_eq!(bytes.len(), 6);
        assert_eq!(
            bytes.iter().zip(b"abcdef").filter(|(a, b)| a != b).count(),
            1
        );
    }

    #[test]
    fn the_newest_log_file_is_the_one_removed() {
        let dir = ScratchDir::for_test("sabotage-wal");
        let wal = dir.path().join("hot/wal");
        std::fs::create_dir_all(&wal).expect("directory");
        for name in ["00000000000000000001.sst", "00000000000000000002.sst"] {
            std::fs::write(wal.join(name), b"x").expect("file");
        }
        drop_newest_wal_file(dir.path()).expect("remove");
        assert!(wal.join("00000000000000000001.sst").exists());
        assert!(!wal.join("00000000000000000002.sst").exists());
    }
}

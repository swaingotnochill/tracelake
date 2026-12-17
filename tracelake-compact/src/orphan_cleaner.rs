//! The orphan cleaner: deletes files in a local segment store that no
//! manifest names.
//!
//! Such files are left behind when a process is killed
//!
//! - after it wrote files of a segment, or a summary file, and before it
//!   published the manifest that names them: these are under their staged
//!   names (`<name>.<token of the hold>.staged`), which nothing writes a
//!   second time;
//! - inside a publish, after some of those files got their final names and
//!   before the manifest was replaced, if no later compaction of that
//!   namespace publishes the same segment number;
//! - after a rewrite or a table migration published its manifest and before
//!   it deleted the files of the segments it replaced;
//! - in the middle of one file's upload (the object store's `name#1`
//!   staging file) or of a manifest publish (its temporary file).
//!
//! A publish that is refused or fails leaves its staged files too.
//!
//! # Why the cleaner cannot delete a file that is in use
//!
//! A file is deleted only when all of this holds:
//!
//! 1. Its name is one this crate writes and can write again: a segment data
//!    file, a staging file of one, or a temporary file of a publish. The
//!    manifest, the lock file, schemas and every other name are never
//!    touched.
//! 2. The cleaner holds the directory ([`LocalManifests`]): its lock file
//!    names this owner, so no other process writes there, and the
//!    per-directory mutex of this process is locked, so no compaction,
//!    migration or backfill of this process is between writing a file and
//!    publishing it. A directory another owner holds is skipped.
//! 3. The directory's advisory lock is held while the manifest is read and
//!    the files are deleted, so the manifest that was read is the current
//!    one until the last deletion.
//! 4. That manifest does not name the file. With 2 and 3, a file no
//!    manifest names is a leftover: nothing is about to publish it.
//! 5. The file was last modified longer ago than the grace period. This is
//!    a second line of defence, for a writer that does not take part in the
//!    locking at all (a tool, an older version). A staged file needs no
//!    grace period: only a hold writes such a name, with 2 no hold is at
//!    work, and a staged file is never the only copy of anything. A
//!    publish that does not find its staged file fails before it replaces
//!    the manifest, and the hot keys it was about are deleted only after a
//!    publish succeeded. Without this, a server killed in every pass would
//!    leave one more copy of the segment each time.
//!
//! A directory without a manifest gets one more check, because there "no
//! manifest names the file" proves less: see [`unnamed_files`].

use crate::compactor::CompactError;
use crate::manifest_lock::{
    LOCK_TEMP_FILE, LocalManifests, MANIFEST_TEMP_FILE, STAGED_SUFFIX, blocking, read_manifest_file,
};
use crate::manifest_writer::MANIFEST_FILE;
use crate::namespace_dirs::decode_part;
use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tracelake_core::{SegmentFileKind, validate_path_segment};

/// Grace period when none is configured: 15 minutes.
pub const DEFAULT_ORPHAN_GRACE: Duration = Duration::from_millis(900_000);

/// Directory inside a namespace directory that holds one directory per
/// table.
const TABLES_DIR: &str = "tables";

/// Every kind of file a segment can have.
const SEGMENT_FILE_KINDS: [SegmentFileKind; 9] = [
    SegmentFileKind::TracePack,
    SegmentFileKind::RecordPack,
    SegmentFileKind::Bloom,
    SegmentFileKind::Stats,
    SegmentFileKind::Text,
    SegmentFileKind::Columns,
    SegmentFileKind::Paths,
    SegmentFileKind::PathDirectory,
    SegmentFileKind::Summary,
];

/// What one run of the orphan cleaner did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct OrphanReport {
    /// Manifest directories looked at: namespace and table directories.
    pub directories: usize,
    /// Files deleted, by their path on disk.
    pub deleted: Vec<PathBuf>,
    /// Files that no manifest names and that were kept because they were
    /// modified within the grace period.
    pub young: usize,
    /// Directories with files to delete that were left alone because
    /// another owner holds their lock file.
    pub locked: Vec<LockedDirectory>,
    /// Directories left alone because they could not be examined, with the
    /// reason; for one, a manifest that cannot be read.
    pub failed: Vec<(PathBuf, String)>,
}

/// A directory the cleaner skipped, and whose lock kept it out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockedDirectory {
    pub directory: PathBuf,
    /// The owner named by the lock file.
    pub owner: String,
    /// How long that owner's lease still runs if it is not renewed.
    pub remaining_ms: u64,
}

/// Deletes, under `base_path` of a local segment store, the files that no
/// manifest names and that were last modified more than `grace` ago.
/// See the module documentation for what is deleted and why that is safe.
///
/// Run it under the same gate as compaction. It waits for work of this
/// process in a directory to finish, and never deletes in a directory whose
/// lock file another owner holds: such directories are returned in
/// [`OrphanReport::locked`] for a later run.
pub async fn clean_orphans(
    local: &LocalManifests,
    base_path: &str,
    grace: Duration,
) -> Result<OrphanReport, CompactError> {
    if local.is_retired() {
        return Err(CompactError::Retired);
    }
    let root = local.directory(base_path);
    let directories = blocking(move || Ok(manifest_directories(&root)?)).await?;

    let mut report = OrphanReport {
        directories: directories.len(),
        ..OrphanReport::default()
    };
    for directory in directories {
        if let Err(error) = clean_directory(local, &directory, grace, &mut report).await {
            match error {
                CompactError::ManifestLocked {
                    owner,
                    remaining_ms,
                } => report.locked.push(LockedDirectory {
                    directory,
                    owner,
                    remaining_ms,
                }),
                other => report.failed.push((directory, other.to_string())),
            }
        }
    }
    Ok(report)
}

async fn clean_directory(
    local: &LocalManifests,
    directory: &Path,
    grace: Duration,
    report: &mut OrphanReport,
) -> Result<(), CompactError> {
    // A look without any lock first: a directory with nothing to delete,
    // which is nearly every directory, is then never locked. The look
    // decides nothing else; what is deleted is decided again below.
    let looked = directory.to_path_buf();
    let first_look = blocking(move || unnamed_files(&looked, grace)).await?;
    if first_look.old.is_empty() {
        report.young += first_look.young;
        return Ok(());
    }

    let held = local.hold(directory.to_path_buf()).await?;
    let found = held
        .locked(move |directory| {
            let found = unnamed_files(directory, grace)?;
            for path in &found.old {
                match std::fs::remove_file(path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            Ok(found)
        })
        .await?;
    report.young += found.young;
    report.deleted.extend(found.old);
    Ok(())
}

/// The directories under the segment root that can hold a manifest:
/// `<tenant>/<namespace>` and `<tenant>/<namespace>/tables/<table>`.
fn manifest_directories(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut directories = Vec::new();
    for tenant in identifier_directories(root)? {
        for namespace in identifier_directories(&tenant)? {
            directories.extend(identifier_directories(&namespace.join(TABLES_DIR))?);
            directories.push(namespace);
        }
    }
    Ok(directories)
}

/// The directories directly inside `parent` whose names are identifiers
/// as the object store writes them, sorted. Other names are skipped:
/// TraceLake never wrote them. A parent that does not exist has none.
fn identifier_directories(parent: &Path) -> std::io::Result<Vec<PathBuf>> {
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut directories = Vec::new();
    for entry in entries {
        let entry = entry?;
        let is_identifier = entry
            .file_name()
            .to_str()
            .and_then(decode_part)
            .is_some_and(|name| validate_path_segment("directory", &name).is_ok());
        // The type is the entry's own: a symbolic link is not followed.
        if is_identifier && entry.file_type()?.is_dir() {
            directories.push(entry.path());
        }
    }
    directories.sort();
    Ok(directories)
}

/// Files of one directory that its manifest does not name.
struct Unnamed {
    /// Last modified longer ago than the grace period, or staged.
    old: Vec<PathBuf>,
    /// Number modified within it.
    young: usize,
}

/// Lists the files in a manifest directory that the cleaner may delete by
/// name ([`cleanable`]) and that the directory's manifest does not name. A
/// manifest that cannot be read is an error, so nothing is deleted there.
///
/// A directory without a manifest names none of its files. That is the
/// state a first pass leaves when it is killed before its first publish,
/// and such a pass can only have written files of segment number 1: every
/// later segment, of spans or of records, is written after a publish. A
/// segment file of another number beside no manifest means the manifest
/// was lost some other way, and then the segment files are the only copy of
/// the compacted data: that is an error too, and nothing is deleted there.
fn unnamed_files(directory: &Path, grace: Duration) -> Result<Unnamed, CompactError> {
    let manifest = read_manifest_file(directory)?;
    let named: HashSet<String> = manifest
        .iter()
        .flat_map(|manifest| &manifest.segments)
        .flat_map(|entry| &entry.files)
        .filter_map(|file| {
            // The name on disk of the path's last part.
            slatedb::object_store::path::Path::from(file.path.as_str())
                .filename()
                .map(str::to_string)
        })
        .collect();

    let mut unnamed = Unnamed {
        old: Vec::new(),
        young: 0,
    };
    let mut unexplained = 0;
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let Some(kind) = cleanable(name) else {
            continue;
        };
        if named.contains(name) {
            continue;
        }
        // The metadata is the entry's own: a symbolic link is not followed,
        // and is not a file.
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            // Gone since the listing; possible only in the look without a
            // lock.
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        if !metadata.is_file() {
            continue;
        }
        if manifest.is_none() && matches!(kind, Cleanable::Segment(number) if number != 1) {
            unexplained += 1;
            continue;
        }
        // A modification time in the future has no age; the file is kept.
        let age = metadata.modified()?.elapsed().ok();
        if kind == Cleanable::Staged || age.is_some_and(|age| age > grace) {
            unnamed.old.push(entry.path());
        } else {
            unnamed.young += 1;
        }
    }
    if unexplained > 0 {
        return Err(CompactError::ManifestMissing {
            segment_files: unexplained,
        });
    }
    unnamed.old.sort();
    Ok(unnamed)
}

/// What kind of leftover a file name can be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cleanable {
    /// A temporary file of a publish, or the staging file of a manifest
    /// upload.
    Temporary,
    /// A segment data file, or the staging file of one, with its segment
    /// number.
    Segment(u64),
    /// A segment data file under the staged name of some hold, or the
    /// staging file of one.
    Staged,
}

/// Whether a file of this name may be deleted once no manifest names it and
/// it is old enough: a segment data file under its final or a staged name,
/// the staging file of an unfinished upload of one or of a manifest, or a
/// temporary file of a publish. `None` for every other name.
fn cleanable(name: &str) -> Option<Cleanable> {
    if name == MANIFEST_TEMP_FILE || name == LOCK_TEMP_FILE {
        return Some(Cleanable::Temporary);
    }
    // The local object store uploads a file as `<name>#<digits>` and renames
    // it to its name when the upload is complete.
    let uploaded = match name.split_once('#') {
        Some((uploaded, suffix)) => {
            if suffix.is_empty() || !suffix.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            if uploaded == MANIFEST_FILE {
                return Some(Cleanable::Temporary);
            }
            uploaded
        }
        None => name,
    };
    if is_staged(uploaded) {
        return Some(Cleanable::Staged);
    }
    segment_number(uploaded).map(Cleanable::Segment)
}

/// Whether this is a staged name as a hold writes it: a segment file's
/// name, a point, the hold's token (hexadecimal digits and hyphens), and
/// [`STAGED_SUFFIX`].
fn is_staged(name: &str) -> bool {
    name.strip_suffix(STAGED_SUFFIX)
        .and_then(|rest| rest.rsplit_once('.'))
        .is_some_and(|(segment_file, token)| {
            segment_number(segment_file).is_some()
                && !token.is_empty()
                && token
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f' | b'-'))
        })
}

/// The segment number in `segment-<digits>.<extension>`, for an extension
/// of one of the segment file kinds.
fn segment_number(name: &str) -> Option<u64> {
    let (stem, extension) = name.split_once('.')?;
    let number = stem.strip_prefix("segment-")?;
    let known = SEGMENT_FILE_KINDS
        .iter()
        .any(|kind| kind.extension() == extension);
    if !known || number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    number.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest_lock::LOCK_FILE;
    use std::time::SystemTime;
    use tempfile::TempDir;
    use tracelake_core::{SegmentEntry, SegmentFile, SegmentManifest};

    const BASE: &str = "segments";
    const GRACE: Duration = Duration::from_secs(900);

    /// A store root with a namespace directory and a table directory.
    struct Store {
        root: TempDir,
        local: LocalManifests,
        namespace: PathBuf,
        table: PathBuf,
    }

    fn store() -> Store {
        let root = TempDir::new().expect("temp dir");
        let local = LocalManifests::new(root.path(), "cleaner");
        let namespace = local.directory("segments/tenant-1/default");
        let table = local.directory("segments/tenant-1/default/tables/notes");
        std::fs::create_dir_all(&table).expect("directories");
        Store {
            root,
            local,
            namespace,
            table,
        }
    }

    /// Writes a file last modified `age` ago.
    fn write_aged(path: &Path, age: Duration) {
        std::fs::write(path, b"x").expect("file should write");
        std::fs::File::options()
            .write(true)
            .open(path)
            .expect("file should open")
            .set_modified(SystemTime::now() - age)
            .expect("time should set");
    }

    fn old(path: &Path) {
        write_aged(path, GRACE + Duration::from_secs(60));
    }

    fn young(path: &Path) {
        write_aged(path, GRACE - Duration::from_secs(60));
    }

    /// Writes a manifest that names the given files of one segment each.
    fn write_manifest(directory: &Path, object_dir: &str, names: &[&str]) {
        let mut manifest = SegmentManifest::new("tenant-1", "default");
        manifest.generation = 1;
        manifest.segments = names
            .iter()
            .map(|name| SegmentEntry {
                segment_id: name.split('.').next().unwrap().to_string(),
                trace_count: 0,
                span_count: 0,
                tier: Default::default(),
                files: vec![SegmentFile {
                    kind: SegmentFileKind::TracePack,
                    path: format!("{object_dir}/{name}"),
                    size_bytes: 1,
                    crc32: 0,
                }],
                stats: Default::default(),
                record_stats: None,
            })
            .collect();
        std::fs::write(
            directory.join(MANIFEST_FILE),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .expect("manifest should write");
    }

    fn names(directory: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(directory)
            .expect("directory should list")
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    fn deleted_names(report: &OrphanReport) -> Vec<String> {
        let mut names: Vec<String> = report
            .deleted
            .iter()
            .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn only_segment_files_and_publish_leftovers_are_cleanable() {
        for name in [
            "segment-000001.tracepack",
            "segment-000001.recordpack",
            "segment-000001.bloom",
            "segment-000001.stats",
            "segment-000001.text",
            "segment-000001.columns",
            "segment-000001.paths",
            "segment-000001.pathdir",
            "segment-000001.summary",
            "segment-1234567.bloom",
            "segment-000001.tracepack#1",
            "segment-000001.summary#42",
            "manifest.json.tmp",
            "manifest.lock.tmp",
            "manifest.json#3",
            "segment-000001.tracepack.18a4f-2c-0.staged",
            "segment-000007.summary.18a4f-2c-1f.staged#3",
        ] {
            assert!(cleanable(name).is_some(), "{name}");
        }
        for name in [
            "manifest.json",
            "manifest.lock",
            "manifest.lock#1",
            "schema.json",
            "schema.json#1",
            "catalog.json",
            "segment-000001",
            "segment-000001.unknown",
            "segment-000001.tracepack.bak",
            "segment-000001.tracepack.staged",
            "segment-000001.tracepack..staged",
            "segment-000001.tracepack.18A4F.staged",
            "segment-000001.tracepack.a token.staged",
            "segment-000001.unknown.18a4f-2c-0.staged",
            "segment-000001.18a4f-2c-0.staged",
            "manifest.json.18a4f-2c-0.staged",
            "notes.18a4f-2c-0.staged",
            "segment-000001.tracepack.18a4f-2c-0.staged.bak",
            "segment-.bloom",
            "segment-00000x.bloom",
            "segment-000001.bloom#",
            "segment-000001.bloom#1a",
            "segment-000001.bloom#1#2",
            "xsegment-000001.bloom",
            "notes.txt",
            ".hidden",
            "",
        ] {
            assert_eq!(cleanable(name), None, "{name}");
        }
    }

    #[tokio::test]
    async fn old_files_no_manifest_names_are_deleted_and_everything_else_is_kept() {
        let store = store();
        let dir = &store.namespace;
        write_manifest(
            dir,
            "segments/tenant-1/default",
            &["segment-000002.tracepack", "segment-000002.bloom"],
        );
        // Named by the manifest, however old.
        old(&dir.join("segment-000002.tracepack"));
        old(&dir.join("segment-000002.bloom"));
        // Left by an interrupted compaction, upload, backfill and publish.
        old(&dir.join("segment-000003.tracepack"));
        old(&dir.join("segment-000003.bloom"));
        old(&dir.join("segment-000003.stats#1"));
        old(&dir.join("segment-000001.columns"));
        old(&dir.join("segment-000002.summary"));
        old(&dir.join("manifest.json.tmp"));
        old(&dir.join("manifest.lock.tmp"));
        old(&dir.join("manifest.json#7"));
        // The same kinds of leftover, inside the grace period.
        young(&dir.join("segment-000004.tracepack"));
        young(&dir.join("segment-000004.bloom#2"));
        // Names the cleaner does not know, or must never touch.
        old(&dir.join("notes.txt"));
        old(&dir.join("segment-000009.backup"));
        std::fs::create_dir_all(dir.join("spans")).unwrap();
        old(&dir.join("spans/schema.json"));
        old(&dir.join("spans/segment-000001.bloom"));
        std::fs::create_dir_all(dir.join("segment-000008.bloom")).unwrap();
        let manifest_before = std::fs::read(dir.join(MANIFEST_FILE)).unwrap();

        let report = clean_orphans(&store.local, BASE, GRACE)
            .await
            .expect("cleaner should run");

        // The old temporary lock file is gone too: taking the directory's
        // lock wrote over it and renamed it.
        assert_eq!(
            deleted_names(&report),
            [
                "manifest.json#7",
                "manifest.json.tmp",
                "segment-000001.columns",
                "segment-000002.summary",
                "segment-000003.bloom",
                "segment-000003.stats#1",
                "segment-000003.tracepack",
            ]
        );
        assert_eq!(report.young, 2);
        assert_eq!(report.directories, 2, "the namespace and its table");
        assert!(report.locked.is_empty() && report.failed.is_empty());
        assert_eq!(
            names(dir),
            [
                "manifest.json",
                "manifest.lock",
                "notes.txt",
                "segment-000002.bloom",
                "segment-000002.tracepack",
                "segment-000004.bloom#2",
                "segment-000004.tracepack",
                "segment-000008.bloom",
                "segment-000009.backup",
                "spans",
                "tables",
            ]
        );
        assert_eq!(
            names(&dir.join("spans")),
            ["schema.json", "segment-000001.bloom"]
        );
        assert_eq!(
            std::fs::read(dir.join(MANIFEST_FILE)).unwrap(),
            manifest_before
        );

        // A second run has nothing left to do.
        let again = clean_orphans(&store.local, BASE, GRACE).await.unwrap();
        assert!(again.deleted.is_empty());
        assert_eq!(again.young, 2);
    }

    #[tokio::test]
    async fn staged_files_are_deleted_whatever_their_age() {
        let store = store();
        // Beside a manifest, which names a published file of the same
        // segment.
        let dir = &store.namespace;
        write_manifest(
            dir,
            "segments/tenant-1/default",
            &["segment-000002.tracepack"],
        );
        old(&dir.join("segment-000002.tracepack"));
        young(&dir.join("segment-000002.tracepack.18a4f-2c-0.staged"));
        young(&dir.join("segment-000003.bloom.18a4f-2c-1.staged"));
        old(&dir.join("segment-000003.bloom.18a4f-2c-1.staged#1"));
        // Without a manifest, whatever the segment number.
        young(
            &store
                .table
                .join("segment-000005.recordpack.18a4f-2c-2.staged"),
        );

        let report = clean_orphans(&store.local, BASE, GRACE).await.unwrap();

        assert_eq!(
            deleted_names(&report),
            [
                "segment-000002.tracepack.18a4f-2c-0.staged",
                "segment-000003.bloom.18a4f-2c-1.staged",
                "segment-000003.bloom.18a4f-2c-1.staged#1",
                "segment-000005.recordpack.18a4f-2c-2.staged",
            ]
        );
        assert_eq!(report.young, 0);
        assert!(report.locked.is_empty() && report.failed.is_empty());
        assert_eq!(
            names(dir),
            [
                "manifest.json",
                "manifest.lock",
                "segment-000002.tracepack",
                "tables"
            ]
        );
        assert_eq!(names(&store.table), ["manifest.lock"]);
    }

    #[tokio::test]
    async fn table_directories_are_cleaned_against_their_own_manifest() {
        let store = store();
        let dir = &store.table;
        write_manifest(
            dir,
            "segments/tenant-1/default/tables/notes",
            &["segment-000001.recordpack"],
        );
        old(&dir.join("segment-000001.recordpack"));
        old(&dir.join("segment-000002.recordpack"));
        old(&dir.join("segment-000002.columns"));
        old(&dir.join("schema.json"));
        // The namespace directory above names other files; a file of the
        // same name there is judged by the namespace's manifest.
        write_manifest(
            &store.namespace,
            "segments/tenant-1/default",
            &["segment-000002.columns"],
        );
        old(&store.namespace.join("segment-000002.columns"));
        old(&store.namespace.join("segment-000001.recordpack"));

        let report = clean_orphans(&store.local, BASE, GRACE).await.unwrap();

        assert_eq!(
            report.deleted,
            [
                dir.join("segment-000002.columns"),
                dir.join("segment-000002.recordpack"),
                store.namespace.join("segment-000001.recordpack"),
            ]
        );
        assert_eq!(
            names(dir),
            [
                "manifest.json",
                "manifest.lock",
                "schema.json",
                "segment-000001.recordpack"
            ]
        );
        assert!(store.namespace.join("segment-000002.columns").exists());
    }

    #[tokio::test]
    async fn a_directory_without_a_manifest_loses_only_its_old_segment_files() {
        // A crash before the first publish: segment files, no manifest.
        let store = store();
        let dir = &store.namespace;
        old(&dir.join("segment-000001.tracepack"));
        old(&dir.join("segment-000001.bloom"));
        young(&dir.join("segment-000001.stats"));
        std::fs::create_dir_all(dir.join("spans")).unwrap();
        old(&dir.join("spans/schema.json"));

        let report = clean_orphans(&store.local, BASE, GRACE).await.unwrap();

        assert_eq!(
            deleted_names(&report),
            ["segment-000001.bloom", "segment-000001.tracepack"]
        );
        assert_eq!(report.young, 1);
        assert_eq!(
            names(dir),
            ["manifest.lock", "segment-000001.stats", "spans", "tables"]
        );
    }

    #[test]
    fn a_cleanable_name_tells_a_temporary_file_from_a_numbered_segment_file() {
        assert_eq!(cleanable("manifest.json.tmp"), Some(Cleanable::Temporary));
        assert_eq!(cleanable("manifest.lock.tmp"), Some(Cleanable::Temporary));
        assert_eq!(cleanable("manifest.json#3"), Some(Cleanable::Temporary));
        assert_eq!(
            cleanable("segment-000001.bloom"),
            Some(Cleanable::Segment(1))
        );
        assert_eq!(
            cleanable("segment-000007.tracepack#12"),
            Some(Cleanable::Segment(7))
        );
        assert_eq!(
            cleanable("segment-1234567.summary"),
            Some(Cleanable::Segment(1_234_567))
        );
        assert_eq!(
            cleanable("segment-000007.tracepack.18a4f-2c-0.staged"),
            Some(Cleanable::Staged)
        );
        assert_eq!(
            cleanable("segment-000007.tracepack.18a4f-2c-0.staged#12"),
            Some(Cleanable::Staged)
        );
        // A number too large to be one is not a segment file's.
        assert_eq!(cleanable("segment-99999999999999999999999.bloom"), None);
    }

    #[tokio::test]
    async fn segment_files_beside_a_lost_manifest_are_never_deleted() {
        // No manifest, but files of segments 1 and 2. A first pass killed
        // before its first publish cannot have written segment 2, so the
        // manifest was lost some other way, and these files may be the only
        // copy of the namespace's compacted data.
        let store = store();
        let dir = &store.namespace;
        old(&dir.join("segment-000001.tracepack"));
        old(&dir.join("segment-000002.tracepack"));
        old(&dir.join("segment-000002.bloom#1"));
        old(&dir.join("manifest.json.tmp"));
        old(&dir.join("segment-000003.tracepack.18a4f-2c-0.staged"));
        // The table directory looks like a first pass that was killed.
        old(&store.table.join("segment-000001.recordpack"));
        let before = names(dir);

        let report = clean_orphans(&store.local, BASE, GRACE).await.unwrap();

        assert_eq!(report.failed.len(), 1, "{report:?}");
        assert_eq!(report.failed[0].0, *dir);
        assert!(
            report.failed[0]
                .1
                .contains("no manifest.json beside 2 segment files"),
            "{}",
            report.failed[0].1
        );
        assert_eq!(names(dir), before, "nothing is touched, no lock is taken");
        assert_eq!(
            report.deleted,
            [store.table.join("segment-000001.recordpack")]
        );
    }

    #[tokio::test]
    async fn nothing_is_deleted_in_a_directory_another_owner_holds() {
        let store = store();
        let dir = &store.namespace;
        old(&dir.join("segment-000001.tracepack"));
        old(&store.table.join("segment-000001.recordpack"));
        // Another compactor holds the namespace directory, not the table's.
        let other = LocalManifests::new(store.root.path(), "other");
        drop(other.hold(dir.clone()).await.expect("free"));

        let report = clean_orphans(&store.local, BASE, GRACE).await.unwrap();

        assert_eq!(
            report.deleted,
            [store.table.join("segment-000001.recordpack")]
        );
        assert_eq!(report.locked.len(), 1);
        assert_eq!(report.locked[0].directory, *dir);
        assert_eq!(report.locked[0].owner, "other");
        assert!(report.locked[0].remaining_ms > 0);
        assert!(dir.join("segment-000001.tracepack").exists());
        let lock = crate::manifest_lock::read_lock_file(dir).unwrap().unwrap();
        assert_eq!(lock.owner, "other");
    }

    #[tokio::test]
    async fn a_directory_with_nothing_to_delete_is_not_locked() {
        let store = store();
        let dir = &store.namespace;
        write_manifest(
            dir,
            "segments/tenant-1/default",
            &["segment-000001.tracepack"],
        );
        old(&dir.join("segment-000001.tracepack"));
        young(&dir.join("segment-000002.tracepack"));

        let report = clean_orphans(&store.local, BASE, GRACE).await.unwrap();

        assert!(report.deleted.is_empty());
        assert_eq!(report.young, 1);
        assert!(!dir.join(LOCK_FILE).exists());
        assert!(!store.table.join(LOCK_FILE).exists());
    }

    #[tokio::test]
    async fn a_manifest_that_cannot_be_read_protects_its_whole_directory() {
        let store = store();
        let dir = &store.namespace;
        std::fs::write(dir.join(MANIFEST_FILE), b"{ not a manifest").unwrap();
        old(&dir.join("segment-000001.tracepack"));
        old(&store.table.join("segment-000001.recordpack"));

        let report = clean_orphans(&store.local, BASE, GRACE).await.unwrap();

        assert_eq!(report.failed.len(), 1);
        assert_eq!(report.failed[0].0, *dir);
        assert!(dir.join("segment-000001.tracepack").exists());
        // Other directories are still cleaned.
        assert_eq!(
            report.deleted,
            [store.table.join("segment-000001.recordpack")]
        );
    }

    #[tokio::test]
    async fn directories_with_foreign_names_and_links_are_not_entered() {
        let store = store();
        let tenant = store.namespace.parent().unwrap();
        // The object store escapes '#' in a name, so it did not write this
        // directory.
        let foreign = tenant.join("not#escaped");
        std::fs::create_dir_all(&foreign).unwrap();
        old(&foreign.join("segment-000001.tracepack"));
        // A link to a directory elsewhere is not followed.
        let outside = TempDir::new().unwrap();
        old(&outside.path().join("segment-000001.tracepack"));
        #[cfg(unix)]
        std::os::unix::fs::symlink(outside.path(), tenant.join("linked")).unwrap();
        // A link inside a namespace directory is not a file.
        old(&outside.path().join("target.bloom"));
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            outside.path().join("target.bloom"),
            store.namespace.join("segment-000005.bloom"),
        )
        .unwrap();

        let report = clean_orphans(&store.local, BASE, Duration::ZERO)
            .await
            .unwrap();

        assert!(report.deleted.is_empty(), "{report:?}");
        assert!(foreign.join("segment-000001.tracepack").exists());
        assert!(outside.path().join("segment-000001.tracepack").exists());
        assert!(outside.path().join("target.bloom").exists());
    }

    #[tokio::test]
    async fn a_store_without_a_segment_directory_is_clean() {
        let root = TempDir::new().unwrap();
        let local = LocalManifests::new(root.path(), "cleaner");

        let report = clean_orphans(&local, BASE, GRACE).await.unwrap();

        assert_eq!(report, OrphanReport::default());
    }

    #[tokio::test]
    async fn the_cleaner_waits_for_work_held_in_the_directory() {
        // A compaction step holds the directory between writing a segment
        // file, under its staged name, and publishing it. The cleaner
        // deletes staged files whatever their age, and here it has no grace
        // period for the others either. It still cannot delete the file: it
        // waits for the hold, and by then the file has its final name and
        // the manifest names it.
        let store = store();
        let dir = store.namespace.clone();
        let held = store.local.hold(dir.clone()).await.expect("free");
        let path = "segments/tenant-1/default/segment-000001.tracepack";
        let staged = store.local.directory(&held.staged_path(path));
        std::fs::write(&staged, b"x").unwrap();
        old(&dir.join("segment-000001.bloom"));

        let local = store.local.clone();
        let cleaner =
            tokio::spawn(async move { clean_orphans(&local, BASE, Duration::ZERO).await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!cleaner.is_finished(), "the cleaner waits for the hold");
        assert!(dir.join("segment-000001.bloom").exists());
        assert!(staged.exists());

        let mut manifest = SegmentManifest::new("tenant-1", "default");
        manifest.segments.push(SegmentEntry {
            segment_id: "segment-000001".to_string(),
            trace_count: 0,
            span_count: 0,
            tier: Default::default(),
            files: vec![SegmentFile {
                kind: SegmentFileKind::TracePack,
                path: path.to_string(),
                size_bytes: 1,
                crc32: crc32fast::hash(b"x"),
            }],
            stats: Default::default(),
            record_stats: None,
        });
        held.publish(&manifest).await.expect("publish");
        drop(held);

        let report = cleaner.await.expect("task").expect("cleaner should run");
        assert_eq!(report.deleted, [dir.join("segment-000001.bloom")]);
        assert_eq!(
            std::fs::read(dir.join("segment-000001.tracepack")).unwrap(),
            b"x"
        );
    }
}

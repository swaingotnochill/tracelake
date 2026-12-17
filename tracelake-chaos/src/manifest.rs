//! Invariant d, checked on the files themselves: every manifest under
//! `<data dir>/segments` parses, is consistent, and names only files that
//! exist with the recorded size and CRC-32. Also the checks that only hold
//! once compaction has settled, and the search for unreferenced files.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};
use tracelake_core::{
    SegmentEntry, SegmentFile, SegmentFileKind, SegmentManifest, decode_trace_pack,
};

use crate::check::{Invariant, Violation};
use crate::spans::Namespace;

/// Directory of the segment store inside a data directory.
pub const SEGMENTS_DIR: &str = "segments";
/// Manifest file of a namespace directory.
pub const MANIFEST_FILE: &str = "manifest.json";
/// Lock file next to a manifest: the owner that may publish there, and its
/// lease.
pub const LOCK_FILE: &str = "manifest.lock";
/// Left-over temporary files of a manifest publish; the orphan cleaner
/// removes them once they are older than the grace period.
pub const MANIFEST_TEMP_FILES: [&str; 2] = ["manifest.json.tmp", "manifest.lock.tmp"];
/// The end of the name a segment file has until its manifest is published.
pub const STAGED_SUFFIX: &str = ".staged";

/// File name extensions of segment data files.
const SEGMENT_EXTENSIONS: [SegmentFileKind; 9] = [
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

/// What one look at a namespace directory found.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DirCheck {
    pub violations: Vec<Violation>,
    /// Generation of the manifest that was checked; `None` without one.
    pub generation: Option<u64>,
    /// Generation read again after every file was checked. When it differs
    /// from `generation` the server published meanwhile and the files may
    /// have been replaced under the check, which must then be repeated.
    pub generation_after: Option<u64>,
    pub segments: usize,
    /// Segment ids still listed in `hot_deletes_pending`.
    pub hot_deletes_pending: Vec<String>,
    /// Trace ids the manifest still carries tombstones for.
    pub tombstones: Vec<String>,
    /// Every trace id stored in a trace pack, with the segments holding it.
    pub packed_traces: BTreeMap<String, Vec<String>>,
    /// Absolute paths of the files the manifest names.
    pub referenced: BTreeSet<PathBuf>,
}

/// Every (tenant, namespace) that has a directory under `segments/`.
pub fn namespace_dirs(data_dir: &Path) -> std::io::Result<Vec<Namespace>> {
    let mut found = Vec::new();
    for tenant_id in sub_directories(&data_dir.join(SEGMENTS_DIR))? {
        let tenant_dir = data_dir.join(SEGMENTS_DIR).join(&tenant_id);
        for namespace in sub_directories(&tenant_dir)? {
            found.push(Namespace {
                tenant_id: tenant_id.clone(),
                namespace,
            });
        }
    }
    Ok(found)
}

fn sub_directories(dir: &Path) -> std::io::Result<Vec<String>> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    names.sort();
    Ok(names)
}

/// The directory of one namespace's segments.
pub fn namespace_dir(data_dir: &Path, namespace: &Namespace) -> PathBuf {
    data_dir
        .join(SEGMENTS_DIR)
        .join(&namespace.tenant_id)
        .join(&namespace.namespace)
}

/// Reads the generation of a namespace's manifest without checking it.
pub fn manifest_generation(data_dir: &Path, namespace: &Namespace) -> Option<u64> {
    let bytes = std::fs::read(namespace_dir(data_dir, namespace).join(MANIFEST_FILE)).ok()?;
    let manifest: SegmentManifest = serde_json::from_slice(&bytes).ok()?;
    Some(manifest.generation)
}

/// Checks the manifest of one namespace directory and every file it names.
/// `previous_generation` is the generation seen by the last check of this
/// run: the generation never goes down, and a manifest never disappears.
///
/// Trace packs and summaries are also decoded. Both end with a CRC-32 of
/// their own, which makes the CRC-32 of every sound file of these kinds the
/// same number: the checksum the manifest records still shows damage, but
/// it cannot tell one such file from another. Decoding verifies the trailer
/// and lets the pack's contents be compared with the entry's counts.
pub fn check_namespace_dir(
    data_dir: &Path,
    namespace: &Namespace,
    previous_generation: Option<u64>,
) -> DirCheck {
    let mut check = DirCheck::default();
    let manifest = match read_manifest(data_dir, namespace, previous_generation) {
        Ok(Some(manifest)) => manifest,
        Ok(None) => return check,
        Err(detail) => {
            check.violations.push(Violation::of_namespace(
                Invariant::Manifest,
                namespace,
                detail,
            ));
            return check;
        }
    };

    check.generation = Some(manifest.generation);
    check.segments = manifest.segments.len();
    check.hot_deletes_pending = manifest.hot_deletes_pending.clone();
    check.tombstones = manifest
        .deleted
        .iter()
        .map(|tombstone| tombstone.id.clone())
        .collect();
    check_header(&manifest, namespace, previous_generation, &mut check);
    check_segments(data_dir, &manifest, namespace, &mut check);
    check.generation_after = manifest_generation(data_dir, namespace);
    check
}

/// Reads and parses `manifest.json`. A namespace that never had a manifest
/// is `None`; a manifest that is gone after one was seen, or that cannot
/// be read or parsed, is an error in words.
fn read_manifest(
    data_dir: &Path,
    namespace: &Namespace,
    previous_generation: Option<u64>,
) -> Result<Option<SegmentManifest>, String> {
    let path = namespace_dir(data_dir, namespace).join(MANIFEST_FILE);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return match previous_generation {
                Some(previous) => Err(format!(
                    "manifest.json is gone; generation {previous} was there before"
                )),
                None => Ok(None),
            };
        }
        Err(error) => return Err(format!("manifest.json cannot be read: {error}")),
    };
    serde_json::from_slice(&bytes).map(Some).map_err(|error| {
        format!(
            "manifest.json ({} bytes) does not parse as a segment manifest: {error}",
            bytes.len()
        )
    })
}

fn check_header(
    manifest: &SegmentManifest,
    namespace: &Namespace,
    previous_generation: Option<u64>,
    check: &mut DirCheck,
) {
    let mut fail = |detail: String| {
        check.violations.push(Violation::of_namespace(
            Invariant::Manifest,
            namespace,
            detail,
        ));
    };
    if manifest.tenant_id != namespace.tenant_id || manifest.namespace != namespace.namespace {
        fail(format!(
            "manifest says it belongs to {}/{}",
            manifest.tenant_id, manifest.namespace
        ));
    }
    if manifest.table.is_some() {
        fail("a trace manifest names a table".to_string());
    }
    if manifest.generation == 0 {
        fail("a published manifest has generation 0".to_string());
    }
    if let Some(previous) = previous_generation
        && manifest.generation < previous
    {
        fail(format!(
            "generation went down from {previous} to {}",
            manifest.generation
        ));
    }
    let mut ids = BTreeSet::new();
    for entry in &manifest.segments {
        if !ids.insert(entry.segment_id.as_str()) {
            fail(format!("segment id {} is listed twice", entry.segment_id));
        }
    }
    let mut pending = BTreeSet::new();
    for segment_id in &manifest.hot_deletes_pending {
        if !pending.insert(segment_id.as_str()) {
            fail(format!("hot_deletes_pending lists {segment_id} twice"));
        }
    }
}

fn check_segments(
    data_dir: &Path,
    manifest: &SegmentManifest,
    namespace: &Namespace,
    check: &mut DirCheck,
) {
    let prefix = format!(
        "{SEGMENTS_DIR}/{}/{}/",
        namespace.tenant_id, namespace.namespace
    );
    for entry in &manifest.segments {
        let mut problems = entry_problems(entry);
        for file in &entry.files {
            if !file.path.starts_with(&prefix) {
                problems.push(format!(
                    "file {} lies outside the namespace directory",
                    file.path
                ));
                continue;
            }
            let absolute = data_dir.join(&file.path);
            if !check.referenced.insert(absolute.clone()) {
                problems.push(format!("file {} is named twice", file.path));
            }
            let (found, sound_bytes) = stored_file_problems(&absolute, file);
            problems.extend(found);
            if let Some(bytes) = sound_bytes {
                problems.extend(content_problems(
                    entry,
                    file,
                    &bytes,
                    &mut check.packed_traces,
                ));
            }
        }
        check.violations.extend(problems.into_iter().map(|problem| {
            Violation::of_namespace(
                Invariant::Manifest,
                namespace,
                format!("{}: {problem}", entry.segment_id),
            )
        }));
    }
}

/// What is wrong with a segment entry by itself.
fn entry_problems(entry: &SegmentEntry) -> Vec<String> {
    let mut problems = Vec::new();
    if entry.trace_count != entry.stats.trace_count || entry.span_count != entry.stats.span_count {
        problems.push(format!(
            "counts disagree: entry says {} traces and {} spans, its stats {} and {}",
            entry.trace_count, entry.span_count, entry.stats.trace_count, entry.stats.span_count
        ));
    }
    let packs = entry
        .files
        .iter()
        .filter(|file| file.kind == SegmentFileKind::TracePack)
        .count();
    if packs != 1 {
        problems.push(format!("names {packs} trace packs, expected 1"));
    }
    problems
}

/// Compares a file on disk with what the manifest records of it. Returns
/// the differences, and the file's bytes when its checksum matches.
fn stored_file_problems(absolute: &Path, file: &SegmentFile) -> (Vec<String>, Option<Vec<u8>>) {
    let bytes = match std::fs::read(absolute) {
        Ok(bytes) => bytes,
        Err(error) => {
            let problem = format!("referenced file {} cannot be read: {error}", file.path);
            return (vec![problem], None);
        }
    };
    let mut problems = Vec::new();
    if bytes.len() as u64 != file.size_bytes {
        problems.push(format!(
            "file {} has {} bytes, the manifest records {}",
            file.path,
            bytes.len(),
            file.size_bytes
        ));
    }
    let crc32 = crc32fast::hash(&bytes);
    if crc32 != file.crc32 {
        problems.push(format!(
            "file {} has CRC-32 {crc32:#010x}, the manifest records {:#010x}",
            file.path, file.crc32
        ));
        return (problems, None);
    }
    (problems, Some(bytes))
}

/// Decodes a trace pack or a summary and compares a pack's contents with
/// its entry. The pack's trace ids are added to `packed`.
fn content_problems(
    entry: &SegmentEntry,
    file: &SegmentFile,
    bytes: &[u8],
    packed: &mut BTreeMap<String, Vec<String>>,
) -> Vec<String> {
    match file.kind {
        SegmentFileKind::TracePack => match pack_contents(bytes) {
            Ok((trace_ids, span_count)) => {
                let counts_match =
                    trace_ids.len() as u64 == entry.trace_count && span_count == entry.span_count;
                let problem = (!counts_match).then(|| {
                    format!(
                        "trace pack holds {} traces and {span_count} spans, the manifest records {} and {}",
                        trace_ids.len(),
                        entry.trace_count,
                        entry.span_count
                    )
                });
                for trace_id in trace_ids {
                    packed
                        .entry(trace_id)
                        .or_default()
                        .push(entry.segment_id.clone());
                }
                problem.into_iter().collect()
            }
            Err(error) => vec![format!("trace pack {} does not decode: {error}", file.path)],
        },
        SegmentFileKind::Summary => match tracelake_core::SummaryTable::decode(bytes) {
            Ok(_) => Vec::new(),
            Err(error) => vec![format!("summary {} does not decode: {error}", file.path)],
        },
        _ => Vec::new(),
    }
}

/// The trace ids of a trace pack and its span count, every block decoded.
fn pack_contents(bytes: &[u8]) -> Result<(Vec<String>, u64), String> {
    let pack = decode_trace_pack(bytes).map_err(|error| error.to_string())?;
    let trace_ids = pack.trace_ids().map_err(|error| error.to_string())?;
    let mut spans = 0u64;
    for trace_id in &trace_ids {
        let trace = pack
            .read_trace(trace_id)
            .map_err(|error| format!("trace {trace_id}: {error}"))?
            .ok_or_else(|| format!("trace {trace_id} is in the directory but has no block"))?;
        spans += trace.len() as u64;
    }
    Ok((trace_ids, spans))
}

/// The checks that hold once compaction has nothing left to do: no hot
/// deletion is pending, no tombstone is waiting for a rewrite, and no
/// segment still stores a trace that was deleted.
pub fn check_settled(
    namespace: &Namespace,
    check: &DirCheck,
    gone: &BTreeSet<String>,
) -> Vec<Violation> {
    let mut violations = Vec::new();
    if !check.hot_deletes_pending.is_empty() {
        violations.push(Violation::of_namespace(
            Invariant::Settled,
            namespace,
            format!(
                "hot_deletes_pending still lists {:?} after the final compaction",
                check.hot_deletes_pending
            ),
        ));
    }
    if !check.tombstones.is_empty() {
        violations.push(Violation::of_namespace(
            Invariant::Settled,
            namespace,
            format!(
                "the manifest still carries {} tombstones after the final compaction (first: {}): the rewrite that removes deleted traces from segments did not finish",
                check.tombstones.len(),
                check.tombstones[0]
            ),
        ));
    }
    for (trace_id, segments) in &check.packed_traces {
        if gone.contains(trace_id) {
            violations.push(Violation::of_trace(
                Invariant::DeletedStaysDeleted,
                namespace,
                trace_id,
                format!("deleted trace is still stored in {segments:?} after the final compaction"),
            ));
        }
    }
    violations
}

/// What kind of file the orphan cleaner takes a name for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileClass {
    /// `manifest.json` or `manifest.lock`: never removed.
    Manifest,
    /// A segment data file (`segment-<digits>.<extension>`), or the name
    /// the local object store gives an unfinished upload of one
    /// (`...#<digits>`).
    SegmentData,
    /// A segment data file under the name a compactor writes it with
    /// before its manifest is published
    /// (`segment-<digits>.<extension>.<token>.staged`), or an unfinished
    /// upload of one. The publish renames it; one that is left over is
    /// removed whatever its age.
    Staged,
    /// A left-over temporary file of a manifest publish, or an unfinished
    /// upload of a manifest (`manifest.json#<digits>`).
    ManifestTemp,
    /// Anything else: the cleaner must leave it alone.
    Unknown,
}

/// Classifies a file name in a namespace directory as the cleaner must.
pub fn classify_file(name: &str) -> FileClass {
    if name == MANIFEST_FILE || name == LOCK_FILE {
        return FileClass::Manifest;
    }
    if MANIFEST_TEMP_FILES.contains(&name) {
        return FileClass::ManifestTemp;
    }
    // The local object store uploads a file as `<name>#<digits>` and renames
    // it when the upload is complete; a kill in between leaves that name.
    let (stem, upload) = match name.split_once('#') {
        Some((stem, upload)) => (stem, Some(upload)),
        None => (name, None),
    };
    let numbered_upload = upload
        .is_none_or(|upload| !upload.is_empty() && upload.bytes().all(|b| b.is_ascii_digit()));
    if stem == MANIFEST_FILE && upload.is_some() && numbered_upload {
        return FileClass::ManifestTemp;
    }
    if !numbered_upload {
        return FileClass::Unknown;
    }
    // A staged name is a segment file's name, a point, the writer's token
    // (lower-case hexadecimal digits and hyphens), and the suffix.
    let staged = stem
        .strip_suffix(STAGED_SUFFIX)
        .and_then(|rest| rest.rsplit_once('.'))
        .is_some_and(|(segment_file, token)| {
            is_segment_file(segment_file)
                && !token.is_empty()
                && token
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f' | b'-'))
        });
    if staged {
        FileClass::Staged
    } else if is_segment_file(stem) {
        FileClass::SegmentData
    } else {
        FileClass::Unknown
    }
}

/// Whether this is `segment-<digits>.<extension>` with the extension of a
/// segment file kind.
fn is_segment_file(name: &str) -> bool {
    name.strip_prefix("segment-")
        .and_then(|rest| rest.split_once('.'))
        .is_some_and(|(number, extension)| {
            !number.is_empty()
                && number.bytes().all(|digit| digit.is_ascii_digit())
                && SEGMENT_EXTENSIONS
                    .iter()
                    .any(|kind| kind.extension() == extension)
        })
}

/// A file in a namespace directory that no manifest names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unreferenced {
    pub path: PathBuf,
    pub class: FileClass,
    /// Time since the file was last modified.
    pub age: Duration,
}

/// The segment data files and manifest temporary files of a namespace
/// directory that its manifest (`referenced`) does not name, with their age
/// at `now`. Sub-directories (record tables) are not entered.
pub fn unreferenced_files(
    dir: &Path,
    referenced: &BTreeSet<PathBuf>,
    now: SystemTime,
) -> std::io::Result<Vec<Unreferenced>> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        let class = classify_file(&entry.file_name().to_string_lossy());
        let removable = matches!(
            class,
            FileClass::SegmentData | FileClass::Staged | FileClass::ManifestTemp
        );
        if !removable || referenced.contains(&path) {
            continue;
        }
        // A file the server removes between the listing and this call is
        // simply no longer there.
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let age = metadata
            .modified()
            .ok()
            .and_then(|modified| now.duration_since(modified).ok())
            .unwrap_or_default();
        found.push(Unreferenced { path, class, age });
    }
    found.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(found)
}

/// The orphan invariant once the grace period has passed and a compaction
/// pass has run: no unreferenced file older than the grace period is left,
/// and no staged file of any age.
pub fn check_no_old_orphans(
    namespace: &Namespace,
    unreferenced: &[Unreferenced],
    grace: Duration,
) -> Vec<Violation> {
    unreferenced
        .iter()
        .filter(|file| file.class == FileClass::Staged || file.age > grace)
        .map(|file| {
            Violation::of_namespace(
                Invariant::Orphans,
                namespace,
                format!(
                    "{} is named by no manifest, was last modified {} ms ago (grace {} ms), and was not removed",
                    file.path.display(),
                    file.age.as_millis(),
                    grace.as_millis()
                ),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::Rng;
    use crate::scratch::ScratchDir;
    use crate::spans::{BASE_TIME_NS, Seat, json_span, trace_id};
    use tracelake_core::{
        SegmentEntry, SegmentFile, SegmentStats, Tombstone, Trace, encode_trace_pack,
    };

    fn namespace() -> Namespace {
        Namespace {
            tenant_id: "chaos".to_string(),
            namespace: "alpha".to_string(),
        }
    }

    fn traces(count: u32) -> Vec<Trace> {
        let namespace = namespace();
        let mut rng = Rng::new(31);
        (1..=count)
            .map(|trace_no| {
                let id = trace_id(1, 0, trace_no);
                let spans = (1..=2)
                    .map(|span_no| {
                        let seat = Seat {
                            namespace: &namespace,
                            trace_id: &id,
                            trace_no,
                            span_no,
                            start_ns: BASE_TIME_NS + i64::from(span_no),
                        };
                        json_span(&mut rng, &seat)
                    })
                    .collect();
                Trace {
                    tenant_id: namespace.tenant_id.clone(),
                    namespace: namespace.namespace.clone(),
                    trace_id: id,
                    spans,
                }
            })
            .collect()
    }

    /// Writes a directory with one segment of `count` traces and returns
    /// the data directory and the manifest.
    fn data_dir_with_segment(count: u32) -> (ScratchDir, SegmentManifest) {
        let dir = ScratchDir::for_test("manifest");
        let namespace = namespace();
        let ns_dir = namespace_dir(dir.path(), &namespace);
        std::fs::create_dir_all(&ns_dir).expect("namespace directory");
        let traces = traces(count);
        let mut files = Vec::new();
        for (kind, bytes) in [
            (
                SegmentFileKind::TracePack,
                encode_trace_pack(&traces).expect("pack"),
            ),
            (SegmentFileKind::Bloom, b"bloom bytes".to_vec()),
        ] {
            let name = format!("segment-000001.{}", kind.extension());
            std::fs::write(ns_dir.join(&name), &bytes).expect("segment file");
            files.push(SegmentFile {
                kind,
                path: format!("segments/chaos/alpha/{name}"),
                size_bytes: bytes.len() as u64,
                crc32: crc32fast::hash(&bytes),
            });
        }
        let stats = SegmentStats {
            trace_count: u64::from(count),
            span_count: u64::from(count) * 2,
            ..SegmentStats::default()
        };
        let mut manifest = SegmentManifest::new("chaos", "alpha");
        manifest.generation = 3;
        manifest.segments.push(SegmentEntry {
            segment_id: "segment-000001".to_string(),
            trace_count: stats.trace_count,
            span_count: stats.span_count,
            tier: tracelake_core::SegmentTier::Hot,
            files,
            stats,
            record_stats: None,
        });
        write_manifest(dir.path(), &manifest);
        (dir, manifest)
    }

    fn write_manifest(data_dir: &Path, manifest: &SegmentManifest) {
        let path = namespace_dir(data_dir, &namespace()).join(MANIFEST_FILE);
        std::fs::write(path, serde_json::to_vec(manifest).expect("manifest")).expect("write");
    }

    fn details(check: &DirCheck) -> String {
        check
            .violations
            .iter()
            .map(|violation| violation.detail.as_str())
            .collect::<Vec<_>>()
            .join(" | ")
    }

    #[test]
    fn a_consistent_directory_passes_and_reports_its_facts() {
        let (dir, _) = data_dir_with_segment(3);
        let check = check_namespace_dir(dir.path(), &namespace(), Some(3));
        assert_eq!(details(&check), "");
        assert_eq!(check.generation, Some(3));
        assert_eq!(check.generation_after, Some(3));
        assert_eq!(check.segments, 1);
        assert_eq!(check.packed_traces.len(), 3);
        assert_eq!(check.referenced.len(), 2);
        assert_eq!(
            namespace_dirs(dir.path()).expect("listing"),
            vec![namespace()]
        );
    }

    #[test]
    fn a_manifest_naming_a_missing_file_is_flagged() {
        let (dir, _) = data_dir_with_segment(2);
        std::fs::remove_file(namespace_dir(dir.path(), &namespace()).join("segment-000001.bloom"))
            .expect("remove");
        let check = check_namespace_dir(dir.path(), &namespace(), None);
        assert_eq!(check.violations.len(), 1);
        assert_eq!(check.violations[0].invariant, Invariant::Manifest);
        assert!(
            details(&check).contains("segment-000001.bloom cannot be read"),
            "{}",
            details(&check)
        );
    }

    #[test]
    fn a_file_with_another_size_or_checksum_is_flagged() {
        let (dir, _) = data_dir_with_segment(2);
        let bloom = namespace_dir(dir.path(), &namespace()).join("segment-000001.bloom");
        std::fs::write(&bloom, b"bloom bytez").expect("same size, other bytes");
        let check = check_namespace_dir(dir.path(), &namespace(), None);
        assert!(details(&check).contains("CRC-32"), "{}", details(&check));

        std::fs::write(&bloom, b"short").expect("truncate");
        let check = check_namespace_dir(dir.path(), &namespace(), None);
        assert!(
            details(&check).contains("has 5 bytes, the manifest records 11"),
            "{}",
            details(&check)
        );
    }

    #[test]
    fn a_manifest_that_does_not_parse_is_flagged() {
        let (dir, _) = data_dir_with_segment(1);
        let path = namespace_dir(dir.path(), &namespace()).join(MANIFEST_FILE);
        let full = std::fs::read(&path).expect("manifest");
        std::fs::write(&path, &full[..full.len() / 2]).expect("half a manifest");
        let check = check_namespace_dir(dir.path(), &namespace(), None);
        assert!(
            details(&check).contains("does not parse"),
            "{}",
            details(&check)
        );
    }

    #[test]
    fn a_generation_that_goes_down_or_a_vanished_manifest_is_flagged() {
        let (dir, _) = data_dir_with_segment(1);
        let check = check_namespace_dir(dir.path(), &namespace(), Some(7));
        assert!(
            details(&check).contains("generation went down from 7 to 3"),
            "{}",
            details(&check)
        );

        std::fs::remove_file(namespace_dir(dir.path(), &namespace()).join(MANIFEST_FILE))
            .expect("remove");
        let check = check_namespace_dir(dir.path(), &namespace(), Some(3));
        assert!(
            details(&check).contains("manifest.json is gone"),
            "{}",
            details(&check)
        );
        assert!(
            check_namespace_dir(dir.path(), &namespace(), None)
                .violations
                .is_empty()
        );
    }

    #[test]
    fn duplicate_segment_ids_and_wrong_counts_are_flagged() {
        let (dir, mut manifest) = data_dir_with_segment(2);
        manifest.segments[0].span_count = 5;
        let copy = manifest.segments[0].clone();
        manifest.segments.push(copy);
        write_manifest(dir.path(), &manifest);
        let check = check_namespace_dir(dir.path(), &namespace(), None);
        let text = details(&check);
        assert!(
            text.contains("segment id segment-000001 is listed twice"),
            "{text}"
        );
        assert!(text.contains("counts disagree"), "{text}");
        assert!(
            text.contains("trace pack holds 2 traces and 4 spans"),
            "{text}"
        );
        assert!(text.contains("is named twice"), "{text}");
    }

    #[test]
    fn a_manifest_of_another_namespace_is_flagged() {
        let (dir, mut manifest) = data_dir_with_segment(1);
        manifest.namespace = "beta".to_string();
        write_manifest(dir.path(), &manifest);
        let check = check_namespace_dir(dir.path(), &namespace(), None);
        assert!(
            details(&check).contains("belongs to chaos/beta"),
            "{}",
            details(&check)
        );
    }

    #[test]
    fn unfinished_work_is_flagged_once_compaction_has_settled() {
        let (dir, mut manifest) = data_dir_with_segment(2);
        let deleted = trace_id(1, 0, 2);
        manifest
            .hot_deletes_pending
            .push("segment-000001".to_string());
        manifest.deleted.push(Tombstone {
            id: deleted.clone(),
            deleted_at_ns: 1,
        });
        write_manifest(dir.path(), &manifest);
        let check = check_namespace_dir(dir.path(), &namespace(), None);
        assert!(
            check.violations.is_empty(),
            "both are legal while compaction is under way"
        );

        let gone: BTreeSet<String> = [deleted.clone()].into();
        let violations = check_settled(&namespace(), &check, &gone);
        let invariants: Vec<Invariant> = violations.iter().map(|v| v.invariant).collect();
        assert_eq!(
            invariants,
            vec![
                Invariant::Settled,
                Invariant::Settled,
                Invariant::DeletedStaysDeleted
            ]
        );
        assert_eq!(violations[2].trace_id, Some(deleted));

        let clean = check_namespace_dir(dir.path(), &namespace(), None);
        assert_eq!(
            check_settled(
                &namespace(),
                &DirCheck {
                    hot_deletes_pending: Vec::new(),
                    tombstones: Vec::new(),
                    ..clean
                },
                &BTreeSet::new()
            ),
            Vec::new()
        );
    }

    #[test]
    fn file_names_are_classified_as_the_cleaner_must() {
        assert_eq!(classify_file("manifest.json"), FileClass::Manifest);
        assert_eq!(classify_file("manifest.lock"), FileClass::Manifest);
        assert_eq!(classify_file("manifest.json.tmp"), FileClass::ManifestTemp);
        assert_eq!(classify_file("manifest.lock.tmp"), FileClass::ManifestTemp);
        assert_eq!(
            classify_file("segment-000012.tracepack"),
            FileClass::SegmentData
        );
        assert_eq!(
            classify_file("segment-000012.pathdir"),
            FileClass::SegmentData
        );
        assert_eq!(
            classify_file("segment-000012.bloom#42"),
            FileClass::SegmentData
        );
        assert_eq!(classify_file("segment-000012.bloom#x"), FileClass::Unknown);
        assert_eq!(classify_file("manifest.json#7"), FileClass::ManifestTemp);
        assert_eq!(classify_file("manifest.json#"), FileClass::Unknown);
        assert_eq!(classify_file("manifest.lock#7"), FileClass::Unknown);
        assert_eq!(classify_file("segment-000012.backup"), FileClass::Unknown);
        assert_eq!(classify_file("segment-.bloom"), FileClass::Unknown);
        assert_eq!(classify_file("notes.txt"), FileClass::Unknown);
        assert_eq!(classify_file("path-schema.json"), FileClass::Unknown);
    }

    #[test]
    fn staged_names_need_a_segment_file_name_and_a_token() {
        for staged in [
            "segment-000001.tracepack.18a4f-2c-0.staged",
            "segment-000007.summary.18a4f-2c-1f.staged#3",
        ] {
            assert_eq!(classify_file(staged), FileClass::Staged, "{staged}");
        }
        for other in [
            "segment-000001.tracepack.staged",
            "segment-000001.tracepack..staged",
            "segment-000001.tracepack.18A4F.staged",
            "segment-000001.unknown.18a4f-2c-0.staged",
            "manifest.json.18a4f-2c-0.staged",
            "notes.18a4f-2c-0.staged",
            "segment-000001.tracepack.18a4f-2c-0.staged.bak",
            "segment-000001.tracepack.18a4f-2c-0.staged#x",
        ] {
            assert_eq!(classify_file(other), FileClass::Unknown, "{other}");
        }
    }

    #[test]
    fn old_unreferenced_files_are_flagged_and_young_or_unknown_ones_are_not() {
        let (dir, _) = data_dir_with_segment(1);
        let ns_dir = namespace_dir(dir.path(), &namespace());
        let staged = "segment-000009.bloom.18a4f-2c-0.staged";
        for name in [
            "segment-000009.bloom",
            "manifest.json.tmp",
            "notes.txt",
            staged,
        ] {
            std::fs::write(ns_dir.join(name), b"left over").expect("plant");
        }
        let check = check_namespace_dir(dir.path(), &namespace(), None);
        let later = SystemTime::now() + Duration::from_secs(60);
        let unreferenced = unreferenced_files(&ns_dir, &check.referenced, later).expect("listing");
        let names: Vec<String> = unreferenced
            .iter()
            .map(|file| {
                file.path
                    .file_name()
                    .expect("name")
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert_eq!(
            names,
            vec!["manifest.json.tmp", "segment-000009.bloom", staged]
        );

        let old = check_no_old_orphans(&namespace(), &unreferenced, Duration::from_secs(30));
        assert_eq!(old.len(), 3);
        assert_eq!(old[0].invariant, Invariant::Orphans);
        // A staged file has no grace period.
        let young = check_no_old_orphans(&namespace(), &unreferenced, Duration::from_secs(600));
        assert_eq!(young.len(), 1);
        assert!(young[0].detail.contains(staged));
    }
}

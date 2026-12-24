//! Publishing manifests on a local filesystem: the lock file, its lease,
//! staged segment files, and the atomic replacement of `manifest.json`.
//!
//! A local filesystem has no conditional PUT, so two compactors working in
//! the same directory could overwrite each other's manifests and segment
//! files. [`LocalManifests`] prevents that with four things, described for
//! operators in `docs/durability.md`:
//!
//! - `manifest.lock`, next to `manifest.json`, names the one compactor (its
//!   owner id) that may write in the directory, and when its lease ends. The
//!   owner renews the lease for as long as it lives; another compactor may
//!   take the directory over only once the lease has run out.
//! - An exclusive advisory lock of the operating system on the directory is
//!   held for the few milliseconds in which the lock file is read and
//!   rewritten, and for the part of a publish that changes names in the
//!   directory. Every change of the lock file, every segment file's final
//!   name and every replacement of the manifest happens under it, so "the
//!   lock file names me, the manifest has the generation I read, now
//!   rename" is one step that no other process can interleave with. The
//!   kernel releases this lock when its holder dies. Nothing waits for it
//!   without a limit, because a process that is stopped, not dead, keeps it.
//! - A segment file is written under a staged name that only one hold of
//!   one process uses ([`HeldDirectory::staged_path`]) and gets the name
//!   the manifest calls it by inside the publish, under the advisory lock
//!   and after the check of the lock file. A lease is only a promise about
//!   time: a compactor that stood still for longer than its lease can wake
//!   up in the middle of its work after another one took the directory
//!   over. Whatever it writes then lands under names nobody else reads or
//!   writes, and its publish is refused before it renames anything. So
//!   a file a manifest names is never written a second time.
//! - Inside one process, an asynchronous mutex per directory keeps the steps
//!   of one compaction (write segment files, publish, delete what the
//!   publish replaced) apart from any other work in that directory, such as
//!   the orphan cleaner.

use crate::compactor::CompactError;
use crate::manifest_writer::MANIFEST_FILE;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{File, TryLockError};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::OwnedMutexGuard;
use tracelake_core::{SegmentFile, SegmentManifest};

/// Lock file name, next to the manifest.
pub const LOCK_FILE: &str = "manifest.lock";

/// The new manifest is written here, then renamed over the manifest. Only
/// the holder of the directory's advisory lock writes it, so one name is
/// enough, and a copy left by a crash is overwritten by the next publish.
pub const MANIFEST_TEMP_FILE: &str = "manifest.json.tmp";

/// The new lock file content is written here, then renamed over the lock
/// file, under the same rule as [`MANIFEST_TEMP_FILE`].
pub const LOCK_TEMP_FILE: &str = "manifest.lock.tmp";

/// Ending of a staged segment file's name: the file's final name, a point,
/// the token of the hold that wrote it, and this.
pub(crate) const STAGED_SUFFIX: &str = ".staged";

/// How long one attempt to take a directory's advisory lock waits. The lock
/// is normally held for milliseconds; a wait this long means its holder is
/// stopped or very slow, and the attempt fails with
/// [`CompactError::ManifestLocked`] instead of waiting for ever.
const ADVISORY_LOCK_WAIT: Duration = Duration::from_millis(1_000);

/// Pause between two tries for the advisory lock within one attempt.
const ADVISORY_LOCK_POLL: Duration = Duration::from_millis(2);

/// The owner named in [`CompactError::ManifestLocked`] when the advisory
/// lock, not the lock file, kept this process out.
pub(crate) const ADVISORY_LOCK_HOLDER: &str = "a process that keeps the directory's advisory lock";

/// The owner named in [`CompactError::ManifestLocked`] when the lock file
/// is not one this module wrote.
const UNREADABLE_LOCK_FILE: &str = "an unreadable lock file";

/// Lease length when none is configured.
pub const DEFAULT_LEASE: Duration = Duration::from_millis(30_000);

/// A lease is renewed this many times within its length, so that a few
/// late renewals do not lose the lock. A renewal is late when the machine
/// keeps the renewal thread waiting; a lease must therefore be well above
/// the longest such pause, which the default is and a lease of a few
/// hundred milliseconds, as tests set it, is not on a loaded machine.
const RENEWALS_PER_LEASE: u32 = 6;

/// Content of a lock file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockFile {
    /// Owner id of the compactor that holds the directory.
    pub owner: String,
    /// When the lease ends, in milliseconds since the Unix epoch. The owner
    /// moves it forward while it lives.
    pub lease_expires_unix_ms: u64,
}

/// The owner id of this process: its process id and the time it was first
/// asked for, so a restarted server is a different owner. The same value is
/// returned for the life of the process.
pub fn process_owner() -> String {
    static OWNER: OnceLock<String> = OnceLock::new();
    OWNER
        .get_or_init(|| {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0);
            format!("{}-{nanos}", std::process::id())
        })
        .clone()
}

/// The local directory a segment store is rooted at, and the identity one
/// compactor publishes manifests with there.
///
/// Clones share their state. Use one value (and its clones) per owner id in
/// a process: the per-directory mutex that keeps a compaction and the orphan
/// cleaner apart lives in it.
///
/// From the first directory it locks, the value renews the leases of every
/// directory it has locked on a thread of its own, until the last clone is
/// dropped. A compactor therefore never loses a directory while it lives,
/// however long one pass takes, and a killed one loses it when the lease
/// runs out.
#[derive(Clone)]
pub struct LocalManifests {
    inner: Arc<Inner>,
}

struct Inner {
    root: PathBuf,
    owner: String,
    lease_ms: AtomicU64,
    state: Mutex<State>,
    /// Set by [`LocalManifests::retire`], and never cleared.
    retired: AtomicBool,
    /// Tests make a publish slow with this: it sleeps this long under the
    /// advisory lock, before the manifest rename.
    #[cfg(test)]
    publish_delay_ms: AtomicU64,
}

#[derive(Default)]
struct State {
    /// One mutex per manifest directory this process has worked in.
    gates: HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>,
    /// Directories whose lock file names this owner, to renew.
    held: BTreeSet<PathBuf>,
    /// Whether the renewal thread runs.
    renewing: bool,
}

impl std::fmt::Debug for LocalManifests {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LocalManifests")
            .field("root", &self.inner.root)
            .field("owner", &self.inner.owner)
            .field("lease_ms", &self.inner.lease_ms())
            .finish()
    }
}

impl LocalManifests {
    /// `root` is the directory the object store is rooted at (the data
    /// directory of a local store); `owner` identifies this compactor in
    /// lock files. The lease is [`DEFAULT_LEASE`].
    pub fn new(root: impl Into<PathBuf>, owner: impl Into<String>) -> Self {
        Self {
            inner: Arc::new(Inner {
                root: root.into(),
                owner: owner.into(),
                lease_ms: AtomicU64::new(duration_ms(DEFAULT_LEASE)),
                state: Mutex::new(State::default()),
                retired: AtomicBool::new(false),
                #[cfg(test)]
                publish_delay_ms: AtomicU64::new(0),
            }),
        }
    }

    /// Sets how long a lock is valid after its last renewal. A killed owner
    /// blocks its directories for at most this long.
    pub fn with_lease(self, lease: Duration) -> Self {
        self.inner
            .lease_ms
            .store(duration_ms(lease).max(1), Ordering::Relaxed);
        self
    }

    /// The owner id written to lock files.
    pub fn owner(&self) -> &str {
        &self.inner.owner
    }

    /// The lease length.
    pub fn lease(&self) -> Duration {
        Duration::from_millis(self.inner.lease_ms())
    }

    /// The directory on disk of an object store path such as
    /// `segments/tenant/namespace`. The local object store writes each
    /// path part under its percent-encoded name, and so does this.
    pub fn directory(&self, object_path: &str) -> PathBuf {
        self.inner.path(object_path)
    }

    /// Renews the lease of every directory this owner holds, now. The
    /// renewal thread does this on its own; tests call it to avoid waiting.
    pub fn renew_held(&self) {
        self.inner.renew_held();
    }

    /// Gives up every directory this owner holds, for good: for a compactor
    /// that must not write any more because another process has taken its
    /// place. From now on no lease is renewed, no hold is granted
    /// ([`CompactError::Retired`]), and a hold that is under way cannot
    /// publish. The lock files are left as they are and run out with their
    /// leases, after which another compactor takes the directories over.
    /// There is no way back; a process that is to compact again is
    /// restarted.
    pub fn retire(&self) {
        self.inner.retired.store(true, Ordering::SeqCst);
        self.inner.state().held.clear();
    }

    /// Whether [`Self::retire`] was called.
    pub fn is_retired(&self) -> bool {
        self.inner.is_retired()
    }

    /// Holds one manifest directory for a piece of work: waits for other
    /// work of this process in the directory to finish, then takes or
    /// renews the directory's lock file. Fails with
    /// [`CompactError::ManifestLocked`] while another owner's lease runs.
    pub(crate) async fn hold(&self, directory: PathBuf) -> Result<HeldDirectory, CompactError> {
        let gate = self.inner.gate(&directory).lock_owned().await;
        let inner = Arc::clone(&self.inner);
        let claimed = directory.clone();
        blocking(move || inner.acquire(&claimed)).await?;
        Ok(HeldDirectory {
            held: Arc::new(Held {
                manifests: self.clone(),
                directory,
                token: hold_token(),
                _gate: gate,
            }),
        })
    }
}

/// Proof that this process holds one manifest directory: its per-directory
/// mutex is locked and its lock file named this owner when the hold began.
/// The hold ends when the value is dropped; the lock file stays and keeps
/// being renewed.
pub(crate) struct HeldDirectory {
    /// Shared with file system work of this hold that is still running, so
    /// that the per-directory mutex stays locked until such work is done
    /// even if the hold's owner was dropped meanwhile.
    held: Arc<Held>,
}

struct Held {
    manifests: LocalManifests,
    directory: PathBuf,
    /// Part of every staged name of this hold; no other hold, of this or
    /// any other process, has the same.
    token: String,
    _gate: OwnedMutexGuard<()>,
}

impl HeldDirectory {
    /// The object store path to write a segment file to that a manifest
    /// published under this hold will name as `path`. The file gets the
    /// name `path` in [`Self::publish`], and only there. Until then no
    /// reader knows it, and no other hold can write a file of the same
    /// name, so what the publish renames is what this hold wrote.
    pub(crate) fn staged_path(&self, path: &str) -> String {
        staged_name(path, &self.held.token)
    }

    /// Replaces the directory's manifest with the next generation of
    /// `manifest`; see [`Inner::publish`].
    pub(crate) async fn publish(&self, manifest: &SegmentManifest) -> Result<(), CompactError> {
        let held = Arc::clone(&self.held);
        let manifest = manifest.clone();
        blocking(move || {
            held.manifests
                .inner
                .publish(&held.directory, &held.token, &manifest)
        })
        .await
    }

    /// Runs `work` while the directory's advisory lock is held and its
    /// lock file names this owner, so that no other process can publish or
    /// take the directory over meanwhile. The lease is written anew when
    /// the work is done, however long it took.
    pub(crate) async fn locked<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Path) -> Result<T, CompactError> + Send + 'static,
    ) -> Result<T, CompactError> {
        let held = Arc::clone(&self.held);
        blocking(move || {
            let inner = &held.manifests.inner;
            let _os_lock = lock_directory(&held.directory)?;
            inner.confirm(&held.directory)?;
            let done = work(&held.directory)?;
            inner.write_lease(&held.directory)?;
            Ok(done)
        })
        .await
    }
}

/// The staged name of a segment file: see [`HeldDirectory::staged_path`].
fn staged_name(path: &str, token: &str) -> String {
    format!("{path}.{token}{STAGED_SUFFIX}")
}

/// A token no other hold has: the time this process first asked for one,
/// its process id, and a count of the holds it has taken. Lower-case
/// hexadecimal digits and hyphens only, so it is the same in an object
/// store path and in a file name.
pub(crate) fn hold_token() -> String {
    static PROCESS: OnceLock<String> = OnceLock::new();
    static HOLDS: AtomicU64 = AtomicU64::new(0);
    let process = PROCESS.get_or_init(|| {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        format!("{nanos:x}-{:x}", std::process::id())
    });
    format!("{process}-{:x}", HOLDS.fetch_add(1, Ordering::Relaxed))
}

impl Inner {
    fn lease_ms(&self) -> u64 {
        self.lease_ms.load(Ordering::Relaxed)
    }

    fn is_retired(&self) -> bool {
        self.retired.load(Ordering::SeqCst)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // The state is a set and two maps that every critical section
        // leaves consistent, so a panic elsewhere does not spoil it.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The path on disk of an object store path. The local object store
    /// writes each path part under its percent-encoded name.
    fn path(&self, object_path: &str) -> PathBuf {
        self.root
            .join(slatedb::object_store::path::Path::from(object_path).as_ref())
    }

    fn gate(&self, directory: &Path) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(
            self.state()
                .gates
                .entry(directory.to_path_buf())
                .or_default(),
        )
    }

    /// Takes or renews the lock file of `directory`, creating the
    /// directory for a namespace that has no file yet, and starts renewing
    /// it in the background.
    fn acquire(self: &Arc<Self>, directory: &Path) -> Result<(), CompactError> {
        std::fs::create_dir_all(directory)?;
        // A look without the advisory lock first. The lock file is replaced
        // by a rename, so what is read is whole; and while it names another
        // owner whose lease runs, the answer under the advisory lock would
        // be the same refusal. A compactor that is kept out therefore never
        // waits behind the holder's publish, nor delays it.
        let holder = read_holder(&directory.join(LOCK_FILE), self.lease_ms())?;
        if let Some((owner, remaining_ms)) = refusal(&holder, &self.owner, unix_ms()) {
            return Err(CompactError::ManifestLocked {
                owner,
                remaining_ms,
            });
        }
        {
            let _os_lock = lock_directory(directory)?;
            self.claim(directory)?;
        }

        let mut state = self.state();
        if self.is_retired() {
            return Err(CompactError::Retired);
        }
        state.held.insert(directory.to_path_buf());
        if !state.renewing {
            state.renewing = true;
            spawn_renewal(Arc::downgrade(self));
        }
        Ok(())
    }

    /// Writes this owner and a fresh lease to the lock file, unless it
    /// names another owner whose lease has not run out. The caller holds
    /// the directory's advisory lock, so the check and the write are one
    /// step for every other process. This is how a hold begins, and the
    /// only place where a directory changes its owner.
    fn claim(&self, directory: &Path) -> Result<(), CompactError> {
        if self.is_retired() {
            return Err(CompactError::Retired);
        }
        let holder = read_holder(&directory.join(LOCK_FILE), self.lease_ms())?;
        if let Some((owner, remaining_ms)) = refusal(&holder, &self.owner, unix_ms()) {
            return Err(CompactError::ManifestLocked {
                owner,
                remaining_ms,
            });
        }
        self.write_lease(directory)
    }

    /// Checks, for work inside a hold, that the directory is still this
    /// owner's, and renews the lease. The caller holds the directory's
    /// advisory lock.
    ///
    /// Unlike [`Self::claim`] this refuses whenever the lock file names
    /// another owner, even one whose lease has run out: that owner took the
    /// directory over since the hold began and may have written and
    /// published there, so the hold is lost and what was prepared under it
    /// must not be published. The next hold starts from what is on disk. A
    /// lock file that is gone was taken by nobody, and is written again.
    fn confirm(&self, directory: &Path) -> Result<(), CompactError> {
        self.still_holds(directory)?;
        self.write_lease(directory)
    }

    /// The check of [`Self::confirm`] without the renewal. Under the
    /// advisory lock the answer stands until the lock is released; without
    /// it, the answer "lost" stands for good, and the answer "held" says
    /// only that no other owner has taken the directory yet.
    fn still_holds(&self, directory: &Path) -> Result<(), CompactError> {
        if self.is_retired() {
            return Err(CompactError::Retired);
        }
        let lease = self.lease_ms();
        let (owner, expires_ms) = match read_holder(&directory.join(LOCK_FILE), lease)? {
            Holder::Owner { owner, expires_ms } if owner != self.owner => (owner, expires_ms),
            Holder::Unreadable { expires_ms } => (UNREADABLE_LOCK_FILE.to_string(), expires_ms),
            Holder::Owner { .. } | Holder::Nobody => return Ok(()),
        };
        Err(CompactError::ManifestLocked {
            owner,
            remaining_ms: expires_ms.saturating_sub(unix_ms()),
        })
    }

    /// Writes the lock file with this owner and a lease that starts now.
    /// The caller holds the directory's advisory lock and has checked that
    /// the directory is this owner's to write. A retired owner writes
    /// nothing: its leases are to run out.
    fn write_lease(&self, directory: &Path) -> Result<(), CompactError> {
        if self.is_retired() {
            return Ok(());
        }
        write_lock_file(
            directory,
            &LockFile {
                owner: self.owner.clone(),
                lease_expires_unix_ms: unix_ms().saturating_add(self.lease_ms()),
            },
        )?;
        Ok(())
    }

    /// Publishes the next generation of a manifest. `token` is the hold's;
    /// the files the new manifest names and the manifest on disk does not
    /// are expected under their staged names ([`staged_name`]).
    ///
    /// Before the advisory lock is taken:
    ///
    /// 0. look at the lock file, and stop at once if it names another
    ///    owner: the hold is lost, and its staged files may be gone;
    /// 1. flush those staged files to disk. They are complete and nobody
    ///    else writes them, so this slow part needs no lock. A file that is
    ///    missing, or whose size or checksum is not what the new manifest
    ///    records, fails the publish.
    ///
    /// Then, under the directory's advisory lock (released on return, or by
    /// the kernel when the process is killed):
    ///
    /// 2. check that the lock file does not name another owner
    ///    ([`Self::confirm`]), and renew the lease;
    /// 3. check that the manifest on disk still has the generation the
    ///    caller read, else fail with a conflict;
    /// 4. write the new manifest, with the next generation and with its
    ///    segment numbers recorded as used, to the temporary file and flush
    ///    it;
    /// 5. rename each staged file to the name the new manifest calls it by,
    ///    and flush the directory;
    /// 6. rename the temporary file over the manifest, and flush the
    ///    directory;
    /// 7. write the lock file once more, so that the lease is whole when
    ///    the advisory lock is released however long the steps took. A
    ///    compactor that waited for the advisory lock because the lease had
    ///    run out meanwhile then finds the directory taken.
    ///
    /// A kill at any point leaves the old manifest (before the rename in
    /// step 6) or the new one (after it), never a mixture: a rename within
    /// one directory replaces the name atomically. What a kill can leave
    /// behind are staged files, the temporary file, and, from step 5, files
    /// under final names that no manifest names. No reader has seen those;
    /// the next publish of the same segment number renames its own files
    /// over them, and the orphan cleaner removes what is left.
    ///
    /// Step 5 never replaces a file a manifest names: it renames only to
    /// names the manifest on disk does not have, and a segment number that
    /// a manifest once named is never given out again. A compactor whose
    /// hold was lost fails in step 2, before it renames anything.
    ///
    /// The flushes are for a power failure, which a kill is not: the caller
    /// deletes hot keys on the strength of the published manifest, so the
    /// segment files must reach the disk before the manifest that names
    /// them, and the manifest's content before its name.
    fn publish(
        &self,
        directory: &Path,
        token: &str,
        manifest: &SegmentManifest,
    ) -> Result<(), CompactError> {
        // A hold that is lost is reported as that, here and when a staged
        // file cannot be flushed: the new owner's cleaner deletes the
        // staged files of other holds, and "file not found" would hide the
        // reason.
        self.still_holds(directory)?;
        // Looked at without the lock, to know which files to flush. The
        // generation check under the lock proves it was the same manifest.
        let mut flushed = HashSet::new();
        let looked_at = read_manifest_file(directory)?;
        for file in new_files(manifest, looked_at.as_ref()) {
            if let Err(error) = self.flush_staged(file, token) {
                self.still_holds(directory)?;
                return Err(error);
            }
            flushed.insert(file.path.as_str());
        }

        let _os_lock = lock_directory(directory)?;
        self.confirm(directory)?;

        let current = read_manifest_file(directory)?;
        let generation = current.as_ref().map_or(0, |current| current.generation);
        if generation != manifest.generation {
            return Err(CompactError::ManifestConflict {
                expected: manifest.generation,
                actual: generation,
            });
        }

        let mut next = manifest.clone();
        next.generation = manifest.generation.saturating_add(1);
        next.record_segment_numbers();
        let temp = directory.join(MANIFEST_TEMP_FILE);
        let mut file = File::create(&temp)?;
        file.write_all(&serde_json::to_vec(&next)?)?;
        file.sync_all()?;
        drop(file);

        let staged = new_files(manifest, current.as_ref());
        for file in &staged {
            if !flushed.contains(file.path.as_str()) {
                self.flush_staged(file, token)?;
            }
            std::fs::rename(
                self.path(&staged_name(&file.path, token)),
                self.path(&file.path),
            )?;
        }
        if !staged.is_empty() {
            File::open(directory)?.sync_all()?;
        }

        #[cfg(test)]
        std::thread::sleep(Duration::from_millis(
            self.publish_delay_ms.load(Ordering::Relaxed),
        ));
        std::fs::rename(&temp, directory.join(MANIFEST_FILE))?;
        File::open(directory)?.sync_all()?;
        self.write_lease(directory)
    }

    /// Reads the staged copy of `file` through, fails unless it has the
    /// size and checksum the manifest records for it, and flushes it to
    /// disk. So a publish never names a file whose content is not what its
    /// manifest entry says.
    fn flush_staged(&self, file: &SegmentFile, token: &str) -> Result<(), CompactError> {
        let mut staged = File::open(self.path(&staged_name(&file.path, token)))?;
        let mut hasher = crc32fast::Hasher::new();
        let mut size_bytes = 0u64;
        let mut buffer = vec![0u8; 1 << 16];
        loop {
            let read = staged.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
            size_bytes += read as u64;
        }
        if size_bytes != file.size_bytes || hasher.finalize() != file.crc32 {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "the staged file of {} is not what its manifest entry describes",
                    file.path
                ),
            )
            .into());
        }
        staged.sync_all()?;
        Ok(())
    }

    /// Moves the lease forward in every directory whose lock file still
    /// names this owner. A directory another owner has taken over (possible
    /// only after this process stood still for longer than the lease) is
    /// given up, and so is one that no longer exists.
    fn renew_held(&self) {
        if self.is_retired() {
            return;
        }
        let held: Vec<PathBuf> = self.state().held.iter().cloned().collect();
        for directory in held {
            match self.renew(&directory) {
                Ok(true) => {}
                Ok(false) => {
                    self.state().held.remove(&directory);
                }
                Err(error) => {
                    eprintln!(
                        "manifest lock renewal failed in {}: {error}",
                        directory.display()
                    );
                }
            }
        }
    }

    /// Renews one directory's lease. Returns false when the directory is
    /// gone or its lock file names another owner.
    ///
    /// The advisory lock is tried once and not waited for. When it is busy,
    /// this round leaves the directory out and the next one tries again: a
    /// publish of this process holds the lock and writes a fresh lease
    /// itself before it lets go, and a stopped process that keeps the lock
    /// must not hold up the renewal of every other directory.
    fn renew(&self, directory: &Path) -> std::io::Result<bool> {
        let handle = match File::open(directory) {
            Ok(handle) => handle,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        match handle.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(true),
            Err(TryLockError::Error(error)) => return Err(error),
        }
        let lease = self.lease_ms();
        match read_holder(&directory.join(LOCK_FILE), lease)? {
            Holder::Owner { owner, .. } if owner != self.owner => {
                eprintln!(
                    "manifest lock of {} was taken over by compactor {owner}",
                    directory.display()
                );
                return Ok(false);
            }
            Holder::Unreadable { .. } => return Ok(false),
            // Still this owner's, or removed by hand: nobody else has
            // claimed the directory since this owner last wrote the file.
            Holder::Owner { .. } | Holder::Nobody => {}
        }
        // Looked at again under the advisory lock: a renewal that was under
        // way when the owner retired must not write one more lease.
        if self.is_retired() {
            return Ok(false);
        }
        write_lock_file(
            directory,
            &LockFile {
                owner: self.owner.clone(),
                lease_expires_unix_ms: unix_ms().saturating_add(lease),
            },
        )?;
        Ok(true)
    }
}

/// The files `manifest` names and `current`, the manifest on disk, does
/// not: the files a publish gives their names.
fn new_files<'a>(
    manifest: &'a SegmentManifest,
    current: Option<&SegmentManifest>,
) -> Vec<&'a SegmentFile> {
    let known: HashSet<&str> = current
        .iter()
        .flat_map(|current| &current.segments)
        .flat_map(|entry| &entry.files)
        .map(|file| file.path.as_str())
        .collect();
    manifest
        .segments
        .iter()
        .flat_map(|entry| &entry.files)
        .filter(|file| !known.contains(file.path.as_str()))
        .collect()
}

/// Renews the leases of one [`LocalManifests`] until its last clone is
/// dropped. A thread, not a task: it must keep running while the async
/// runtime is busy or blocked, and a compactor may be used from more than
/// one runtime.
fn spawn_renewal(inner: Weak<Inner>) {
    let spawned = std::thread::Builder::new()
        .name("manifest-lease".to_string())
        .spawn(move || {
            loop {
                let Some(strong) = inner.upgrade() else {
                    return;
                };
                let interval = Duration::from_millis(strong.lease_ms()) / RENEWALS_PER_LEASE;
                drop(strong);
                std::thread::sleep(interval.max(Duration::from_millis(1)));
                let Some(strong) = inner.upgrade() else {
                    return;
                };
                if strong.is_retired() {
                    return;
                }
                strong.renew_held();
            }
        });
    if let Err(error) = spawned {
        eprintln!("manifest lock renewal could not start: {error}");
    }
}

/// Who a lock file says holds the directory.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Holder {
    /// No lock file, or an empty one.
    Nobody,
    /// A lock file naming an owner.
    Owner { owner: String, expires_ms: u64 },
    /// A lock file that is not the JSON this module writes. Nothing here
    /// writes such a file (lock files are replaced by rename), so its
    /// origin is unknown; it is honoured as another owner's lock for one
    /// lease after the file was last modified.
    Unreadable { expires_ms: u64 },
}

/// Reads a lock file's content as a [`Holder`]. `modified_ms` is the
/// file's modification time and `lease_ms` the reader's lease length.
fn parse_holder(content: &[u8], modified_ms: u64, lease_ms: u64) -> Holder {
    if content.iter().all(u8::is_ascii_whitespace) {
        return Holder::Nobody;
    }
    match serde_json::from_slice::<LockFile>(content) {
        Ok(lock) => Holder::Owner {
            owner: lock.owner,
            expires_ms: lock.lease_expires_unix_ms,
        },
        Err(_) => Holder::Unreadable {
            expires_ms: modified_ms.saturating_add(lease_ms),
        },
    }
}

/// Why `owner` may not take the directory at `now_ms`: the holder's name
/// and the milliseconds its lease still runs. `None` when the directory
/// is free, is this owner's already, or its holder's lease has run out.
fn refusal(holder: &Holder, owner: &str, now_ms: u64) -> Option<(String, u64)> {
    let (holder, expires_ms) = match holder {
        Holder::Nobody => return None,
        Holder::Owner {
            owner: holder,
            expires_ms,
        } => {
            if holder == owner {
                return None;
            }
            (holder.clone(), *expires_ms)
        }
        Holder::Unreadable { expires_ms } => (UNREADABLE_LOCK_FILE.to_string(), *expires_ms),
    };
    (now_ms < expires_ms).then(|| (holder, expires_ms - now_ms))
}

fn read_holder(path: &Path, lease_ms: u64) -> std::io::Result<Holder> {
    let content = match std::fs::read(path) {
        Ok(content) => content,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Holder::Nobody),
        Err(error) => return Err(error),
    };
    let modified_ms = std::fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .map(system_time_ms)
        .unwrap_or_else(|_| unix_ms());
    Ok(parse_holder(&content, modified_ms, lease_ms))
}

/// Replaces the lock file. The content is not flushed to disk: a lock only
/// matters while its writer may be alive, and after a power failure no
/// writer is.
fn write_lock_file(directory: &Path, lock: &LockFile) -> std::io::Result<()> {
    let temp = directory.join(LOCK_TEMP_FILE);
    std::fs::write(&temp, serde_json::to_vec(lock)?)?;
    std::fs::rename(&temp, directory.join(LOCK_FILE))
}

/// Reads the lock file of a manifest directory, or `None` when there is
/// none or it is not readable as one.
pub fn read_lock_file(directory: &Path) -> std::io::Result<Option<LockFile>> {
    match std::fs::read(directory.join(LOCK_FILE)) {
        Ok(content) => Ok(serde_json::from_slice(&content).ok()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Takes the exclusive advisory lock of a directory. Dropping the returned
/// file releases it. While another process or thread holds the lock this
/// tries again for [`ADVISORY_LOCK_WAIT`] and then fails with
/// [`CompactError::ManifestLocked`], naming [`ADVISORY_LOCK_HOLDER`]: the
/// holder may be a stopped process, which keeps the lock for as long as it
/// exists.
fn lock_directory(directory: &Path) -> Result<File, CompactError> {
    let handle = File::open(directory)?;
    let started = Instant::now();
    loop {
        match handle.try_lock() {
            Ok(()) => return Ok(handle),
            Err(TryLockError::WouldBlock) => {}
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        if started.elapsed() >= ADVISORY_LOCK_WAIT {
            return Err(CompactError::ManifestLocked {
                owner: ADVISORY_LOCK_HOLDER.to_string(),
                remaining_ms: duration_ms(ADVISORY_LOCK_WAIT),
            });
        }
        std::thread::sleep(ADVISORY_LOCK_POLL);
    }
}

/// Reads the manifest in a directory from disk, or `None` when nothing
/// was published there yet.
pub(crate) fn read_manifest_file(
    directory: &Path,
) -> Result<Option<SegmentManifest>, CompactError> {
    match std::fs::read(directory.join(MANIFEST_FILE)) {
        Ok(content) => Ok(Some(serde_json::from_slice(&content)?)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Runs file system work, which can wait for an advisory lock, off the
/// async threads.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, CompactError> + Send + 'static,
) -> Result<T, CompactError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(std::io::Error::other)?
}

fn unix_ms() -> u64 {
    system_time_ms(SystemTime::now())
}

fn system_time_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map(duration_ms)
        .unwrap_or(0)
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use tempfile::TempDir;

    const LEASE_MS: u64 = 30_000;
    const NAMESPACE: &str = "segments/tenant-1/default";

    fn lock_json(owner: &str, expires_ms: u64) -> Vec<u8> {
        serde_json::to_vec(&LockFile {
            owner: owner.to_string(),
            lease_expires_unix_ms: expires_ms,
        })
        .unwrap()
    }

    /// A directory for one namespace under a new temporary root.
    fn namespace_dir() -> (TempDir, PathBuf) {
        let root = TempDir::new().expect("temp dir");
        let directory = LocalManifests::new(root.path(), "unused").directory(NAMESPACE);
        std::fs::create_dir_all(&directory).expect("namespace directory");
        (root, directory)
    }

    fn lock_on_disk(directory: &Path) -> LockFile {
        read_lock_file(directory)
            .expect("lock file should read")
            .expect("lock file should exist")
    }

    /// Writes `content` where `held` stages the file `name` of the
    /// namespace, and returns the record a manifest names the file by.
    fn stage(
        local: &LocalManifests,
        held: &HeldDirectory,
        name: &str,
        content: &[u8],
    ) -> SegmentFile {
        let path = format!("{NAMESPACE}/{name}");
        std::fs::write(local.directory(&held.staged_path(&path)), content)
            .expect("staged file should write");
        SegmentFile {
            kind: tracelake_core::SegmentFileKind::TracePack,
            path,
            size_bytes: content.len() as u64,
            crc32: crc32fast::hash(content),
        }
    }

    /// A manifest for the namespace that names one segment with `files`.
    fn manifest_naming(files: Vec<SegmentFile>) -> SegmentManifest {
        let mut manifest = SegmentManifest::new("tenant-1", "default");
        manifest.segments.push(tracelake_core::SegmentEntry {
            segment_id: "segment-000001".to_string(),
            trace_count: 0,
            span_count: 0,
            tier: Default::default(),
            files,
            stats: Default::default(),
            record_stats: None,
        });
        manifest
    }

    /// Names of the files in a directory, sorted.
    fn names(directory: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(directory)
            .expect("directory should list")
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    fn locked_by(error: CompactError) -> (String, u64) {
        match error {
            CompactError::ManifestLocked {
                owner,
                remaining_ms,
            } => (owner, remaining_ms),
            other => panic!("expected ManifestLocked, got {other}"),
        }
    }

    #[test]
    fn nobody_holds_a_directory_whose_lock_file_is_empty() {
        assert_eq!(parse_holder(b"", 5, LEASE_MS), Holder::Nobody);
        assert_eq!(parse_holder(b" \n", 5, LEASE_MS), Holder::Nobody);
        assert_eq!(refusal(&Holder::Nobody, "a", 1_000), None);
    }

    #[test]
    fn an_owner_is_not_refused_its_own_lock_live_or_expired() {
        let holder = parse_holder(&lock_json("a", 5_000), 0, LEASE_MS);
        assert_eq!(refusal(&holder, "a", 4_000), None);
        assert_eq!(refusal(&holder, "a", 6_000), None);
    }

    #[test]
    fn another_owners_lock_refuses_until_its_lease_ends() {
        let holder = parse_holder(&lock_json("b", 5_000), 0, LEASE_MS);
        assert_eq!(
            holder,
            Holder::Owner {
                owner: "b".to_string(),
                expires_ms: 5_000
            }
        );
        assert_eq!(refusal(&holder, "a", 4_000), Some(("b".to_string(), 1_000)));
        assert_eq!(refusal(&holder, "a", 5_000), None);
        assert_eq!(refusal(&holder, "a", 9_000), None);
    }

    #[test]
    fn an_unreadable_lock_file_refuses_for_one_lease_after_its_last_change() {
        for content in [&b"{\"owner\":"[..], b"not json", b"{}", b"[1]"] {
            let holder = parse_holder(content, 10_000, LEASE_MS);
            assert_eq!(holder, Holder::Unreadable { expires_ms: 40_000 });
            assert_eq!(
                refusal(&holder, "a", 39_999),
                Some(("an unreadable lock file".to_string(), 1))
            );
            assert_eq!(refusal(&holder, "a", 40_000), None);
        }
    }

    #[test]
    fn the_process_owner_does_not_change() {
        assert_eq!(process_owner(), process_owner());
        assert!(process_owner().starts_with(&format!("{}-", std::process::id())));
    }

    #[tokio::test]
    async fn a_free_directory_is_taken_and_its_lock_file_names_the_owner() {
        let root = TempDir::new().expect("temp dir");
        let local = LocalManifests::new(root.path(), "a");
        let directory = local.directory(NAMESPACE);
        let before = unix_ms();

        // The directory of a namespace that has no file yet is created.
        let _held = local.hold(directory.clone()).await.expect("free");

        let lock = lock_on_disk(&directory);
        assert_eq!(lock.owner, "a");
        assert!(lock.lease_expires_unix_ms >= before + LEASE_MS);
        assert!(!directory.join(LOCK_TEMP_FILE).exists());
    }

    #[tokio::test]
    async fn an_empty_lock_file_is_free() {
        let (root, directory) = namespace_dir();
        std::fs::write(directory.join(LOCK_FILE), b"").unwrap();

        let local = LocalManifests::new(root.path(), "a");
        local.hold(directory.clone()).await.expect("free");

        assert_eq!(lock_on_disk(&directory).owner, "a");
    }

    #[tokio::test]
    async fn an_owner_renews_its_own_lock() {
        let (root, directory) = namespace_dir();
        let local = LocalManifests::new(root.path(), "a");
        drop(local.hold(directory.clone()).await.expect("free"));
        let first = lock_on_disk(&directory).lease_expires_unix_ms;

        tokio::time::sleep(Duration::from_millis(5)).await;
        drop(local.hold(directory.clone()).await.expect("own"));
        let second = lock_on_disk(&directory).lease_expires_unix_ms;
        assert!(second > first, "a new hold renews the lease");

        tokio::time::sleep(Duration::from_millis(5)).await;
        local.renew_held();
        let third = lock_on_disk(&directory);
        assert!(third.lease_expires_unix_ms > second, "so does a renewal");
        assert_eq!(third.owner, "a");
    }

    #[tokio::test]
    async fn a_live_lock_of_another_owner_refuses_and_is_left_alone() {
        let (root, directory) = namespace_dir();
        let first = LocalManifests::new(root.path(), "a");
        drop(first.hold(directory.clone()).await.expect("free"));
        let before = lock_on_disk(&directory);

        let second = LocalManifests::new(root.path(), "b");
        let error = second
            .hold(directory.clone())
            .await
            .err()
            .expect("the directory is a's");

        let (owner, remaining_ms) = locked_by(error);
        assert_eq!(owner, "a");
        assert!(remaining_ms > 0 && remaining_ms <= LEASE_MS);
        assert_eq!(lock_on_disk(&directory), before);
    }

    #[tokio::test]
    async fn an_expired_lock_of_another_owner_is_taken_over() {
        let (root, directory) = namespace_dir();
        std::fs::write(directory.join(LOCK_FILE), lock_json("dead", unix_ms() - 1)).unwrap();

        let local = LocalManifests::new(root.path(), "b");
        local.hold(directory.clone()).await.expect("expired");

        assert_eq!(lock_on_disk(&directory).owner, "b");
    }

    #[tokio::test]
    async fn an_unreadable_lock_file_blocks_for_one_lease_and_is_then_replaced() {
        let (root, directory) = namespace_dir();
        let lock_path = directory.join(LOCK_FILE);
        std::fs::write(&lock_path, b"{\"owner\": \"half a lo").unwrap();
        let local = LocalManifests::new(root.path(), "a");

        let error = local
            .hold(directory.clone())
            .await
            .err()
            .expect("the file was written a moment ago");
        let (owner, remaining_ms) = locked_by(error);
        assert_eq!(owner, "an unreadable lock file");
        assert!(remaining_ms <= LEASE_MS);
        assert_eq!(
            std::fs::read(&lock_path).unwrap(),
            b"{\"owner\": \"half a lo"
        );

        // The same file, last changed longer ago than one lease.
        let old = SystemTime::now() - Duration::from_millis(LEASE_MS + 1_000);
        File::options()
            .write(true)
            .open(&lock_path)
            .unwrap()
            .set_modified(old)
            .unwrap();
        local.hold(directory.clone()).await.expect("lease is over");
        assert_eq!(lock_on_disk(&directory).owner, "a");
    }

    #[tokio::test]
    async fn a_lock_outlives_its_lease_while_its_owner_lives_and_not_after() {
        let lease = Duration::from_millis(600);
        let (root, directory) = namespace_dir();
        let first = LocalManifests::new(root.path(), "a").with_lease(lease);
        drop(first.hold(directory.clone()).await.expect("free"));
        let second = LocalManifests::new(root.path(), "b").with_lease(lease);

        // Two and a half leases later the renewal thread has kept it.
        tokio::time::sleep(lease * 5 / 2).await;
        let error = second
            .hold(directory.clone())
            .await
            .err()
            .expect("a still lives");
        assert_eq!(locked_by(error).0, "a");

        // The owner goes away, as a killed process does: nothing renews the
        // lease, and it runs out.
        drop(first);
        tokio::time::sleep(lease * 2).await;
        second.hold(directory.clone()).await.expect("a is gone");
        assert_eq!(lock_on_disk(&directory).owner, "b");
    }

    #[tokio::test]
    async fn a_renewal_gives_up_a_directory_another_owner_took_over() {
        let (root, directory) = namespace_dir();
        let local = LocalManifests::new(root.path(), "a");
        drop(local.hold(directory.clone()).await.expect("free"));
        let taken = lock_json("b", unix_ms() + LEASE_MS);
        std::fs::write(directory.join(LOCK_FILE), &taken).unwrap();

        local.renew_held();

        assert_eq!(std::fs::read(directory.join(LOCK_FILE)).unwrap(), taken);
        assert!(local.inner.state().held.is_empty());
    }

    #[tokio::test]
    async fn a_retired_owner_lets_its_leases_run_out_and_takes_nothing_again() {
        let lease = Duration::from_millis(1_000);
        let root = TempDir::new().expect("temp dir");
        let local = LocalManifests::new(root.path(), "a").with_lease(lease);
        let directory = local.directory(NAMESPACE);
        let other = local.directory("segments/tenant-1/other");
        drop(local.hold(other.clone()).await.expect("free"));
        // A hold is under way in one directory, with a file staged.
        let held = local.hold(directory.clone()).await.expect("free");
        let staged = stage(&local, &held, "segment-000001.tracepack", b"pack");
        let before = (lock_on_disk(&directory), lock_on_disk(&other));
        tokio::time::sleep(Duration::from_millis(5)).await;

        local.retire();
        assert!(local.is_retired());

        // Nothing writes a lock file any more: not a renewal, not a
        // publish or other work of the hold under way, not a new hold.
        local.renew_held();
        let error = held
            .publish(&manifest_naming(vec![staged]))
            .await
            .expect_err("a retired owner does not publish");
        assert!(matches!(error, CompactError::Retired), "{error}");
        assert!(!directory.join(MANIFEST_FILE).exists());
        assert!(!directory.join("segment-000001.tracepack").exists());
        let error = held.locked(|_| Ok(())).await.expect_err("nor work");
        assert!(matches!(error, CompactError::Retired), "{error}");
        drop(held);
        for directory in [&directory, &other] {
            let error = local
                .hold(directory.clone())
                .await
                .err()
                .expect("a retired owner holds nothing");
            assert!(matches!(error, CompactError::Retired), "{error}");
        }
        assert_eq!((lock_on_disk(&directory), lock_on_disk(&other)), before);
        assert!(local.inner.state().held.is_empty());

        // Another owner is refused while the leases run, and takes the
        // directories over after that, although the retired one lives on.
        let second = LocalManifests::new(root.path(), "b").with_lease(lease);
        let error = second
            .hold(directory.clone())
            .await
            .err()
            .expect("a's lease still runs");
        assert_eq!(locked_by(error).0, "a");
        tokio::time::sleep(lease * 2).await;
        drop(second.hold(directory.clone()).await.expect("lease over"));
        drop(second.hold(other.clone()).await.expect("lease over"));
        assert_eq!(lock_on_disk(&directory).owner, "b");
        assert_eq!(lock_on_disk(&other).owner, "b");
    }

    #[tokio::test]
    async fn publish_replaces_the_manifest_and_advances_the_generation() {
        let root = TempDir::new().expect("temp dir");
        let local = LocalManifests::new(root.path(), "a");
        let directory = local.directory(NAMESPACE);
        let held = local.hold(directory.clone()).await.expect("free");

        let mut manifest = SegmentManifest::new("tenant-1", "default");
        manifest.owner = "a".to_string();
        held.publish(&manifest).await.expect("first publish");
        let first = read_manifest_file(&directory).unwrap().expect("manifest");
        assert_eq!(first.generation, 1);
        assert_eq!(first.owner, "a");

        let mut second = first.clone();
        second.watermark = Some("second".to_string());
        held.publish(&second).await.expect("second publish");
        let latest = read_manifest_file(&directory).unwrap().expect("manifest");
        assert_eq!(latest.generation, 2);
        assert_eq!(latest.watermark.as_deref(), Some("second"));
        assert!(!directory.join(MANIFEST_TEMP_FILE).exists());
    }

    #[tokio::test]
    async fn a_stale_generation_is_rejected_and_leaves_the_manifest_alone() {
        let root = TempDir::new().expect("temp dir");
        let local = LocalManifests::new(root.path(), "a");
        let directory = local.directory(NAMESPACE);
        let held = local.hold(directory.clone()).await.expect("free");
        held.publish(&SegmentManifest::new("tenant-1", "default"))
            .await
            .expect("initial publish");

        let stale = read_manifest_file(&directory).unwrap().expect("manifest");
        let mut first = stale.clone();
        first.watermark = Some("first".to_string());
        held.publish(&first).await.expect("first writer");
        let published = std::fs::read(directory.join(MANIFEST_FILE)).unwrap();

        // The stale writer has a segment file staged, too.
        let mut second = stale;
        second.watermark = Some("second".to_string());
        let staged = stage(&local, &held, "segment-000001.tracepack", b"pack");
        second.segments = manifest_naming(vec![staged]).segments;
        let before = names(&directory);
        let error = held
            .publish(&second)
            .await
            .expect_err("stale writer must be rejected");

        assert!(matches!(
            error,
            CompactError::ManifestConflict {
                expected: 1,
                actual: 2
            }
        ));
        assert_eq!(
            std::fs::read(directory.join(MANIFEST_FILE)).unwrap(),
            published
        );
        assert_eq!(names(&directory), before, "no file was renamed or left");

        // A first manifest must start from generation 0.
        let other = local.directory("segments/tenant-1/other");
        let held = local.hold(other.clone()).await.expect("free");
        let mut late = SegmentManifest::new("tenant-1", "other");
        late.generation = 3;
        let error = held.publish(&late).await.expect_err("nothing to replace");
        assert!(matches!(
            error,
            CompactError::ManifestConflict {
                expected: 3,
                actual: 0
            }
        ));
        assert!(!other.join(MANIFEST_FILE).exists());
    }

    #[tokio::test]
    async fn a_publish_is_refused_once_the_lock_file_names_another_owner() {
        // What a takeover during the hold leaves on disk: while the other
        // owner's lease runs, and after it has run out.
        for lease_over in [false, true] {
            let root = TempDir::new().expect("temp dir");
            let local = LocalManifests::new(root.path(), "a");
            let directory = local.directory(NAMESPACE);
            let held = local.hold(directory.clone()).await.expect("free");
            let staged = stage(&local, &held, "segment-000001.tracepack", b"pack");
            let expires_ms = if lease_over {
                unix_ms() - 1_000
            } else {
                unix_ms() + LEASE_MS
            };
            std::fs::write(directory.join(LOCK_FILE), lock_json("b", expires_ms)).unwrap();
            let before = names(&directory);

            let error = held
                .publish(&manifest_naming(vec![staged]))
                .await
                .expect_err("the directory was b's meanwhile");

            let (owner, remaining_ms) = locked_by(error);
            assert_eq!(owner, "b");
            assert_eq!(remaining_ms == 0, lease_over);
            assert_eq!(names(&directory), before, "nothing was renamed or written");
            assert_eq!(lock_on_disk(&directory).owner, "b");

            // The new owner's cleaner deletes the staged files of a lost
            // hold. The publish is still refused for the lock, not for a
            // missing file.
            let manifest = manifest_naming(vec![stage(
                &local,
                &held,
                "segment-000001.tracepack",
                b"pack",
            )]);
            std::fs::remove_file(
                local.directory(&held.staged_path(&manifest.segments[0].files[0].path)),
            )
            .unwrap();
            let error = held
                .publish(&manifest)
                .await
                .expect_err("the directory was b's meanwhile");
            assert_eq!(locked_by(error).0, "b");

            // The same for other work under the advisory lock.
            let error = held
                .locked(|_| Ok(()))
                .await
                .expect_err("the directory was b's meanwhile");
            assert_eq!(locked_by(error).0, "b");

            // Only a new hold takes a directory back, once the lease is over.
            drop(held);
            let again = local.hold(directory.clone()).await;
            assert_eq!(again.is_ok(), lease_over);
        }
    }

    #[tokio::test]
    async fn a_publish_names_only_files_this_hold_staged_with_the_content_recorded() {
        let root = TempDir::new().expect("temp dir");
        let local = LocalManifests::new(root.path(), "a");
        let directory = local.directory(NAMESPACE);
        let held = local.hold(directory.clone()).await.expect("free");
        let final_name = directory.join("segment-000001.tracepack");
        let record = |content: &[u8]| SegmentFile {
            kind: tracelake_core::SegmentFileKind::TracePack,
            path: format!("{NAMESPACE}/segment-000001.tracepack"),
            size_bytes: content.len() as u64,
            crc32: crc32fast::hash(content),
        };
        let refused = async |content: &[u8]| {
            let error = held
                .publish(&manifest_naming(vec![record(content)]))
                .await
                .expect_err("the publish must be refused");
            assert!(matches!(error, CompactError::Io(_)), "{error}");
            assert!(!directory.join(MANIFEST_FILE).exists());
        };

        // Nothing is staged.
        refused(b"pack").await;

        // A file of the final name is there, with the recorded content, but
        // this hold did not stage it: a killed publish of another hold
        // left it, or another compactor wrote it.
        std::fs::write(&final_name, b"pack").unwrap();
        refused(b"pack").await;
        assert_eq!(std::fs::read(&final_name).unwrap(), b"pack");

        // Another hold of the same process staged it.
        drop(held);
        let other = local.hold(directory.clone()).await.expect("own");
        stage(&local, &other, "segment-000001.tracepack", b"pack");
        drop(other);
        let held = local.hold(directory.clone()).await.expect("own");
        let refused = async |content: &[u8]| {
            let error = held
                .publish(&manifest_naming(vec![record(content)]))
                .await
                .expect_err("the publish must be refused");
            assert!(matches!(error, CompactError::Io(_)), "{error}");
            assert!(!directory.join(MANIFEST_FILE).exists());
        };
        refused(b"pack").await;

        // This hold staged it, and the content is not what the manifest
        // records: another size, or the same size and another checksum.
        stage(&local, &held, "segment-000001.tracepack", b"pack");
        refused(b"a longer pack").await;
        refused(b"back").await;
        assert_eq!(std::fs::read(&final_name).unwrap(), b"pack");

        // Staged by this hold with the recorded content: the file gets its
        // name, over the leftover, and the manifest names it.
        let staged = stage(&local, &held, "segment-000001.tracepack", b"mine");
        let staged_on_disk = local.directory(&held.staged_path(&staged.path));
        let manifest = manifest_naming(vec![staged]);
        held.publish(&manifest).await.expect("everything is staged");
        assert_eq!(std::fs::read(&final_name).unwrap(), b"mine");
        assert!(!staged_on_disk.exists());
        let published = read_manifest_file(&directory).unwrap().unwrap();
        assert_eq!(published.segments, manifest.segments);
        assert_eq!(published.generation, 1);

        // A later publish of the same hold stages nothing for the files the
        // manifest on disk already names, and leaves them alone.
        let mut next = published.clone();
        next.watermark = Some("later".to_string());
        held.publish(&next).await.expect("nothing new to name");
        assert_eq!(std::fs::read(&final_name).unwrap(), b"mine");
        assert_eq!(
            read_manifest_file(&directory).unwrap().unwrap().generation,
            2
        );
    }

    #[tokio::test]
    async fn a_publish_slower_than_the_lease_does_not_lose_the_directory() {
        let lease = Duration::from_millis(300);
        let (root, directory) = namespace_dir();
        let first = LocalManifests::new(root.path(), "a").with_lease(lease);
        let second = LocalManifests::new(root.path(), "b").with_lease(lease);
        let held = first.hold(directory.clone()).await.expect("free");

        // Nearly three leases under the advisory lock, where the renewal
        // thread cannot renew. Not a whole number of its rounds, so that no
        // round of it happens to renew the lease just when the publish ends.
        first.inner.publish_delay_ms.store(875, Ordering::Relaxed);
        let publish = tokio::spawn(async move {
            held.publish(&SegmentManifest::new("tenant-1", "default"))
                .await
        });

        // A second owner asks all the while: before the lease written at
        // the start of the publish has run out, and after, when it waits
        // for the advisory lock and gets it the moment the publish ends.
        let mut refused_by = Vec::new();
        while !publish.is_finished() {
            let error = second
                .hold(directory.clone())
                .await
                .err()
                .expect("a is publishing");
            refused_by.push(locked_by(error).0);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        publish.await.expect("task").expect("the publish succeeds");
        let error = second
            .hold(directory.clone())
            .await
            .err()
            .expect("the publish left a whole lease");
        assert_eq!(locked_by(error).0, "a");

        assert!(
            refused_by
                .iter()
                .all(|owner| owner == "a" || owner == ADVISORY_LOCK_HOLDER),
            "{refused_by:?}"
        );
        assert_eq!(lock_on_disk(&directory).owner, "a");
        let manifest = read_manifest_file(&directory).unwrap().expect("manifest");
        assert_eq!(manifest.generation, 1);
    }

    #[tokio::test]
    async fn work_under_the_advisory_lock_ends_with_a_whole_lease() {
        let lease = Duration::from_millis(300);
        let (root, directory) = namespace_dir();
        let first = LocalManifests::new(root.path(), "a").with_lease(lease);
        let second = LocalManifests::new(root.path(), "b").with_lease(lease);
        let held = first.hold(directory.clone()).await.expect("free");

        // As long as the slow publish of the test above, for its reason.
        let work = tokio::spawn(async move {
            held.locked(|_| {
                std::thread::sleep(Duration::from_millis(875));
                Ok(())
            })
            .await
        });
        while !work.is_finished() {
            assert!(second.hold(directory.clone()).await.is_err());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        work.await.expect("task").expect("the work succeeds");

        let error = second
            .hold(directory.clone())
            .await
            .err()
            .expect("the work left a whole lease");
        assert_eq!(locked_by(error).0, "a");
    }

    /// Takes the advisory lock of a directory as another process would, and
    /// keeps it until the returned sender is used or dropped, or for five
    /// seconds, so that code that waits for the lock without a limit fails
    /// a test instead of hanging it.
    fn keep_advisory_lock(directory: &Path) -> std::sync::mpsc::Sender<()> {
        let kept = File::open(directory).expect("directory should open");
        kept.lock().expect("the lock is free");
        let (release, released) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = released.recv_timeout(Duration::from_secs(5));
            drop(kept);
        });
        release
    }

    #[tokio::test]
    async fn a_renewal_does_not_wait_for_an_advisory_lock_that_is_kept() {
        let (root, kept) = namespace_dir();
        let local = LocalManifests::new(root.path(), "a");
        let free = local.directory("segments/tenant-1/other");
        drop(local.hold(kept.clone()).await.expect("free"));
        drop(local.hold(free.clone()).await.expect("free"));
        let (kept_before, free_before) = (lock_on_disk(&kept), lock_on_disk(&free));
        tokio::time::sleep(Duration::from_millis(5)).await;

        // A stopped process keeps the advisory lock of one directory.
        let release = keep_advisory_lock(&kept);
        let started = Instant::now();
        local.renew_held();

        assert!(started.elapsed() < ADVISORY_LOCK_WAIT, "the renewal waited");
        assert_eq!(lock_on_disk(&kept), kept_before, "left out of this round");
        assert!(lock_on_disk(&free).lease_expires_unix_ms > free_before.lease_expires_unix_ms);
        assert_eq!(local.inner.state().held.len(), 2, "and not given up");

        // Once the lock is free, the next round renews the directory.
        drop(release);
        let deadline = Instant::now() + Duration::from_secs(10);
        while lock_on_disk(&kept) == kept_before {
            assert!(Instant::now() < deadline, "the lease was not renewed");
            tokio::time::sleep(Duration::from_millis(5)).await;
            local.renew_held();
        }
    }

    #[tokio::test]
    async fn a_kept_advisory_lock_refuses_after_a_bounded_wait() {
        let root = TempDir::new().expect("temp dir");
        let local = LocalManifests::new(root.path(), "a");
        let directory = local.directory(NAMESPACE);
        let other = local.directory("segments/tenant-1/other");
        std::fs::create_dir_all(&other).unwrap();
        let held = local.hold(directory.clone()).await.expect("free");
        let staged = stage(&local, &held, "segment-000001.tracepack", b"pack");
        let manifest = manifest_naming(vec![staged]);

        // A publish: refused, and nothing has changed.
        let release = keep_advisory_lock(&directory);
        let before = names(&directory);
        let started = Instant::now();
        let error = held.publish(&manifest).await.expect_err("the lock is kept");
        let (owner, remaining_ms) = locked_by(error);
        assert_eq!(owner, ADVISORY_LOCK_HOLDER);
        assert!(remaining_ms > 0);
        assert!(started.elapsed() >= ADVISORY_LOCK_WAIT);
        assert_eq!(names(&directory), before);

        // Once the lock is free the same publish goes through.
        drop(release);
        let deadline = Instant::now() + Duration::from_secs(10);
        while let Err(error) = held.publish(&manifest).await {
            assert_eq!(locked_by(error).0, ADVISORY_LOCK_HOLDER);
            assert!(Instant::now() < deadline, "the lock was not released");
        }
        assert_eq!(
            read_manifest_file(&directory).unwrap().unwrap().generation,
            1
        );

        // A new hold, in a directory nobody holds: refused the same way,
        // and no lock file is written.
        let release = keep_advisory_lock(&other);
        let error = local
            .hold(other.clone())
            .await
            .err()
            .expect("the lock is kept");
        assert_eq!(locked_by(error).0, ADVISORY_LOCK_HOLDER);
        assert!(!other.join(LOCK_FILE).exists());

        // Where the lock file names another owner whose lease runs, the
        // refusal names that owner and does not wait for the advisory lock.
        std::fs::write(other.join(LOCK_FILE), lock_json("b", unix_ms() + LEASE_MS)).unwrap();
        let started = Instant::now();
        let error = local
            .hold(other.clone())
            .await
            .err()
            .expect("the directory is b's");
        assert_eq!(locked_by(error).0, "b");
        assert!(started.elapsed() < ADVISORY_LOCK_WAIT);
        drop(release);
    }

    /// Owners that start at the same instant on a directory whose lock is
    /// free (even rounds) or expired (odd rounds): exactly one takes it.
    #[test]
    fn racing_owners_take_a_free_or_expired_lock_exactly_once() {
        const OWNERS: usize = 6;
        const ROUNDS: usize = 40;

        for round in 0..ROUNDS {
            let (root, directory) = namespace_dir();
            if round % 2 == 1 {
                std::fs::write(directory.join(LOCK_FILE), lock_json("dead", unix_ms() - 1))
                    .unwrap();
            }
            let start = Barrier::new(OWNERS);
            let outcomes: Vec<Result<(), CompactError>> = std::thread::scope(|scope| {
                let racers: Vec<_> = (0..OWNERS)
                    .map(|owner| {
                        let local = LocalManifests::new(root.path(), format!("owner-{owner}"));
                        let (start, directory) = (&start, &directory);
                        scope.spawn(move || {
                            start.wait();
                            local.inner.acquire(directory)
                        })
                    })
                    .collect();
                racers
                    .into_iter()
                    .map(|racer| racer.join().expect("racer"))
                    .collect()
            });

            let winners: Vec<usize> = (0..OWNERS)
                .filter(|owner| outcomes[*owner].is_ok())
                .collect();
            assert_eq!(winners.len(), 1, "round {round}: {outcomes:?}");
            let winner = format!("owner-{}", winners[0]);
            assert_eq!(lock_on_disk(&directory).owner, winner);
            for outcome in outcomes.into_iter().filter_map(Result::err) {
                assert_eq!(locked_by(outcome).0, winner, "round {round}");
            }
        }
    }

    /// Several owners each try, many times, to publish the next generation
    /// of one manifest. Only the owner that took the lock ever publishes,
    /// and every generation it published is on disk.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn of_many_owners_hammering_one_directory_only_one_ever_publishes() {
        const OWNERS: usize = 6;
        const ATTEMPTS: usize = 40;

        let root = TempDir::new().expect("temp dir");
        let directory = LocalManifests::new(root.path(), "unused").directory(NAMESPACE);
        let tasks: Vec<_> = (0..OWNERS)
            .map(|owner| {
                let local = LocalManifests::new(root.path(), format!("owner-{owner}"));
                let directory = directory.clone();
                tokio::spawn(async move {
                    let mut published = 0u64;
                    for _ in 0..ATTEMPTS {
                        match local.hold(directory.clone()).await {
                            Ok(held) => {
                                let mut manifest = read_manifest_file(&directory)
                                    .expect("manifest should read")
                                    .unwrap_or_else(|| SegmentManifest::new("tenant-1", "default"));
                                manifest.owner = local.owner().to_string();
                                held.publish(&manifest).await.expect("the holder publishes");
                                published += 1;
                            }
                            Err(error) => {
                                locked_by(error);
                            }
                        }
                        tokio::task::yield_now().await;
                    }
                    published
                })
            })
            .collect();
        let mut published = Vec::new();
        for task in tasks {
            published.push(task.await.expect("task"));
        }

        let publishers: Vec<usize> = (0..OWNERS).filter(|owner| published[*owner] > 0).collect();
        assert_eq!(publishers.len(), 1, "{published:?}");
        let winner = publishers[0];
        assert_eq!(published[winner], ATTEMPTS as u64);
        let manifest = read_manifest_file(&directory).unwrap().expect("manifest");
        assert_eq!(manifest.generation, ATTEMPTS as u64);
        assert_eq!(manifest.owner, format!("owner-{winner}"));
        assert_eq!(lock_on_disk(&directory).owner, format!("owner-{winner}"));
    }

    /// Writers under one owner id that read the manifest and publish without
    /// any coordination between them, as two handles with the same id
    /// would. The generation check under the directory's advisory lock
    /// turns every lost race into a conflict: no publish is overwritten.
    #[test]
    fn uncoordinated_publishes_of_one_owner_conflict_instead_of_overwriting() {
        const WRITERS: usize = 6;
        const ATTEMPTS: usize = 50;

        let (root, directory) = namespace_dir();
        let published: u64 = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..WRITERS)
                .map(|_| {
                    let local = LocalManifests::new(root.path(), "a");
                    let directory = &directory;
                    scope.spawn(move || {
                        let mut published = 0u64;
                        for _ in 0..ATTEMPTS {
                            let manifest = read_manifest_file(directory)
                                .expect("manifest should read")
                                .unwrap_or_else(|| SegmentManifest::new("tenant-1", "default"));
                            // No file is staged, so any token will do.
                            match local.inner.publish(directory, "0", &manifest) {
                                Ok(()) => published += 1,
                                Err(CompactError::ManifestConflict { .. }) => {}
                                // Five other writers kept the advisory
                                // lock busy for the whole wait.
                                Err(CompactError::ManifestLocked { owner, .. })
                                    if owner == ADVISORY_LOCK_HOLDER => {}
                                Err(other) => panic!("unexpected error: {other}"),
                            }
                        }
                        published
                    })
                })
                .collect();
            writers
                .into_iter()
                .map(|writer| writer.join().expect("writer"))
                .sum()
        });

        let manifest = read_manifest_file(&directory).unwrap().expect("manifest");
        assert!(published > 0);
        assert_eq!(manifest.generation, published);
    }
}

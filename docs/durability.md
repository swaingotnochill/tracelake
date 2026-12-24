# Durability: publishing, locks, and recovery after a crash

This page describes what TraceLake does so that a process killed at any
moment (`kill -9`, out of memory, a crash) loses no acknowledged data, and
what an operator sees after such a kill. It covers the compaction path: the
step that moves spans and records from the hot store into segment files and
a manifest. The hot store itself is SlateDB; its write path is described in
[release.md](release.md).

The code is in `tracelake-compact`: `compactor.rs` and `record_compactor.rs`
(the passes), `manifest_writer.rs` and `manifest_lock.rs` (publishing),
`orphan_cleaner.rs`, and `failpoint.rs`.

## The rules a pass follows

A namespace's compacted data is what its `manifest.json` names, and nothing
else. A segment file that no manifest names does not exist for a reader.
Three rules follow from that, and every crash case below is an application
of them.

1. A manifest is replaced in one atomic step. A reader, or a process started
   after a kill, sees the old manifest or the new one, never a mixture.
2. A hot key is deleted only after a manifest that holds its content has been
   published: a span's hot key after the manifest names a segment with that
   span, a tombstone's hot key after the manifest lists the tombstone.
3. A file is deleted only when no manifest names it.

## What one pass does, and where it can be killed

For each namespace with hot spans a pass does the following. Table compaction
follows the same order with `hot_deletes_pending` per table.

| Step | Killed after this step: what is on disk | What repairs it |
|------|------------------------------------------|-----------------|
| 0. Take the namespace's lock file (local stores). | A lock file with this server's owner id. | It expires after the lease; see below. |
| 1. Write the files of segment N (pack, bloom, stats, text, columns, paths, summary). On a local store each is written under a staged name, `segment-N.<extension>.<token>.staged`, that only this step of this process uses; see [Staged files](#staged-files). | Files of segment N that no manifest names, on a local store under staged names. A kill in the middle of one file leaves a `name#1` staging file. The hot spans are untouched. | The next pass that compacts this namespace writes segment N again. The orphan cleaner deletes the staged files. |
| 2. Publish the manifest: segment N added, its id added to `hot_deletes_pending`, the namespace's hot tombstones added to `deleted`. On a local store the publish first gives the staged files their final names. | Killed inside the publish, before the manifest is replaced: as after step 1, with some or all files of segment N under their final names. Killed after it: the spans are both hot and in segment N. Reads merge the two copies by span id and return each span once. | The next pass begins by deleting the hot copies of every segment listed in `hot_deletes_pending`, in every namespace, and clearing the list. A hot copy is deleted only if it still equals the compacted span, so a span sent again with new content meanwhile stays hot and is compacted later. |
| 3. Delete the hot keys of the spans in segment N. | As after step 2 without the hot copies. | The next pass clears the mark. |
| 4. Delete the hot tombstone keys that the manifest now lists. | The manifest lists the deleted trace ids; the segments still hold those traces; reads hide them because the manifest lists them. | Step 6 of the next pass, in every namespace whose manifest lists deleted traces. |
| 5. Publish the manifest without the mark. | | |
| 6. Rewrite: for every segment that holds a deleted trace, write a replacement segment without it (6a), publish a manifest that names the replacements and no longer lists the deleted ids (6b), delete the replaced files (6c). | Killed in 6a: replacement files that no manifest names. Killed in 6c: replaced files that no manifest names. | 6a: the next pass does the rewrite again; the orphan cleaner deletes what the killed one wrote. 6c: the orphan cleaner. |

A pass used to visit only namespaces with hot spans or hot tombstones. A kill
after step 3 or step 4 in a namespace that then received nothing more was
never finished: the mark stayed, or the deleted traces stayed in their
segments (hidden, but not removed). Every pass now starts by finishing the
pending deletions of every stored namespace and ends by rewriting every stored
namespace whose manifest still lists deleted ids; table compaction ends the
same way for every stored table. The price is one manifest read per stored
namespace, and one listing per namespace plus one manifest read per table, in
every pass.

Because these sweeps visit namespaces the pass has no other work in, one of
them that cannot be worked in must not stop the rest. A namespace (or table)
whose manifest does not parse, or whose marked segment cannot be read, is
named in one line on stderr and left alone for that pass, its hot spans
included; every other namespace is compacted. A namespace that another
compactor's lock file refuses is left alone in the same way, and the pass,
after doing everything else, ends with the lock error, so that
`POST /v1/compact` still answers 503 when a pass was not complete. A failure
while a namespace's own hot spans or tombstones are being compacted ends the
pass at once, as before.

After any kill, the next pass leaves no mark in any manifest and no deleted
trace in any segment. One case takes a pass more: a trace whose spans were
sent again after it was deleted, while its tombstone was still hot. The first
pass moves the tombstone into the manifest and keeps it there because hot
spans of that trace exist; the second compacts those spans, rewrites the
segment without them, and drops the tombstone. Files that no manifest names
are removed by the orphan cleaner once they are older than the grace period.

`POST /v1/compact` runs its pass in a task of its own, so a client that
disconnects does not stop the pass half way.

## Publishing a manifest on a local store

An object store rejects a stale writer with a conditional PUT. A local
filesystem has no such operation, so a local store (`TRACELAKE_STORE=local`)
publishes through a lock file.

### The lock file

Next to each `manifest.json`, in the namespace directory and in each table
directory, is `manifest.lock`:

```json
{"owner":"41233-1795112233445566778","lease_expires_unix_ms":1795112263445}
```

`owner` is the owner id of the one compactor that may write in the directory.
A server's owner id is its process id and start time, so a restarted server is
a new owner. `lease_expires_unix_ms` is when the lock stops being valid unless
its owner moves it forward. The lease length is `TRACELAKE_MANIFEST_LEASE_MS`
(default 30000).

A compactor takes a directory's lock before it writes anything there, not only
before it publishes. What it finds decides:

| Lock file | Result |
|-----------|--------|
| none, or empty | taken |
| names this owner | renewed |
| names another owner, lease not over | refused with `ManifestLocked`, naming the owner and the time left |
| names another owner, lease over | taken over |
| not readable as a lock file | treated as another owner's lock until one lease after the file was last modified, then replaced |

The owner keeps every lock it has taken: it renews the lease at the start and
at the end of each publish and from a thread that runs every sixth of a lease,
for as long as the process lives. So a second compactor in the same directory is refused for as long as
the first one lives, however long that is, and after a kill the lock is free
at most one lease later. Lock files are never deleted.

The lock file is replaced by writing `manifest.lock.tmp` and renaming it, so
it is always whole.

### The advisory lock

Reading the lock file and writing it must be one step, or two processes that
both find an expired lock would both take it. Every such read-then-write, and
the part of every publish that changes names in the directory, happens while
the process holds an exclusive advisory lock of the operating system
(`flock`) on the directory. It is held for milliseconds. The kernel releases
it when the process dies, so a killed process cannot leave it behind.

A process that is stopped and not dead (`SIGSTOP`, a debugger, a frozen
container) keeps its advisory locks. So nothing waits for this lock without a
limit. A compactor that cannot get it within one second gives the directory up
for this pass with `ManifestLocked`, naming "a process that keeps the
directory's advisory lock". The thread that renews leases tries the lock once
and, when it is busy, leaves that directory to its next round: the holder is
either a publish of this process, which writes a fresh lease itself before it
lets go, or another process, and a stopped one must not hold up the renewal of
every other directory.

### Staged files

The lock file says who may work in a directory, but a lease is only a promise
about time. A compactor that stands still for longer than its lease (stopped,
or starved of CPU or disk) can wake up in the middle of a pass after another
compactor has taken the directory over, and both would then write
`segment-00000N.*`. If files were written under those names, the one that woke
up would write over files the other had published: the manifest would name
files with someone else's content, and the spans in them would be lost. (This
was so, and was found by stopping one of two processes.)

So no compaction step writes a file under the name a manifest will call it by.
Each step (one hold of the directory) has a token that no other step of any
process has: the time its process first took a hold, the process id, and a
count. A segment file is written as `<final name>.<token>.staged`. It gets its
final name inside the publish, under the advisory lock and after the check
that the lock file still names this owner. The summary backfill and a table
migration write their files the same way.

What follows:

- A file a manifest names is never written again. The only thing that ever
  creates a final name is a rename inside a publish, to a name the manifest on
  disk does not have, and a segment number that a manifest once named is never
  given out again.
- A compactor that lost its directory changes nothing another one can see.
  What it still writes has names only it uses; its publish is refused before
  it renames anything.
- What a publish names is what its own step wrote. Before taking the advisory
  lock it reads each staged file through and compares size and checksum with
  the manifest entry; a file that is missing or different fails the publish,
  and the manifest on disk stays.

### Publish

A publish first, without any lock, looks at the lock file and stops if it
names another owner. Then it checks and flushes to disk (`fsync`) the
staged file of every file the new manifest names that the current one does
not. These files are complete and nobody else writes them, so the slow part
of a publish keeps nobody waiting. Then, under the advisory lock:

1. Check that the lock file does not name another owner, and renew the lease.
   If it names another owner, that owner took the directory over since this
   step began (possible only after this process stood still for longer than
   its lease), and the publish is refused. It is refused even if the other
   owner's lease has run out in turn: what happened in the directory in
   between is unknown to this step, so it must not publish what it prepared.
   Its next pass starts again from what is on disk.
2. Read `manifest.json` and compare its generation with the one the caller
   read. If they differ, another publish came between: fail with a generation
   conflict.
3. Write the new manifest to `manifest.json.tmp` and flush it.
4. Rename each staged file to its final name, and flush the directory.
5. Rename `manifest.json.tmp` over `manifest.json`, and flush the directory.
6. Write the lock file once more. However long the steps above took, the
   lease is whole when the advisory lock is released, so a compactor that was
   waiting for the lock because the lease had run out meanwhile finds the
   directory taken. (Before this, a publish slower than the lease could lose
   its directory to a second compactor while both were alive.)

A kill before the rename in step 5 leaves the old manifest, a kill after it
the new one. A kill can also leave staged files, `manifest.json.tmp`, and,
from step 4, files under final names that no manifest names. No reader has
seen any of them. The next publish of the same segment number renames its own
files over the last kind, and the orphan cleaner deletes what remains.

### Two compactors in one directory

Only one of them ever publishes. The first to take the lock holds it; the
other is refused at step 0, before it writes a file, every time, until the
first is gone and its lease over. The generation check still applies
underneath: two writers with the same owner id cannot overwrite each other's
publish either.

If the first is stopped for longer than its lease and then runs again, the
second has taken the directory over in between. The first one's files are
under its own staged names and its publish is refused, so it changes nothing
the second one published; the spans it was compacting stay in its hot store.

### What an operator sees

- `POST /v1/compact` answers 503 with a `Retry-After` header and
  `{"error": "manifest is locked by <owner> for another <n> ms"}` while another
  owner's lease runs, and so does a schema change that has to rewrite a table
  (`PUT .../schema` with a changed field type). Background compaction logs one line per interval and
  tries again. Ingest, reads, deletes and retention do not publish manifests
  and are not affected.
- A server restarted after a kill is a new owner and waits for the killed
  server's lease: up to `TRACELAKE_MANIFEST_LEASE_MS` during which compaction
  answers 503. Its start-up work (summary backfill, orphan cleaner) waits for
  the same lease and logs one line when the wait begins. The same holds after
  a clean stop: a server does not give its lock files back when it exits.
- If a second server is started on a data directory while the first still
  runs, SlateDB lets only the newer one write to the hot store: the first
  one's ingest answers 500 and it can no longer finish a compaction. When the
  first server learns this (at its next write, or when SlateDB next reads its
  own manifest) it stops renewing its manifest locks, says so in one line on
  stderr, and does not compact again. Its locks run out within one lease, and
  from then on the second server compacts; until then its compaction answers
  503. The first server still answers reads and should be stopped.
- Deleting a lock file by hand is safe only when no process that could own it
  is alive.

### Limits

- The lease must be well above the longest pause the machine can impose on
  the server (scheduling under load, a slow `fsync`): a renewal that comes
  later than the lease's end lets a second compactor take the directory over
  while the first is alive. The first then loses the work of the pass it was
  in, and nothing else. The default of 30 s is far above such pauses; leases
  of a few hundred milliseconds are for tests, and on a loaded machine they
  do lose directories this way.
- The lease is compared with the wall clock of one machine. Clocks of several
  machines are not handled. A clock set back keeps a dead owner's lock for
  that much longer. A clock set forward by more than the lease ends every
  lease at once: a second compactor can then take over a directory whose
  owner is alive. The owner's next publish there is refused and nothing is
  written over, but for that moment "only one of them ever publishes" does
  not hold.
- A process that is stopped (not killed) inside a publish keeps the
  directory's advisory lock. Until it runs again or is killed, no other
  process can compact that directory: each attempt waits one second and is
  refused, and compaction there answers 503. Nothing is lost or written over
  meanwhile; the spans wait in the hot store.
- The directory must be on a filesystem with `flock` on directories: a local
  disk, not NFS.
- A `Compactor` built without `with_local_manifests` on a local filesystem
  (the benchmark tool does this) publishes with a plain write and takes no
  part in any of this.
- One thread renews the leases, walking every directory the server holds once
  per sixth of a lease. With very many directories one round can take longer
  than the lease; a second compactor may then take a directory over while the
  first still lives. The first one's next publish there is refused and it
  starts that namespace again on a later pass, so there is still never a
  double publish, and no published file is written over.
- A `POST /v1/compact` whose client gave up still runs its pass. A client that
  sends the request in a loop with a short timeout queues one full pass per
  request behind the compaction gate.
- A schema change that alters a field type rewrites the table inside the
  request and writes the schema file after the rewrite is published. A kill
  between the two leaves segments of the new type under the old registered
  schema until the same `PUT .../schema` is sent again. The schema write is a
  conditional update of the version read before migration, so a concurrent
  schema update is rejected rather than overwritten; the caller must resolve
  this conflict against the registered schema.

## Object stores

On S3, GCS and the in-memory test store a publish is a conditional PUT
against the manifest version that was read, and a stale writer is rejected.
There is no lock file, and the orphan cleaner does not run. The supported
topology remains one compactor per namespace, which avoids duplicate uploads
and orphaned objects.

Every compaction attempt also has its own token. A segment file is uploaded as
`<segment number>.<extension>.<token>` and that unique, permanent name is what
the manifest names. There is no staged rename or copy after upload. If two
compactors choose the same segment number, their objects have different paths;
the conditional manifest PUT selects one and the other's objects are never
published. In particular, a rejected writer cannot overwrite bytes the
published manifest names. The InMemory regression test
`stale_object_store_writer_cannot_overwrite_published_segment_files` completes
the stale writer only after the first publish and verifies every published
object byte-for-byte afterwards. Objects left by rejected or interrupted
attempts are not cleaned by the local-store orphan cleaner.

## The orphan cleaner

The cleaner deletes files under `segments/` of a local store that no manifest
names: the leftovers listed in the table above. It runs in the background when
the server starts, and after every compaction pass, whether the pass succeeded
or failed, under the same gate as compaction.

A file is deleted only if all of this holds:

- It is in a namespace directory or a table directory, and its name is
  `segment-<digits>.<extension>` with a known segment file extension, such a
  name followed by `.<token>.staged` (a staged file), either of the two
  followed by `#<digits>` (an unfinished upload), `manifest.json#<digits>`,
  `manifest.json.tmp` or `manifest.lock.tmp`. `manifest.json`,
  `manifest.lock`, schema files and every name not in this list are never
  touched. Symbolic links are not followed.
- The cleaner holds the directory's lock file as this server, and the
  directory's in-process mutex, so no compaction, migration or backfill is
  between writing a file and publishing it, here or in another process. A
  directory locked by another owner is skipped and tried again later.
- Under the directory's advisory lock, the manifest read at that moment does
  not name the file. A manifest that cannot be read protects its whole
  directory: nothing is deleted there, and the run reports it.
- The file was last modified longer ago than `TRACELAKE_ORPHAN_GRACE_MS`
  (default 900000, 15 minutes), or it is a staged file.

A staged file needs no grace period. Only a compaction step writes such a
name; while the cleaner holds the directory no step of this process is at
work, and a step of any other process has lost the directory and cannot
publish. And a staged file is never the only copy of anything: a publish that
does not find its staged file fails before it replaces the manifest, and hot
keys are deleted only after a publish succeeded. Without this rule a server
that is killed in every pass would leave one more copy of the segment it was
writing each time, for a quarter of an hour.

A directory without a `manifest.json` is the state a first pass leaves when it
is killed before its first publish, and such a pass can only have written
files of segment number 1. So there the cleaner deletes temporary files and
files of segment 1, and nothing else: if the directory holds a segment file of
any other number, its manifest was lost some other way, the segment files may
be the only copy of the data, and the cleaner touches nothing in it and
reports the directory on every run.

The lock and the manifest check are what make the deletion safe; the grace
period is a second line of defence against a writer that takes no part in the
locking. A run that deleted something logs one line with the count and up to
three file names.

The cleaner takes a directory's lock only when it has found a file to delete
there, so a server does not claim directories it never writes to.

## Reads beside a pass

A read merges the hot store with the segments a manifest names. A pass changes
both while reads run, and no lock is held between them. Every read path
(`get_trace`, the span payload, both searches, the aggregations, the schema
values and the record reads; `TraceLakeReader::read_beside_compaction` in
`tracelake-query`) follows one protocol instead.

1. Read the hot store first: spans (or records) and tombstones, on a writer
   from one snapshot of its hot mirror. Then read the manifest. Then read the
   segment files the manifest names.
2. If compaction took keys out of the hot store between the hot read and the
   manifest read, read both again.
3. If a segment file the manifest names is gone, start over.

Why this order: a pass publishes a segment before it deletes the hot spans in
it (steps 2 and 3 above), so a read that finds a hot span gone finds its
segment in the manifest it reads afterwards. With the manifest read first, a
pass between the two reads left the span in neither, and a fetch answered 404
or showed an older version for a moment. Where a span is in both, the merge
keeps one copy: the hot one, else the one in the later segment of the
manifest. The same holds for tombstones: the manifest lists one before its hot
key is deleted (steps 2 and 4), and drops it only in the publish that removes
the trace from every segment (6b).

Rule 2 covers what the order cannot: a `DELETE` followed by a whole pass
between the hot read and the manifest read, which would pair the hot spans
from before the delete with segments from after the rewrite. The hot store
counts the writes by which compaction removes keys
(`TraceLakeDb::compaction_epoch`); a read compares the count before and after
its two reads. Once the pair is consistent nothing later can spoil it, because
segment files never change. The two reads are made at most five times; what
the fifth time returns is used without the comparison, and the order of the
reads alone still keeps it right against any one pass.

Rule 3 covers the rewrite, which deletes the files it replaced right after its
publish (6c): a read holding the older manifest would get "not found". The
next attempt reads the newer manifest, and because a segment number is never
used twice it cannot meet the missing file again. If the same file is missing
twice in a row, the manifest itself names a file that does not exist, and the
read fails with that error. A read that finds another file gone at each of
five attempts gives up (`QueryError::Overtaken`): the server answers 503 with
an error that ends in "try again", and the same request succeeds a moment
later.

An OTLP export reads the stored copies of its spans, by this protocol, only
to leave out the spans that are stored already. If that read fails in the
segment store (a file is damaged or missing, or the read was overtaken five
times), the export does not fail: the server logs one line and writes the
whole batch, as `POST /v1/spans` would, and reads still return each span
once. A failure of the hot store, which could not take the write either,
still fails the export. See [otlp.md](otlp.md).

What a search keeps between requests (segment tables, the layer index, merged
tables of traces that live in several segments) is keyed by what it was built
from. Whether a trace is deleted is not part of any key and is decided anew by
each search: a tombstone that moves from the hot store into the manifest can
leave every key as it was before the delete.

### Limits

- A read-only server sees the hot store some time after the writer and has
  no count of what compaction took out of it, so rule 2 does nothing there.
  After the writer deletes a trace and compacts it away, a read-only server
  can show the trace's stale hot spans until its view of the hot store is
  refreshed.
- The 503 of a read that was overtaken five times has no `Retry-After`
  header.
- On a writer, a fetch takes one snapshot of the namespace's hot mirror: all
  its hot traces and the ids of all its hot tombstones. An OTLP export
  fetches the stored copies of its traces, so it pays this too. The cost
  grows with the namespace and not with the traces asked for. It was
  estimated with a small model of the same steps in an optimised build, not
  measured on a server: a fraction of a millisecond per snapshot at 10,000
  hot traces, a few milliseconds when there are 10,000 hot tombstones as
  well (after a retention run), and tens of milliseconds at 100,000 hot
  traces. Reading only the traces asked for would make the cost independent
  of the namespace; this was left as it is.

## Segment numbers

A segment number is given to one segment only. The manifest keeps the highest
number any published generation has named (`highest_segment_number`), every
publish raises it to cover the segments it names, and the next segment gets a
number above it. So when a rewrite removes or replaces the newest segment, the
next segment does not get the removed one's id and file paths. Readers cache
a segment's files by path, and before this rule a search could answer from
the cached files of a removed segment under a new segment's name.

One reuse remains, on purpose: a pass killed before its publish, or inside
it, leaves files of a number that no manifest ever named. No reader has seen
those files, and the next pass uses the same number again. On a local store
its files replace, by the renames of its publish, any that a killed publish
left under final names. On an object store the next attempt uses a fresh token
in every final path instead of overwriting the previous attempt's objects.

## The hot store

The hot store is SlateDB. A write is acknowledged after SlateDB reports it
durable. Three things were added for crashes and damage; the code is in
`tracelake-ingest` (`db.rs`, `quarantine.rs`) and
`tracelake-compact/src/retention.rs`.

### Entries that cannot be read

When a writer opens the hot store it reads every span and trace tombstone
once. An entry it cannot read does not stop the start any more: a span value
that does not decode, a span stored under a key that is not its own, a span
for which no search row can be built, or a key under the tombstone prefix
that is no tombstone key. All such entries are moved aside in one SlateDB
batch: each is written, value unchanged, under
`v1/q/<time of the move in ms, 20 digits>/<original key>`, its original key
is deleted, and the namespace's span count is corrected to the spans that
can be read. The batch is durable before the store accepts a request, so
every later read, delete, retention run and compaction sees only readable
entries. Nothing is destroyed: `TraceLakeDb::quarantined` lists what was
moved, and the start logs how many entries are in quarantine.

A read-only server moves nothing; it passes such entries over and names up
to 20 of their keys on stderr. A hot store that cannot be read at all, or a
quarantine batch that cannot be written, still fails the start. Record
values that cannot be read are not covered: they still fail record
compaction and reads of their table.

### Retention

`POST /v1/retention` deletes every trace of a namespace whose latest span,
hot or compacted, starts before the cutoff. The server reads the manifest
and every segment's summary, then, in one SlateDB batch, removes the hot
spans of each expired trace and writes one tombstone per trace. After a kill
either all of that call's deletions are stored or none. The tombstones hide
the compacted copies in every read at once, and the next pass rewrites the
segments (step 6 above), which is the rewrite the
`retention_rewrite_midway` failpoint interrupts. The request holds the
compaction gate from the segment read to the hot write, so that no pass
moves spans from the hot store into a segment between the two.

### Requests whose client gave up

The server drops a request's handler when its client disconnects. A hot
store write that was dropped between the SlateDB batch and the update of the
in-memory mirror was stored but not readable until the next restart, when
the mirror is rebuilt. Once prepared, a write now runs in a task of its own
(batch, mirror, release of the write gate), and the request only waits for
it. `POST /v1/compact` runs its pass the same way.

## Failpoints

A build with the cargo feature `failpoints` (`tracelake-compact`, forwarded by
`tracelake-server`) contains four crash points for the chaos tests. Without
the feature they are empty functions. A server built with them says so in one
line on stderr when it starts; `cargo build --workspace` builds them in,
because the chaos crate asks for the feature, and
`cargo build -p tracelake-server` does not. `TRACELAKE_FAILPOINT=<name>` or
`<name>:<n>` makes the process kill itself with `kill -9` the n-th time
(first when n is left out) it reaches the point.

| Name | Where | What the kill interrupts |
|------|-------|--------------------------|
| `after_segment_create` | Every file of a segment is written (on a local store under its staged name) and no manifest names it yet: a new span or record segment, or a replacement segment of a rewrite. | Steps 1 to 2, and 6a to 6b. |
| `after_manifest_publish` | Directly after any publish: a new segment (step 2), a cleared mark (step 5), tombstones, a rewrite (6b), a summary backfill, a table migration. | Whatever follows that publish. |
| `before_hot_key_delete` | Before the hot span keys of a published segment are deleted (step 3, and when a later pass finishes an interrupted deletion), before hot tombstone keys are deleted (step 4), and before record keys are deleted. | Steps 2 to 3 and 3 to 4. |
| `retention_rewrite_midway` | In a rewrite: after each replacement segment is written, before the publish; and after each replaced file is deleted, after the publish. | Step 6a and step 6c. |

## Power failure

A kill leaves the operating system running, so everything a process wrote is
still there afterwards. That case is what the tests cover. A power failure can
also lose data that was written but not yet flushed to disk. For that case the
publish flushes the new segment files, then the manifest's content, then the
directory after the files got their names, then the directory again after the
manifest got its name, in this order, so that a manifest never reaches the
disk before the files it names. The hot store's behaviour in a power failure is SlateDB's and
the object store's, and was not tested here.

## Tests

- `manifest_lock.rs`: every lock state, renewal beyond the lease, takeover
  after the owner is gone, stale generations, a publish refused after a
  takeover whether or not the other's lease still runs, a publish that names
  only what its own step staged with the recorded content, a publish slower
  than the lease, an advisory lock that is kept (a bounded wait for a hold
  and a publish, none for a renewal), threads racing for a free or expired
  lock, owners hammering one directory, an owner that retires.
- `compactor.rs` and `record_compactor.rs`: two compactors on one temporary
  directory, of which only one ever publishes; a compactor stopped past its
  lease, before or after its first file, while another takes over and
  publishes, or takes over and dies; each interrupted state of the table
  above, a kill inside a publish among them, set up by hand and repaired by
  the next pass.
- `orphan_cleaner.rs`: what is deleted and what is never touched.
- `tracelake-query/tests/reads_beside_compaction.rs`: every read path with a
  pass (publish, rewrite, or a delete and a pass) let in at every read of
  the segment store; reads overtaken at every one of their attempts, which a
  read path that looked at the manifest before the hot store does not pass;
  a pass right after the manifest read; a trace tombstone and a record
  tombstone that have moved into the manifest.
- `tracelake-query` unit tests: the protocol itself in `trace_fetch.rs` (the
  second pair of reads, its bound, the new start after a missing file, the
  same file missing twice, the give-up), the merged-trace cache across a
  delete in `trace_search/merged.rs`, and which copy of a span aggregation
  counts in `aggregate.rs`.
- `tracelake-server/tests/otlp.rs`: an export is stored whole when the stored
  copies cannot be read.
- Each protection of the read protocol was switched off in turn, and a test
  fails for each. The one exception: on a read-only handle the spans are
  scanned before the tombstones, and no test covers that order.
- `tracelake-server/tests/unreadable_spans.rs`, `retention.rs`,
  `abandoned_requests.rs`: a damaged hot store, retention over hot and
  compacted traces, and writes whose client gave up.
- `tracelake-chaos` ([chaos.md](chaos.md)): a real server process, written to
  over HTTP, killed and restarted, and compared with the harness's own record
  of what was acknowledged. Its parts: `kill -9` at one to three random
  moments of a random plan of writes, compactions, deletes and retention; the
  server killing itself at each of the four crash points above; two compactor
  processes in one directory, with both alive, with the publisher killed, and
  with the publisher stopped past its lease and woken; files no manifest
  names, left by a crash point and planted, against the orphan cleaner;
  unreadable hot spans planted while the server is down. After every death,
  while the server is still down, every manifest on disk is read and every
  file it names is checked for size and checksum.
- `tracelake-compact/scripts/lock_stress.py` with the worker
  `tracelake-compact/examples/lock_stress.rs`: a check to run by hand, not
  part of `cargo test`. Several processes with different owner ids compact
  into one directory while a controller kills them (`kill -9`), stops them
  for longer than the lease (`SIGSTOP`) and restarts them, an inotify
  watcher counts every rename onto `manifest.json` and `manifest.lock`, and
  a reader checks every manifest it sees and every file it names. It reports
  a publisher change within a lease, a generation that is not one rename, a
  named file with other bytes, and a file left unnamed after the grace
  period. Its `repro-overwrite`, `repro-stale-publish` and
  `repro-kill-in-publish` commands set up the three cases that staged files
  exist for. `tracelake-compact/scripts/two_servers.py` starts two real
  servers on one data directory and shows the refusals, the takeover after a
  kill, and a fenced server giving up its locks.

      cargo build -p tracelake-compact --example lock_stress
      LOCK_STRESS_BIN=target/debug/examples/lock_stress \
        python3 tracelake-compact/scripts/lock_stress.py run /tmp/lock-round \
        --workers 4 --lease-ms 300 --duration 120 --stop-prob 0.35

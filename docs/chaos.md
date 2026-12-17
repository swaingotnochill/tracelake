# Chaos tests

`tracelake-chaos` checks the one promise a database has to keep: what it
acknowledged is still there, unchanged, after a crash, and what it deleted
stays deleted. It runs a real server process, writes to it over HTTP, kills
it with `kill -9`, restarts it on the same data directory, and compares
everything the server then returns with its own record of what the server
acknowledged.

```
cargo run -p tracelake-chaos -- --runs 1000 --seed 42
```

runs the whole acceptance set and writes `chaos/report.md` and
`chaos/report.json`. The exit status is 0 when every planned run was done and
passed, and 1 otherwise.

## The acceptance set

| Part | Runs by default | What it does |
|------|----------------:|--------------|
| `regressions` | every seed in `tracelake-chaos/regressions.json` | Re-runs the seeds that found a bug before, first |
| `random` | `--runs` (1000) | A seeded plan of writes, compactions, deletes and retention; `kill -9` at one to three seeded moments |
| `failpoints` | `--failpoint-runs` (50) at each of the four crash points | The server kills itself at a named point inside compaction |
| `compactors` | `--compactor-runs` (9) | Two compactor processes in one directory: only one may ever publish; a killed or stalled publisher is taken over from safely |
| `orphans` | `--orphan-runs` (5) | Unreferenced files under `segments/` are removed after the grace period, nothing else is |

`--only random,failpoints` runs a selection; `--failpoint NAME` limits the
failpoints part to one crash point; `--jobs N` sets how many runs go on at
once (two for every processor by default, at most 16). `--help` lists every
option.

A sixth part, `--only selftest`, is not in the acceptance set: it checks the
harness itself (see [The self-test](#the-self-test)).

## How long it takes

The default command does about 1220 runs: the regression seeds, 1000 random
runs, 200 crash-point runs, 9 two-compactor checks and 5 orphan checks. A run
costs about six seconds of processor time with the default, unoptimised
build (a compaction pass with data costs half a second to a second, an
aggregation a fifth of a second), and about half of a run's time is waiting.
The harness therefore starts two runs per processor. On a 4-core machine
that was busy with other builds at the same time, batches of 270 to 420 runs
took 2 seconds per run at a load of about 20 and up to 6 seconds per run at a
load of 50, which makes 40 minutes to two hours for the whole set; on an idle
machine of that size the processor time alone comes to about half an hour.
The runs do not depend on how fast the machine is: every wait is for an
event or has a generous limit.

## What one run does

A run belongs to one seed. From the seed the harness builds a **plan** before
it starts anything: the server's settings, one or two namespaces, 14 to 40
steps, and where the server will die. The steps are:

- **write**: a batch of spans through `POST /v1/spans`, or through
  `POST /otlp/v1/traces` as protobuf or OTLP/JSON, gzipped or not. Traces
  have 1 to 60 spans and arrive in several batches, through both routes
  mixed.
- **late write**: more spans for a trace that was complete, often after it
  was compacted. Half of them start late enough to move the trace past a
  retention cutoff.
- **re-send**: spans sent before, sent again unchanged. This must change
  nothing.
- **update**: a new version of a stored span, with the same ids and start
  time and other content, status and model among it. The newest
  acknowledged version must be returned, and counted under its status.
- **compact**: `POST /v1/compact`, either awaited or left in flight while
  the next steps run.
- **delete**: `DELETE` of one trace.
- **retention**: `POST /v1/retention` with a cutoff between the traces'
  start times, so that some traces expire and some do not.
- **verification**: every check below, against the running server.

The server is the harness binary itself in a hidden serve mode, which calls
`tracelake_server::serve::serve_from_env`; it is a separate process with its
own data directory and port, configured only through environment variables,
and its output goes to `server.log` in the run's work directory.

### Deaths

In a **random** run the plan names one to three steps and, for each, when
the kill comes. A compaction that has something to compact is nine times as
likely to be chosen as any other step, so that about a third of these kills
fall into a pass that is writing segments, publishing a manifest, deleting
hot keys or rewriting segments after a delete. The harness sends the step's request, waits, and sends
SIGKILL, whether or not the answer has arrived. For four kills in five the
moment is a point in the time such a step takes: the plan holds a number
between 0 and 1.3, and the harness multiplies it with the median time the
steps of that kind (writes, deletes, retention runs, compactions,
verifications) have taken in this run so far. For a compaction the number
is uniform between 0 and 1.1, so these kills are spread evenly over the pass
(every kill of a compaction is placed this way; until a pass has been timed
in the run, half a second stands in for its time). A write, a delete
or a retention run takes effect in one step shortly before its answer (the
hot store makes the batch durable, then the server answers), so half of
their kills are drawn between 0.8 and 1.1, close around the end of the
request, where a kill can fall between the two; the rest lie before and
after. The fifth kill keeps a fixed delay
whose order of magnitude is uniform (a kill 20 microseconds after sending is
as likely as one 200 milliseconds after), which covers the moments before
the server has read the request; so does a kill for whose kind of step
nothing has been timed yet. A kill on a verification step meets a server
that is only being read from. About one recovery in seven kills the server a
second time while it is starting up. The report's summary has a table of
where the kills landed, and says how many of them cut a compaction pass off
at work, the server's background passes included: the harness sees that on
the disk while the server is down. Expect few kills in the row "in flight, and found to
have taken effect": a write takes effect in the instant before its answer,
so nearly every kill of a write either comes before that instant (the write
had no effect, which is right: it was never acknowledged) or after the
answer (the write must be there).

In a **failpoints** run the server is started with
`TRACELAKE_FAILPOINT=<name>:<n>` and kills itself the n-th time it reaches
that point. The plan ends with three rounds of "write, compact, write,
compact, delete or expire a trace, compact", which reach each of the four
points several times, so the point is reached whatever the random steps
before did. The run only counts when the server's log has the line
`failpoint <name> reached` and the process was ended by SIGKILL; a run whose
server never got there fails as a defect of the plan. The four points:

| Name | Where the server dies |
|------|-----------------------|
| `after_segment_create` | Every file of a segment is written, under its staged name; no manifest names it |
| `after_manifest_publish` | A manifest was just published (any publish) |
| `before_hot_key_delete` | The hot copies of published spans, or hot tombstones a manifest holds, are about to be deleted |
| `retention_rewrite_midway` | Inside the rewrite that removes deleted traces from segments: after a replacement segment is written, and after each old file is removed |

One name stands for two or three places in the code, and the arrival number
`n` is drawn from five to ten values, so it takes a number of runs to have
been at every place at every kind of moment. The default of 50 runs per
crash point is what the acceptance needs; a handful of runs per point (a
demonstration, a quick check) can miss a window that 50 runs find.

### Quiet ends

Half of the crash-point plans and about one random plan in six (a quarter
are drawn, and those whose last kill lies in the second half of the plan are
taken) end quietly:
after the plan's last death (the crash point, or the last planned kill) no
step writes, deletes or compacts any more, and a request the death cut off is
not sent again. Only verifications follow, and then the final settling. In
such a run, whatever the death left half done (a rewrite of segments after a
delete, hot copies not yet removed, a segment without a manifest) has to be
finished by the server's recovery alone. In the other runs the next ordinary
write to the same namespace would finish it on the way, and a server whose
recovery does nothing would pass. A run only goes quiet when something
acknowledged is live at that moment; if deletes have emptied the store, or
the only writes were cut off, it carries on as planned, since a quiet end
would leave it nothing to compare. `--print-plan` shows `"quiet_end": true`
for such a plan.

### Abandoned requests

A random plan also names up to two requests that the harness gives up on: it
sends the request and closes the connection after a seeded delay, as a
client does whose own timeout fired, while the server keeps running. Such a
request is in doubt in the same way as one cut off by a kill, and is settled
in the same way half a second later (see below). Its outcome is then fixed:
a span that was not stored must not appear after a later restart.

### After a death

First, with the server still down, the harness reads every manifest on disk
and every file it names (invariant d below): what lies there is what the
restart will find, and no later compaction pass has had a chance to replace
it. A manifest that does not parse, or that names a file which is missing
or damaged, fails the run here, as a manifest failure.

Then the harness restarts the server on the same data directory (without the
crash point) and waits until it answers a trace fetch. A server that exits,
answers 500, or stays silent for 60 seconds did not come back: the run fails
with the end of the server log.

Then it settles the **request in doubt**. A write is *recognised* once the
server answered 200 for it (and, for OTLP, reported no rejected span). The
one request that was in flight when the server died is neither: the server
may have stored it or not. The harness reads every trace that request
touched, twice, 300 ms apart, and adopts what it finds (two reads that
differ, with no write between them, fail the run):

- a span of the batch is either stored exactly as sent or not stored (for an
  update: the new version or the old one);
- a delete took effect entirely or not at all;
- a retention run, which is one atomic write, took all of its traces or
  none.

What was found is from then on as binding as an acknowledgement: a span found
stored must stay, a span found absent must stay absent. Half of the time the
harness then sends the request again, as a retrying client would, and its
effect becomes recognised.

Then every check runs. After the last step the harness repeats
`POST /v1/compact` until two passes in a row compact nothing, and checks
everything once more, with the checks that only hold for a settled store.

## What is checked

After every restart, at every verification step, and at the end (invariant
d also before every restart, while the server is down, and once more when a
run stops because the server did not come back or answered with an error, so
that a broken manifest is reported as such and not only as a server that
does not answer):

| | Invariant | How |
|---|-----------|-----|
| a | Every recognised span can be retrieved and is identical; nothing else is returned | `GET /v1/traces/...` of every live trace, compared span by span as typed values; ids that were never stored must answer 404 |
| b | No duplicates | No span id twice in a fetched trace; no trace twice in a search paged to its end; no group twice in an aggregation, and no aggregation that counts more spans of a trace, or in total, than are stored |
| c | Deleted stays deleted | Every trace removed by an acknowledged `DELETE` or retention run answers 404, is not listed by search, and is not counted by aggregation, at every later check |
| d | Manifests and their files | Every `segments/<tenant>/<namespace>/manifest.json` is read from disk: it parses, belongs to its directory, has unique segment ids and consistent counts, its generation never goes down, and every file it names exists with the recorded size and CRC-32. Trace packs and summaries are decoded as well |
| e | Counts | Search lists exactly the live traces, each with the right span count and status, and the right total on every page; `POST /v1/spans/aggregate` counts every live span once, per trace id, per status, and in total (one request grouped by trace id and status together in a check during the run; three separate requests in the final check); `GET /v1/namespaces` never reports fewer spans than are live |

and further:

- **Availability**: no answer with a 5xx status other than a temporary 503,
  which is retried for a bounded time; no request without an answer while
  the server process is alive. A 503 is expected while the hot store is
  loading and while a killed server's manifest lease is running out. A read
  may be answered 503 when compaction overtook it several times in a row,
  which should practically never happen, and a retention run is not meant
  to be refused at all; the report counts the retried 503s by kind of
  request and points out any to a read or a retention run.
- **Retention**: a retention run answers with exactly the number of live
  traces whose latest span starts before the cutoff, and those are gone.
- **Unreadable spans**: a planted unreadable value is in the quarantine at
  the end of the run, unchanged.
- **Settled** (final check only): no manifest lists a pending hot deletion,
  no manifest still carries a tombstone, no trace pack still stores a deleted
  trace, no segment file or manifest temporary file older than the grace
  period is left that no manifest names, and no staged file of any age. `GET /v1/namespaces` reports
  exactly the live span count, unless the run wrote a span id twice (the
  cases "List namespaces" in [the API reference](api.md) documents as
  counted twice).

A check that finds a difference through the API is repeated after 300 ms.
The report says for each difference whether it was still there. Both fail the
run: a state that a read could see for a moment is a bug too.

Each expected span is generated by the harness in the form the server must
return. For OTLP the harness derives the export request from that expected
span, inside a documented subset of [the mapping](otlp.md) (ids, times, kind,
status and message, `gen_ai.operation.name`, model, provider, token counts,
message payloads, `tracelake.cost_usd`, `tracelake.tags`,
`tracelake.score.*`, plain attributes, resource attributes, scope); it does
not call the server's mapping code, so the comparison is between two
independent implementations. A test posts such requests in all four
encodings and compares what comes back.

### Unreadable hot spans

In one recovery in five of the random runs the harness plants two span
values that do not decode while the server is down, through the test hook
`TraceLakeDb::put_unreadable_span_for_test` in a child process of its own:
one under a new span id inside a live trace, one in a trace of its own. The
server must start all the same, every invariant above must still hold (the
live trace shows exactly its readable spans; the other trace answers 404 and
is neither listed nor counted), and at the end of the run, with the server
stopped, both values must be in the hot store's quarantine, byte for byte.
Sometimes the server is also killed while it is moving them there.

## Two compactors

Each `compactors` run starts two processes (the harness binary in a hidden
compactor mode), each with its own hot store and owner id, on the same
segments directory and namespace. Both write spans and compact in a loop,
starting at the same moment, while the harness reads `manifest.json` and
`manifest.lock` every two milliseconds. The run passes when exactly one
process ever published, every manifest and lock file seen named that owner,
the other was refused every time with the lock error and left no file, the
final manifest passes invariant d, and every span the winner reported as
compacted is in a segment, identical. These runs, a third of all, use a
lease of two or three seconds and last four, so the owner keeps the
directory only by renewing its lease, and a stall of a loaded machine does
not cost it the lease.

In another third the lease is short (150 ms to 1 s) and the harness kills
the publisher: the other process must take the directory over once the dead
owner's lease has run out. In the last third the publisher is not killed
but stopped (SIGSTOP) until the other process has taken the directory over
and published, and then let go on (SIGCONT). It wakes up, usually in the
middle of a compaction pass, as a process that has lost its directory
without knowing: its publish must be refused, and at the end every span
either process reported as compacted must be in a segment, identical, with
the manifest and its files intact. One case is different by design: a
process stopped inside a publish keeps the directory's advisory lock, so
nobody can take the directory over until it goes on. The other process is
then refused because of that lock (the refusal says so), the harness does
not ask for a take-over, and everything else is checked as before.

In these two kinds of run the harness does not ask that only one process
publishes while both live: with a lease that short, an owner that a loaded
machine keeps from renewing in time loses the directory, which is the lease
doing its work. It asks instead that the lock file never names a new owner
while the lease of the old one, as last read, is still running.

## Orphans

A compaction writes the files of a segment under staged names
(`segment-N.ext.<token>.staged`) and gives them their final names inside
the publish. Each `orphans` run arms `after_segment_create` so that a server
dies with the staged files of a segment written and no manifest naming them.
A manifest exists by then: the crash point is armed for its second arrival,
after a first compaction has published. (In a directory without
`manifest.json` the cleaner deletes only temporary files, staged files and
files of segment 1, so a check armed for the first arrival would ask for
more than the cleaner does.) While the server is down the harness plants
more: old segment files, old
unfinished uploads (`segment-N.ext#digits`, also of a staged file), old
`manifest.json.tmp` and `manifest.lock.tmp`, one fresh segment file, one
fresh staged file, and three files with names the cleaner must not know
(`notes.txt`, `segment-000999.backup`, and
`segment-000999.tracepack.COPY.staged`, whose token is not one a compaction
writes). After the restart the old unreferenced files and every staged file
must disappear, the staged ones at once whatever their age, because nothing
but a compaction that holds the directory writes such a name. The fresh
segment file, younger than the grace period, stays; once the grace period
has passed and a compaction pass has run, it must be gone too. The unknown
files are never touched, every file a manifest names stays intact, and every
acknowledged span can be fetched throughout.

## Seeds and reproduction

`--seed S` is the seed of the whole command (a random one is chosen and
printed when it is left out). Each run has its own seed, derived from S, the
part, and the run's number, so asking for more runs never changes the earlier
ones. The report shows every run's seed, and for a failed run the command
that runs it again:

```
cargo run -p tracelake-chaos -- --only random --run-seed 0x9501b2cd16b96ad8
cargo run -p tracelake-chaos -- --only failpoints --failpoint after_manifest_publish --run-seed 0x492b5dab5e5ee041
```

That command rebuilds exactly the same plan (a test asserts it byte for
byte); `--print-plan` prints it as JSON. It writes its report to
`chaos/replay/`, so it never overwrites the full report.

What a seed does not pin down is the instant inside the server at which a
`kill -9` lands. The step and the delay are fixed; where the server is after
that delay depends on the machine. A random run that failed once usually
fails again within a few tries, not necessarily on the first. Crash-point
runs with background compaction off do not have this slack.

## The report

`chaos/report.json` holds everything; `chaos/report.md` is the same for
reading: a summary table per part and crash point, every failed run with its
seed, crash point, what was killed when, each broken invariant (namespace,
trace, span, expected against found), the reproduction command, and where
its work directory and server log were kept; the section "Seeds that failed
before and pass now"; and a table of all runs. Both files are rewritten as
the runs finish, so an interrupted harness leaves the report of what it did,
marked as not finished.

The result is **PASS** only when the command finished, did every run it had
planned, and every run passed. A failed run makes it **FAIL**. A command
that ends with runs missing is **INCOMPLETE**, which is not a pass: the
report says how many of the planned runs were done. A run in which the
harness itself fails (a panic) is a failed run with its reproduction
command and its work directory, which is kept with the run's timeline up to
that point, and the runs after it still take place. The exit status is 0 for
PASS only. The summary also says whether any run passed without comparing a
single span, which is right for a self-test run whose damage is found on
disk before the first check and for no other.

The work directory of a failed run is kept (`data/`, `server.log`,
`plan.json`, and `events.log`, the harness's own timeline of the run); every
other one is removed. `--work-dir` says where they live, `--keep-work` keeps
all of them.

### Seeds that failed before

When a seed finds a bug and the bug is fixed, add it to
`tracelake-chaos/regressions.json`:

```json
[
  {
    "part": "random",
    "seed": "0x9501b2cd16b96ad8",
    "failpoint": null,
    "found": "search listed deleted traces after a segment id was reused",
    "fixed_by": "abc1234",
    "plan": "0x1c5e0f2a9b7d4e63",
    "plan_version": 3
  }
]
```

`plan` is the plan fingerprint the report shows for the failed run. A seed
only stands for the run that failed as long as the plan generator gives it
the same plan, so a test compares each recorded fingerprint with the plan
the seed gives and fails when a change to the generator has turned a
recorded seed into another run. A two-compactor check has no plan; for such
an entry `plan` holds the run's first note, which says what the check does
("lease 150 ms, publisher stopped for longer than its lease and woken").

`plan_version` is the version of the generator of random plans the seed
failed under; an entry without it is of version 1. Version 1 chose the
killed steps evenly and drew every kill as a fixed delay; version 2 placed
most kills within the time of their step; version 3, today's, also sends
more of them into compactions (see [Deaths](#deaths)). A recorded seed is
always replayed with its own version, so the entries of version 1 are still
the runs that failed.

Every command re-runs these first and lists them in the report with their
result now. `--only regressions --run-seed SEED` runs one of them alone, as
recorded.

The file holds ten seeds today. Each was run several times against a server
(for the last row: compactor processes) built from the commit before its
fix, where it failed, and against the fixed code, where it passes:

| Seed | What it found | Fixed by | Before the fix | After |
|------|---------------|----------|----------------|-------|
| `0xa3e075326b7fb413`, `0x541b9bcd40f142f6` | A segment number was reused after deletes emptied the newest segment, and search kept serving the removed segment's traces until a restart | `289ca08` | failed 4 of 4 runs each | passed 4 of 4 |
| `0x13301fd835d5a62e` | A write whose client gave up mid-request was stored but not readable until the next restart | `9ed1693` | failed 6 of 6 | passed 4 of 4 |
| `0x9a3f6c3c303e1b10`, `0x9501b2cd16b96ad8` | Aggregation by status counted the old version of an updated span | `fb6dac9` | failed 4 of 4 each | passed 4 of 4 |
| `0x7510434eda574933`, `0x326460d9d86b518f`, `0xef3014e2bc002360` | Reads beside a background compaction pass: spans missing or a 404 for a live trace for a moment, a 500 for a segment file that had just been replaced, old versions counted | `fb6dac9` | failed 4 of 4 each | passed 4 of 4 |
| `0x749f22aaa305627b`, `0xda52acba2c2b2213` (two-compactor checks) | A compactor stopped for longer than its lease woke up and wrote segment files over the ones its successor had published | `238c05a` | failed 12 of 12 and 8 of 12 | passed 12 of 12 each |

## The self-test

`cargo run -p tracelake-chaos -- --only selftest` runs the same machinery
over a fixed plan and damages the data directory on purpose while the server
is down: it removes the hot store, removes the newest log file of the hot
store, removes a file a manifest names, changes one byte of such a file, cuts
a manifest in half, or rolls the whole directory back to before a delete. A
self-test run passes when the checks report the invariant the damage breaks:
damage to a manifest or its files must be reported as a manifest failure
(invariant d), found on disk before the server is started again. One case
cuts the manifest only after that look, so that the server starts on it;
the run then stops because the server does not answer, and must still name
the manifest. One more run does no damage and must pass untouched. The
checkers are also
unit-tested with made-up answers: a missing span, a changed span, a
duplicate, a resurrected trace, a manifest that names a missing file, wrong
counts.

## Settings a plan gives its server

| Variable | Values | Why |
|----------|--------|-----|
| `TRACELAKE_ADDR` | `127.0.0.1:<free port above 19200>` | One port per run |
| `TRACELAKE_DATA_DIR` | the run's own `data/` | A fresh directory per run |
| `TRACELAKE_UI_DIR` | a directory that does not exist | The viewer is not under test |
| `TRACELAKE_COMPACT_INTERVAL_MS` | 0, 25, 60, 150, or 400 | 0: compaction only where the plan asks; otherwise background compaction races with every request |
| `TRACELAKE_MANIFEST_LEASE_MS` | 200, 400, or 800 | How long a killed server's lock keeps its successor from publishing |
| `TRACELAKE_ORPHAN_GRACE_MS` | 1, 50, 300, or 1500 | A short grace makes the cleaner act during the run |
| `TRACELAKE_COMPACT_MAX_SPANS` | unset, or 4 to 40 | Several segments per pass |
| `TRACELAKE_COMPACT_MAX_SEGMENTS` | unset, or 1 to 3 | Passes that leave spans hot for the next one |
| `TRACELAKE_FAILPOINT` | `<name>:<n>` | Crash-point runs only, first start only |

`--server-bin PATH` tests another `tracelake-server` binary with the same
settings; crash-point runs then need a binary built with the `failpoints`
feature. `--server-lacks` switches off what such a server does not have:
`orphan-cleaner` (no unreferenced file is looked for), `unreadable-spans`
(none is planted), `full-retention` (which traces a retention run deleted is
read back instead of predicted, for a server whose retention only sees hot
spans), and `abandon-safety` (no request is abandoned). The report names
what was switched off.

## What the harness leaves out

- **Writes to a deleted trace id.** A trace the harness deleted is never
  written again, because a later write of a deleted id is a new write that
  may legitimately show up ("Fetch a trace" in [the API reference](api.md)).
- **A span sent again with another start time.** It is stored under a second
  key and reads return one of the two by a documented rule that does not
  depend on the order of the writes. Updates keep the start time.
- **Tables, records, eval logs, tokens, and remote object stores.** Only
  spans on a local store are exercised.
- **Power loss.** `kill -9` ends a process; the operating system still
  writes what the process had handed to it. Nothing here tests a machine
  that loses power.
- **Recovery of the hot store in a run that plants an unreadable span.** To
  plant the value, a child process of the harness opens the hot store after
  the kill and closes it again, so on that restart (one recovery in five of
  the random runs) the hot store's own crash recovery has been done by the
  harness's child and not by the server. The other four recoveries in five,
  and every crash-point run, leave it to the server.

## Building

The harness depends on `tracelake-server` with the `failpoints` feature, so a
cargo command that builds both in one go (`cargo build --workspace`,
`cargo test --workspace`) compiles the crash points into the
`tracelake-server` binary as well. They do nothing unless
`TRACELAKE_FAILPOINT` is set, but a server for real data should be built by
itself:

```
cargo build --release -p tracelake-server
```

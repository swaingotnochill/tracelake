# Architecture

TraceLake is a database for LLM agent traces. A trace is a tree of spans: model
calls, tool calls, retrieval steps, agent decisions, and eval scores. The
database stores the whole tree as one unit, keeps recent writes in a hot store,
and compacts older writes into immutable segments on object storage.

The design starts from one query: "give me this trace." A row store that
scatters one trace across many rows makes that query a reconstruction job. A
trace pack makes it a few range reads: the header, the directory, and the one
block that holds the trace. Everything else in the system follows from that
choice.

## The data model

Three entities, with different jobs:

| Entity | What it is | Where it lives |
|---|---|---|
| Span | One event in a trace. Fixed envelope plus JSON payloads. | Hot store, then a trace pack |
| Trace | A derived view over the spans that share a `trace_id` | Computed at read time |
| Table | User-defined typed rows: eval samples, findings, side data | Hot store, then a record pack |

A span has a fixed envelope: tenant, namespace, trace id, span id, parent,
type, name, start and end time, status, model, provider, token usage, cost,
error, tags, and scores. The parts that vary by application, `attributes`,
`input`, and `output`, are JSON.

A trace is not stored as its own object. The trace view is rebuilt from spans
when a query asks for trace-level fields such as `trace.max_score` or
`trace.has_error`. This keeps one source of truth and avoids a second copy that
can disagree with its spans.

A table has a registered schema with a string primary key. A record carries
only fields; its identity is the primary-key value. Records are validated when
written and decoded by name, so a pack written under an older schema stays
readable.

## The system map

```
HTTP (axum)
  ├── ingest, delete, retention, compact
  ├── trace fetch, search, span aggregate
  ├── path schema
  └── table schema, records, record query, record aggregate, evals
        │
        ├── tracelake-query ── trace fetch, search, aggregation, record query
        │        │
        │        ├── tracelake-ingest ── SlateDB hot store
        │        └── tracelake-compact ── segment files and manifests
        │
        └── tracelake-core ── span and record types, keys, packs, stats, bloom
```

| Crate | Responsibility |
|---|---|
| `tracelake-core` | Data types, key encoding, trace pack, record pack, path grammar and index, segment manifest, bloom filter, CRC |
| `tracelake-ingest` | SlateDB handle, span and record writes, deletes, tombstones, inspect-ai adapter |
| `tracelake-compact` | Compaction, trace and record segment writers, Parquet columns, Tantivy text index, path index, schema stores, manifest publication |
| `tracelake-query` | Trace fetch, search, path filters, span and record aggregation, record queries, hot/cold merge |
| `tracelake-server` | HTTP routes, health probes, auth, limits, object store selection, background compaction |
| `tracelake-bench` | Synthetic corpus, benchmark phases, oracles, scorecard |
| `schema-tour` | End-to-end example with two span schemas and two record tables |

The server is the only binary that matters at runtime. The library crates are
usable on their own: the benchmark and the schema tour call them directly.

## Write path

```
client
  → POST /v1/spans
  → validate tenant, namespace, trace, and span identifiers
  → one SlateDB WriteBatch: key = v1/t/{tenant}/ns/{namespace}/tr/{trace}/sp/{time}/{span}
  → observe attributes and update the per-namespace path schema (best effort)
  → 200 {"written": n}
```

The write is one batch. A key encodes the start time as a fixed-width decimal
segment, so SlateDB's byte order is trace order, then start time, then span id.
A prefix scan on `trace_prefix` returns one trace in display order.

The hot store is a SlateDB instance. SlateDB owns the WAL, the memtable, L0
SSTables, and its internal LSM compaction. TraceLake's compactor is separate: it
reads hot spans and writes trace segments. TraceLake does not rebuild the LSM
pieces.

Path-schema observation happens after the durable write. If it fails, the span
write still succeeds and the failure is logged. A schema is metadata, not a
condition for accepting a span.

A process opened with `TRACELAKE_READ_ONLY=1` uses a SlateDB reader handle. It
serves reads and rejects ingest, delete, and compaction with 503. It sees data
the writer has flushed. A write acknowledged by the writer is immediately
visible to that writer's next read, not necessarily to another process.

## Compaction

Compaction turns hot spans into immutable segments. It runs on an interval
(`TRACELAKE_COMPACT_INTERVAL_MS`, default 30 s) and on `POST /v1/compact`. Both
paths share one process-local gate, so one process never runs two passes at
once.

One pass does this:

1. Read all hot tombstones.
2. Scan hot spans. Keep every hot span not covered by a tombstone; span
   compaction keeps no watermark and ignores a legacy watermark.
3. Group the survivors by `(tenant, namespace)` and then by `trace_id`.
4. Split a group at trace boundaries when it reaches `TRACELAKE_COMPACT_MAX_SPANS`.
5. Write the segment files, then publish the manifest with a generation check.
6. Delete the hot keys that the segment now holds.
7. Rewrite any older segment whose bloom filter names a tombstoned id.

A pass publishes at most `TRACELAKE_COMPACT_MAX_SEGMENTS` segments. Work left
over is picked up by the next pass. A single trace larger than the span limit
stays in one segment.

Record compaction is a parallel path with the same shape: one segment per
table, manifest publish with the segment id in `hot_deletes_pending`, value-aware
hot-key delete, pending-mark cleanup, and tombstone rewrite. It has no per-pass
segment bound today.

Both span and record compaction clear `watermark` to null in the manifest they
publish. A manifest written by an older compactor may still carry a watermark,
but the compactor ignores it: a late span or record key that sorts below it is
compacted on the next pass, and the old watermark is cleared. A record's hot
key is deleted only while it still equals the compacted record, so a newer
record written during compaction stays hot for the next pass.

Manifest publication carries a generation and an owner. A publisher must present
the generation it read. S3, GCS, and the in-memory store use a conditional PUT,
so a stale writer is rejected. Each object-store attempt also appends a unique
token to every segment file's final path, preventing concurrent compactors from
overwriting one another's files. A local filesystem has no conditional PUT, so
each directory is published through a lease lock file, an advisory directory
lock, and staged file names; see [durability.md](durability.md). SlateDB still
allows one writer per hot store, so one writer per data directory or bucket
prefix is the supported topology.

## Read paths

### Fetch one trace

```
GET /v1/traces/{tenant}/{namespace}/{trace_id}
  → read manifest
  → union manifest tombstones and hot tombstones; return 404 if deleted
  → for each segment: bloom check, then a range read of one trace block
  → read hot spans for the trace
  → merge by span_id, hot last
  → sort by start time, then span_id
```

The bloom filter answers "could this segment hold the trace" without reading
the pack. A hit costs three range reads: header, directory, and the one block
that holds the trace. Fetch cost follows trace size, not segment size.

### Search traces

```
POST /v1/traces/search
  → prune segments by time bounds and path bounds
  → if a text query is set: collect matching trace ids from each segment index
    and from the hot index
  → if a path filter is set: ask the segment path index for candidate trace ids
  → read only those traces from the pack, or the whole pack when the index
    cannot answer
  → merge hot spans last
  → apply structural filters to each span
  → summarize each trace, sort by latest match, truncate to limit
```

The result is a list of `TraceSummary` objects, not full traces. A caller that
needs payloads calls the fetch endpoint per trace.

A structural search reads segment summary tables and merges layered traces
from their summary parts without trace packs, including across hot and cold
layers. Custom path filters an index cannot answer and declared rollups may
still decode attributes or spans from a pack. Filtered span aggregation uses
segment columns for indexed single-span `attributes.*` predicates across
hot-only, single-segment, multi-segment, and hot+cold layouts, with an exact
pack fallback for unsupported predicates and legacy segments. Text queries use
the segment and hot indexes; only those fallback paths read pack values.

### Aggregate spans

```
POST /v1/spans/aggregate
  → unfiltered: read the `.columns` Parquet files and the hot spans as one
    temporary Parquet batch
  → filtered and index-supported: use segment `.columns` and hot Parquet across
    all hot/cold and single/multi-segment layouts
  → filtered fallback: collect matching traces and build a temporary batch
  → register the batches in DataFusion
  → run grouped count, sum, avg, min, max, p50, p95, p99
  → exclude tombstones and deduplicate hot/compacted pairs by (trace_id, span_id)
```

An unfiltered aggregation reads the fixed columns and does not decode span
payloads. An indexed single-span `attributes.*` filter reads only candidate
rows from the same columns and the hot batch. Other filters read stored values
or spans to decide trace membership, then build a temporary batch of the fixed
columns. Those columns include identifiers, time, latency, cost, tokens,
status, model, provider, error, and any declared materialized attribute path.

### Query records

```
POST /v1/tables/{tenant}/{namespace}/{table}/query
  → load and validate the schema
  → validate filter fields and projection fields
  → for each segment: prune by per-field bounds, then decode the pack
  → read hot records
  → merge by primary key, hot last
  → sort by primary key, truncate to limit
```

A record pack stores its own field descriptors, so a segment written before a
schema change still decodes. Fields the current schema dropped are skipped.
Fields the pack predates read as absent or take their declared default.

## Why the design looks like this

**Remote object storage is the source of truth.** Durability, replication, and
capacity come from S3 or GCS. Compute holds a disposable cache, and a node can
disappear without losing data. With the local store, the data directory plays
that role and the same durability rules apply to the volume.

**SlateDB is the hot layer, not the database.** SlateDB supplies a WAL, a
memtable, L0 SSTables, and a compaction engine. It does not know what a trace
is. TraceLake supplies the key order, the trace pack, the column files, and the
query planner.

**The trace is the storage unit.** Spans for one trace are contiguous in a
pack, with a directory at the front. This makes the dominant query a small
number of range reads. The cost is that a pack is not sorted for analytics; the
separate `.columns` file solves that.

**Each query shape gets its own file.** A trace pack serves fetch. Parquet
columns serve aggregation. A Tantivy index serves text. A path index serves
custom-field filters. Bloom filters and stats serve pruning. No single file
format is asked to do all five jobs.

**The hot and cold paths merge at read time.** Recent writes stay in SlateDB
until compaction. Queries read both sources and deduplicate by span id or
primary key. Hot wins, then newer segments. There is no separate freshness
service and no wait for compaction.

**JSON for payloads, fixed columns for decisions.** Prompts and tool outputs
are semi-structured and often large. They stay as JSON in the pack and in the
text index. Anything a query filters, groups, or sorts on is lifted into a fixed
column or a typed path entry.

## What it does not do

- No SQL surface. Queries are typed structs and JSON.
- No vector or embedding index.
- No multi-region replication.
- No user accounts or attribute-based access control. Tenant tokens with read
  and write roles are optional.
- No client SDKs beyond Python and TypeScript. The dependency-free Python
  client and generated TypeScript SDK cover the JSON API; other clients use
  that API or OTLP/HTTP.
- No cross-process multi-writer coordination. One writer owns the hot store;
  read-only replicas can serve reads beside it.
- No automatic tiering to cheaper storage. The tier is recorded on the segment;
  moving the files is an operator task.

## Failure modes

| Failure | Effect |
|---|---|
| Compaction crashes after writing files, before manifest publish | Orphan files. No reader sees the segment. The next pass writes a new segment. |
| Compaction crashes after manifest publish, before hot-key delete | Both copies exist. The next pass finishes the pending hot-key deletion; reads deduplicate. |
| Two compactors publish one object-store namespace | The conditional manifest PUT rejects the stale generation. Attempt-specific file paths prevent either compactor from overwriting the other's segment objects; rejected attempts may leave unreferenced objects. |
| Two writers publish one local namespace | The plain-PUT fallback has no generation fence; run only one writer per local data directory. |
| Hot store is lost | Published segments remain readable. Spans that were only in the hot store are lost. |
| Segment file is corrupted | The pack CRC, block CRC, or container CRC rejects it. The query returns an error; it does not return partial rows. |
| Late span below a legacy watermark | It is compacted on the next span pass; the legacy watermark is ignored and cleared. |
| Late record below a legacy record manifest watermark | It is compacted on the next record pass; the legacy watermark is ignored and cleared. |

## Where to read next

- [Storage layer](storage.md): keys, files, formats, and compatibility.
- [Internals](internals.md): algorithms, invariants, and verification tiers.
- [HTTP API](api.md): every endpoint and status code.
- [Benchmarks](benchmarks.md): measured numbers and the harness that produced them.
- [Release](release.md): versioning, operations, security posture, and the
  release checklist.

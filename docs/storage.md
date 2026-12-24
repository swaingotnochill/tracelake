# Storage layer

This is the reference for what TraceLake writes, where it writes it, and how a
reader interprets it. The short version: the hot store is a SlateDB key-value
space; published data is an immutable segment with one trace or record pack plus
its sidecar files; a JSON manifest routes every query.

## Key families

All hot keys are UTF-8 and slash-separated. A tenant, namespace, table, trace,
span, or record id may not be empty, contain `/` or `\`, be `.` or `..`, contain
a control character, or exceed 1024 bytes.

| Key | Format |
|---|---|
| Span | `v1/t/{tenant}/ns/{namespace}/tr/{trace_id}/sp/{start_ns:020}/{span_id}` |
| Record | `v1/r/t/{tenant}/ns/{namespace}/tb/{table}/r/{record_id}` |
| Trace tombstone | `v1/d/t/{tenant}/ns/{namespace}/tr/{trace_id}` |
| Record tombstone | `v1/d/t/{tenant}/ns/{namespace}/tb/{table}/r/{record_id}` |

The span timestamp is a zero-padded 20-digit decimal of non-negative
nanoseconds. Lexicographic byte order on that segment equals numeric order, so
SlateDB returns a trace in display order without a sort. Negative start times
are rejected.

Span and record keys have disjoint roots (`v1/t/` and `v1/r/`). A span scan
cannot deserialize a record value, and the reverse is also true. Tombstones live
under `v1/d/` so they never collide with either.

A tombstone value is the deletion time as an `i64` count of nanoseconds since
the Unix epoch, little-endian. The value is 8 bytes.

## Hot store

The hot store is one SlateDB instance at `hot` inside the selected store root.
SlateDB owns the WAL, memtable, L0 SSTables, and its internal LSM compaction.
TraceLake's compactor is a separate process that reads hot spans and writes
trace segments; it does not replace SlateDB's compaction.

| Store | Hot path | Segment path |
|---|---|---|
| Local (`TRACELAKE_DATA_DIR`, default `./tracelake-data`) | `hot` | `segments` |
| S3 or GCS with `TRACELAKE_PREFIX` (default `tracelake`) | `tracelake/hot` | `tracelake/segments` |

An empty prefix keeps both paths flat. One writer owns the hot store. A
read-only server opens a SlateDB reader at the same path.

Hot values are JSON: one serialized `Span` or one serialized `Record` per key.
The pack formats begin only at compaction.

## Object layout

```
{segment_path}/{tenant}/{namespace}/
  manifest.json
  spans/schema.json
  segment-000001.tracepack
  segment-000001.summary
  segment-000001.bloom
  segment-000001.stats
  segment-000001.text
  segment-000001.columns
  segment-000001.paths
  segment-000001.pathdir

{segment_path}/{tenant}/{namespace}/tables/{table}/
  schema.json
  manifest.json
  segment-000001.recordpack
  segment-000001.bloom
  segment-000001.stats
  segment-000001.columns
```

`spans/schema.json` is the inferred path schema. It sits beside the collection
it describes, not beside the segment. A table has one `schema.json` and one
`manifest.json` under its own directory.

Every published segment is immutable. A rewrite produces a new segment id and
deletes the old files only after the new manifest is published. The names above
are the local-store logical names. On S3 and GCS each compaction attempt appends
a unique token to every segment file path; the manifest records those exact
paths, so concurrent attempts cannot overwrite each other's files.

## Manifest

`manifest.json` is a `SegmentManifest`:

```json
{
  "version": 1,
  "tenant_id": "acme",
  "namespace": "prod",
  "generation": 7,
  "owner": "tracelake-12345-1712345678901",
  "watermark": null,
  "deleted": [{"id": "trace-4", "deleted_at_ns": 1700000000000000000}],
  "segments": [
    {
      "segment_id": "segment-000001",
      "trace_count": 100,
      "span_count": 2000,
      "tier": "hot",
      "files": [
        {"kind": "trace_pack", "path": "...", "size_bytes": 1234, "crc32": 305419896}
      ],
      "stats": {"trace_count": 100, "span_count": 2000}
    }
  ]
}
```

A table manifest sets the top-level `"table"`, and each of its segment entries
carries a `record_stats` object. A trace manifest omits both.

The generation is a fencing token. A publisher must present the generation it
read; a successful publish increments it. S3, GCS, and the in-memory store use
a conditional PUT. A local filesystem falls back to a plain PUT, so concurrent
writers on one directory are unsupported.

The owner identifies the compactor process. Span and record compaction both
publish a null watermark and compact every hot key; a non-null watermark on
either manifest is a legacy value that the compactor ignores and clears. Both
use `hot_deletes_pending` to recover a crash between manifest publish and
hot-key deletion.

`deleted` holds ids that must stay hidden from older segments and from any hot
copy that can reappear. After a rewrite, a tombstone is retained only while a
hot copy of the id still exists. The `apply_tombstones` method only adds or
refreshes an entry; `rewrite_segments` drops the entries that no longer mask a
hot copy.

## Trace pack

File extension `.tracepack`. The current format is version 3; version 2 packs
remain readable.

```
[magic: "TRCPAK03" (8 bytes)]
[trace_count: u32]
[span_count: u64]
[directory_offset: u64]
[flags: u8]                       # version 3 only; bit 0 = framed blocks
[trace blocks]
[entry offsets: u64 x trace_count]
[directory entries]
[footer: crc32 u32 over every preceding byte]
```

A version 2 header stops after `directory_offset` and its blocks are raw span
JSON.

A version 3 trace block is:

```
[codec: u8]                       # 0 = raw, 1 = Zstd
[raw length: u32]                 # only for Zstd
[payload]
```

A block is compressed with Zstd level 3 only when that makes it smaller and the
raw block is at least 256 bytes. A decompressed block is capped at 1 GiB.

A directory entry is:

```
[trace_id length: u16]
[trace_id bytes]
[span count: u32]
[block offset: u64]
[block length: u64]
[block crc32: u32]
```

The block CRC covers the codec byte and the stored payload, so corruption is
detected before decompression. The footer CRC covers the whole pack.

A raw block holds length-prefixed span JSON: `u32 length` then the bytes, for
each span. Spans are already in start-time order.

A fetch issues one HEAD for the object size and reads three ranges: the header,
the directory (from `directory_offset` to end of object), and the one block.
The block CRC is verified after the range read.

## Record pack

File extension `.recordpack`. Format marker `TRCREC01`, version 1.

```
[magic: "TRCREC01"]
[field count: u16]
[field descriptors]               # name length u16, name, type tag u8
[record count: u32]
[directory offset: u64]
[record blocks]
[entry offsets: u64 x record_count]
[directory entries]               # id length u16, id, block offset u64, block length u64
[footer: crc32 u32]
```

A record block is a presence bitmap over the pack's own fields, followed by the
present values in field order:

| Field type | Encoding |
|---|---|
| `string` | `u32` byte length, then UTF-8 |
| `i64` | 8 bytes, little-endian |
| `f64` | 8 bytes, IEEE 754 bits, little-endian |
| `bool` | 1 byte |
| `json` | `u32` byte length, then JSON |
| `timestamp` | 8 bytes, nanoseconds since the Unix epoch, little-endian |

The pack describes itself. A reader maps fields by name, skips fields the
current schema dropped, and fills declared defaults for fields the pack
predates. A field whose stored type differs from the declared type is reported
only when that field is read.

## Parquet columns

File extension `.columns`. One row per span or record, written with the Parquet
writer's default properties (uncompressed).

Span columns:

```
trace_id, span_id, span_type, name, status, model, provider,
start_time_ns, end_time_ns, latency_ms, cost_usd, tokens_total, error
```

A declared `attributes.*` path with `materialize: true` is appended as one
nullable column with its declared Arrow type. Array paths and `json` paths are
not materialized.

Record columns are every declared field except `json`, which has no fixed
Arrow type and stays in the record pack.

Aggregation reads these files through DataFusion. Hot spans or records are
written to a temporary Parquet batch and unioned with the segment files, so a
query sees both sources.

## Summary table

File extension `.summary`. A trace segment's summary table stores its derived
trace values, compact span columns, root previews, and the span ordinals shared
with the path index. HTTP search merges these tables across segments and the
hot layer, so ordinary structural and text searches need not decode payloads
from trace packs.

```
[magic: "TLSUMM01"]
[version: u32 = 1]
[codec: u8 = 1 (Zstd)]
[uncompressed body length: u64]
[Zstd-compressed dictionary, span and trace columns, previews, trace-id order]
[footer: crc32 over every preceding byte]
```

Integers are little-endian. The decoder validates counts, ids, ordinals, the
body length, and the checksum before returning a table. A segment written
before summaries existed falls back to a table built from its trace pack and
cached in the process; a writer's startup maintenance backfills the missing
`.summary` file.

## Text index

File extension `.text`. The container format is:

```
[magic: "TRCTEXT1"]
[file count: u32]
[for each file: name length u16, name, byte length u32, bytes]
[footer: crc32 u32]
```

The files are a complete Tantivy index. `.lock` files are skipped. HTTP trace
search unpacks an index into a temporary directory and retains the opened index
and directory in a bounded process cache (1,024 entries by default), evicting
least-recently-used entries. The legacy
`TraceLakeReader::search_traces` path unpacks, queries, and drops a temporary
directory per segment per query. Container names must be relative and free of
`..`, so a crafted object cannot write outside its directory.

The index schema:

| Field | Tantivy type |
|---|---|
| `trace_id` | string, stored |
| `span_id` | string, stored |
| `name` | text |
| `input` | text |
| `output` | text |
| `error` | text |
| `attributes` | JSON, text |

`input` and `output` are flattened to their string leaves. `name`, `input`,
`output`, and `error` are clipped at 256 KiB (`MAX_INDEXED_TEXT_BYTES`). A
prompt larger than that stays searchable in its first 256 KiB. Attribute JSON
is indexed as written; the declared `max_indexed_bytes` budget is not enforced
by the current indexer.

A namespace with a path schema indexes only attribute paths declared
`full_text_search: true`. A namespace without a path schema indexes every
attribute. The segment's `stats.text_paths` records which regime produced it.

## Path index

File extension `.paths`, with a sidecar `.pathdir`.

```
[magic: "TLPATH01"]
[version: u32]
[truncated: u8]
[doc_count: u32]
[trace_count: u32]
[path_count: u32]
[trace dictionary: length-prefixed strings]
[document map: u32 trace index per document]
[path entries]
[footer: crc32 u32]
```

A document is a span position in the segment. A path entry is:

```
[path string]
[type string]
[column]
```

A scalar column stores `(document id, value)` pairs. A string longer than 64 KiB
keeps presence only and is not stored as a scalar value. A `json`, array, or
mixed path also stores presence only, so it can prove a value exists but cannot
answer a typed comparison. The declared `max_indexed_bytes` budget is recorded
in the schema but is not applied by the current index builder.

The `.pathdir` sidecar records the byte range of every path entry and of the
trace dictionary and document map. A single span-scoped predicate can range-read
one path entry plus the mapping instead of decoding the whole index.

Limits:

- At most 512 paths per segment. Beyond that the index is marked `truncated`.
- At most 10,000 values per path.
- A decoder refuses more than 4,096 paths.

The manifest carries per-path min and max bounds and two flags:
`paths_indexed` and `paths_truncated`. A segment with no complete index never
prunes on a missing path. A truncated index still prunes on the bounds of paths
it did index.

## Bloom filter

File extension `.bloom`:

```
[num_bits: u64]
[num_hashes: u32]
[bit words: u64, little-endian]
```

The target false-positive rate is 0.01. A trace segment's filter covers every
trace id, span id, and tag. A record segment's filter covers record ids. A
negative answer is definitive; a positive answer costs a pack read.

## Stats

File extension `.stats`. JSON, no magic and no checksum of its own; the manifest
embeds the same `SegmentStats` or `RecordStats` value.

A trace segment records counts and min/max for start time, end time, latency,
cost, and score, plus per-path bounds.

A record segment records, per field:

- The type the bounds were computed from.
- `i64`, `f64`, or string min and max.
- Up to 64 distinct string values for low-cardinality fields.

A query never compares bounds across a type. A field without bounds never
prunes.

## Schema objects

A table schema is `TableSchema` JSON: version, table, primary key, and fields.
A field has a name, type, required flag, and optional default. The registry
assigns the version.

A path schema is `NamespaceSchema` JSON: version, tenant, namespace, collection,
a map of path entries, and a truncated flag. Each entry carries its type, index
flags, epoch, observation count, conflict count, and optional rollup.

## Storage tiers

Each segment records a tier: `hot`, `warm`, or `cold`. The default is `hot`;
`TRACELAKE_SEGMENT_TIER` sets the tier on new segments. The tier does not move
files. It controls the local pack cache.

With `TRACELAKE_PACK_CACHE` set, a reader caches hot and warm trace blocks on
local disk under a key derived from the pack path and trace id. Cold segments
always read object storage. The cache is disposable: a lost entry costs one
refetch.

## Compatibility

| Format | Current | Older data |
|---|---|---|
| Trace pack | v3 (`TRCPAK03`) | v2 (`TRCPAK02`) decodes |
| Record pack | v1 (`TRCREC01`) | No older version |
| Summary table | v1 (`TLSUMM01`) | Absent file falls back to pack-built summaries |
| Path index | v1 (`TLPATH01`) | No older version |
| Path directory | v1 (`TLPATHD1`) | Optional; absent means decode the whole index |
| Manifest | version 1 | Older manifests default missing fields |
| Parquet columns | Schema by name | A missing materialized column reads as null |

Forward compatibility is not promised. An older binary that meets a newer file
kind in a manifest can fail to deserialize the manifest. Pin one binary version
to one data directory, or test the upgrade before switching.

## Sizing notes

- A trace pack holds one block per trace. Its size is dominated by the input
  and output payloads. A 100,000-span segment with 1 KiB per payload field is
  hundreds of megabytes before compression; Zstd helps when text repeats.
- Parquet columns are uncompressed by default. They are the first place to look
  if storage cost matters more than scan speed.
- The text index is built per segment. Index size tracks the indexed text, not
  the number of spans alone. The 256 KiB clip bounds each fixed text field;
  attribute JSON is not clipped.
- The manifest grows with the number of segments and with live tombstones. A
  segment rewrite replaces an entry; it does not append a second one.
- The local pack cache is one file per trace block. It has no eviction today;
  point it at a disposable directory and clear it when disk pressure matters.

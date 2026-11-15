# Decision: path schema for custom trace fields (Plan C)

Date: 2026-11-15.

Status: accepted.

Implementation status: Phase 1 landed. Paths are parsed, inferred from
`Span.attributes` at ingest, cached and persisted per namespace, and exposed at
`GET /v1/namespaces/{tenant}/{namespace}/schema`.

Phase 2 foundation also landed. Compaction writes a `.paths` file per segment
with presence and typed scalar values, and the manifest carries per-path min/max
bounds plus a `paths_indexed` flag. `SegmentStats::path_may_match` can prune a
segment before reading its pack, and `TraceLakeReader::read_path_index` loads the
typed column when a segment survives.

Phase 3 is in place. `TraceSearch.filter` accepts a predicate tree with
`span`, `root`, `any`, `all`, and `trace` scopes; compaction bounds prune
segments, the path index supplies candidate trace ids, and hot and compacted
results are merged before the exact span-level check. `trace` scope reads a
derived view containing root attributes, status, span count, models, token and
cost totals, duration, latency, score bounds, and error counts.

Phase 4 foundation is in the same trace view: automatic summary fields replace
the need for a declaration for common trace-level questions, and
`TraceSearch.include_paths` projects selected span or trace paths into each
summary. A declared `trace.*` path with a `root`, `max`, `min`, `sum`, or
`count` rollup is computed from its span source.

Phase 5 foundation is in span aggregation: `AggregateRequest.filter` uses the
same predicate tree, hot spans are included, and filtered aggregation collects
matching traces from the path index. A declared `attributes.*` path with
`materialize` is written into the Parquet columns and can be grouped or
aggregated. Record aggregation includes hot records and still rejects path
filters.

Phase 6 foundation is a `text` path operator. Attribute JSON is indexed in the
segment text index, so a single-token `attributes.*` predicate can use it to
select candidate traces; multi-token predicates and other roots scan exact
values. `text_query` remains the fixed-field indexed path.

Phase 7 foundation is a background compaction interval in the server, sharing
one process-local gate with `POST /v1/compact`. Manifests carry a generation and
owner, and publication uses a conditional PUT on stores that support it; a stale
writer is rejected. Bounded compaction passes are configured, and hot text
search uses a base index plus deltas instead of rebuilding after every write.
A second server can open the hot store read-only with `TRACELAKE_READ_ONLY=1`;
writes and compaction return 503, and one writer still owns the hot store.

## Problem

The database stores one fixed span envelope. Everything a user adds that is not
in that envelope lives in `Span.attributes`, `Span.input`, or `Span.output` as
opaque JSON. Those fields are written and returned, but they cannot be filtered,
projected, aggregated, or pruned. The only typed custom data path is a separate
table, which is a silo: a record table has no trace tree, no trace fetch, and no
text index.

The user goal is custom fields on traces, not only a side table for evals. The
competitors solve this without asking users to declare a full span schema:

- SmithDB indexes JSON path existence, path plus value, and full-text values
  inside the same columnar scan (`json_key`, `json_key_search`, `search`).
- Brainstore treats semi-structured data as first-class and plans filters,
  projections, and aggregations over arbitrary fields and subfields.
- turbopuffer keeps one schema per namespace, infers attribute types from the
  data, indexes attributes by default, and lets a caller declare only the
  attributes that need a special type or index behaviour.

A trace tree adds two requirements those flat-document systems do not have: a
query result is a trace, not a span, and trace-level fields are derived from
spans.

## Decision

Adopt the span-first path model, Plan C:

1. The span remains the source of truth and the unit of storage.
2. A per-namespace **path schema** is inferred from written JSON. Paths are
   typed, indexed, and queryable without a declaration.
3. A declaration is optional. It pins a type, enables full-text search or
   materialization, or defines a trace-level rollup.
4. A **trace document** is derived from spans at compaction. It carries the
   trace summary, root-span attributes, and declared rollups.
5. Custom tables stay for side data. They are not the custom-trace-field answer.

The core fast path stays fixed: `trace_id`, `span_id`, parent, time, status,
model, provider, latency, cost, and tokens remain core columns. Semi-structured
fields are an additional path-indexed layer, not a replacement for the envelope.

## Model

```text
span write
  ├── hot store: span JSON, recent trace summaries
  └── compaction
        ├── .tracepack   full spans grouped by trace_id
        ├── .columns     core span columns + materialized paths
        ├── .traces      derived trace documents
        ├── .paths       path dictionary, postings, per-path stats
        ├── .text        full-text index
        ├── .bloom
        ├── .stats
        └── .manifest    fenced: schema version, path stats, offsets
```

Three entities:

| Entity | Role |
|--------|------|
| Span | Source of truth: one event in a trace |
| Trace | Derived list/filter/aggregate view over spans |
| Table | User-defined typed records, evals, side data |

A collection is `(tenant_id, namespace, entity)`, where entity is `spans`,
`traces`, or `table:<name>`. The collection is the unit of schema and indexing.
It is not another user-facing namespace.

## Path grammar

Paths are dotted, with bracket segments for keys that are not bare identifiers
and for array positions:

```text
attributes.user_id
attributes["user.id"]
input.messages[].content
input.messages[0].content
scores[].name
output.usage.total_tokens
```

- A bare key is `[A-Za-z_][A-Za-z0-9_-]*`.
- `[]` and `[*]` both mean "any array element". The canonical form is `[]`.
- A scalar comparison on a wildcard path means "any element matches".
- `contains_any` and `contains_all` are explicit array operators.
- Maximum path length is 256 bytes and maximum depth is 16 segments.
- Paths are case-sensitive and canonicalised by the parser.

## Type system

Supported path types:

```text
bool, i64, f64, timestamp, string, json,
[]bool, []i64, []f64, []string
```

Inference rules:

- `null` does not establish a type. Every path is nullable.
- Integral JSON numbers become `i64`; other numbers become `f64`.
- `i64` and `f64` widen to `f64`.
- Homogeneous scalar arrays become `[]T`; mixed arrays become `json`.
- Objects are `json` containers, but their leaves are still flattened into paths.
- A string, number, or bool conflict becomes `json`.
- `timestamp` is inferred only from core time fields or declared explicitly.

A path that becomes `json` stays readable and searchable, but typed range
filtering and grouping are not promised on it.

## Type epochs

turbopuffer rejects a type change for an existing attribute. That is too brittle
for agent traces, where one tool payload can change shape. This database uses
type epochs instead:

- A path has a current type and an epoch per segment.
- New writes may introduce a new type epoch.
- Old segments keep their old type; no global rewrite.
- The query planner checks the predicate against each segment's type. It uses
  the index on a safe coercion, and skips or falls back to a pack scan
  otherwise.
- A declared `strict` path rejects a mismatched write with the path and expected
  type. A non-strict path keeps the value and records a conflict.

The schema is therefore schema-on-read with inferred write metadata, not a
global registry that validates every span.

## Trace documents and rollups

A trace document is built from the spans of one trace during compaction. It
carries:

- trace id, root span id, root name, root type
- start, end, duration
- worst status, span count, error count
- models, providers, span types
- token totals, cost total
- tags and scores
- `attributes`: root-span attributes copied by default
- `rollups`: declared trace-level values

Root attributes need no declaration. A rollup is declared when a trace-level
value is computed across spans:

```text
trace.max_score   = max(span.attributes.score)
trace.has_error   = any(span.status == error)
trace.models      = set(span.model)
trace.user_id     = root.attributes.user_id
trace.tool_calls  = count(span.span_type == tool)
```

The distinction matters. Without a rollup, `scope = any` answers "does any span
match?" It does not answer "is the trace maximum below 0.5?" The API and docs
must say which question is being asked.

## Physical layout

The Phase 2 `.paths` file holds the path index for one segment:

```text
header             magic, version, truncated flag, document/path counts
trace dictionary   unique trace ids
document map       document id -> trace dictionary index
path entries       path string, type string, one typed column:
                   presence doc ids, or (document id, scalar) pairs for
                   bool, i64, f64, timestamp, and string
crc32
```

Per-path bounds live in the segment manifest, not in the file, so the planner can
prune before reading `.paths`. The manifest also carries `paths_indexed` and
`paths_truncated`.

Rules:

- Document ids align with the flattened span order of `.columns` and `.tracepack`.
- A path with `json`, array, or mixed type keeps presence only and never prunes
  on a typed comparison.
- `paths_indexed` false means the segment predates the index or is a record
  segment; a missing path cannot prune it. `paths_truncated` true means the
  path budget stopped indexing, so a missing path cannot prune it either.
- At most 512 paths are indexed per segment. A path present in a truncated index
  still uses its own bounds.
- A segment without `.paths` is still readable. The format is additive.
- `.pathdir` is a sidecar: it records each path entry's offset and length, the
  trace dictionary range, and the document-to-trace range. A single span-scoped
  predicate reads only those ranges. The `.paths` byte layout is unchanged, so
  older readers still decode it whole.
- When a namespace has a path schema, only paths declared with
  `full_text_search: true` enter the segment text index; a namespace without a
  schema indexes every attribute. The segment's `text_paths` records which
  regime produced it.

The trace pack keeps full payloads, compressed per trace block with Zstd when
that is smaller. List queries read `.traces` and `.columns`; only a full trace
fetch reads `.tracepack`. This is late materialization. Segments also carry a
`hot`/`warm`/`cold` tier: hot and warm blocks may be cached on local disk,
while cold blocks always read object storage.

## Query semantics

A filter is a tree over a path, a scope, an operator, and a value:

```text
scope: span | root | any | all | trace
ops:   eq, ne, gt, ge, lt, le, in, exists,
       contains_any, contains_all, prefix, glob, regex, text
```

- `span`: the span itself, for span-level queries.
- `root`: the root span of the trace.
- `any`: at least one span in the trace matches.
- `all`: every span in the trace matches.
- `trace`: a field on the derived trace document.

Projection is explicit:

```text
include_payload: none   summary only
include_payload: paths  selected paths from .columns or .traces
include_payload: full   read the trace pack
```

Aggregation runs over materialized paths. Hot spans are folded in, not ignored.
A path that is not materialized either computes a simple count/min/max from its
postings or fails with a request to declare `materialize`.

Strong consistency is the default: hot spans and hot trace summaries are part of
the result. An eventual mode may skip hot data with an explicit staleness bound.

## Evolution rules

| Change | Behaviour |
|--------|-----------|
| Add a path | Old documents read as null; no rewrite |
| Declare an inferred path | Index built on the next compaction; old segments scan until then |
| Change a type | New type epoch; old segments keep their type; planner coerces or skips |
| Rename a path | Alias; old path remains; no rewrite |
| Drop a path | Stop indexing; values stay in the payload and remain projectable |
| Enable text or materialization | Background build; 409 or a scan fallback while pending |
| Change a rollup | Bump the trace schema version; rebuild affected trace documents |

There is no global migration for spans. A segment manifest records the path
schema it was built with.

## Alternatives considered

**A. Keep the fixed span and custom tables only.** Rejected: the table is a
silo, has no trace tree, and cannot answer "find traces whose tool output
mentions a timeout and whose experiment variant is 2."

**B. Require a declared span/trace schema.** Rejected: trace data is messy and
evolves; declaring every field is friction; every change becomes a migration.
Declarations remain available as an optimization and a strictness option.

**D. Copy turbopuffer literally.** Rejected: turbopuffer's document is flat and
its result is a document. A trace database must group spans, reconstruct a tree,
and answer trace-level questions. The namespace schema and per-attribute
indexing flags are the parts worth keeping.

## Consequences

Positive:

- Custom span and trace fields become first-class without a second database.
- The core envelope keeps its fast path and its verification story.
- No full schema declaration and no global migrations.
- Trace list and filter queries stop decoding every span in every pack.
- The work aligns with the existing record pack, stats, schema, and compaction
  machinery.

Costs:

- A new segment file and format version.
- Path cardinality and index size need budgets.
- The query planner must understand per-segment types and epoch mismatches.
- Trace documents duplicate a small summary and must be rebuilt when spans
  change.
- Type conflicts must be visible, not silently coerced.

## Invariants

1. A span written with valid core fields is never rejected because of a custom
   path unless that path is declared `strict`.
2. If a segment is pruned by a path predicate, no span or trace in that segment
   can satisfy the predicate.
3. A type mismatch is reported or falls back to a scan; it never returns a wrong
   typed comparison.
4. A trace document agrees with its spans at the same compaction watermark.
5. Old segments remain readable after a schema change.
6. Hot and compacted results agree after span-id deduplication; the hot copy
   wins.

## Phases

| Phase | Deliverable |
|-------|-------------|
| 0 | This ADR and its semantics |
| 1 | Path grammar, type inference, namespace schema, object-store catalog |
| 2 | `.paths` presence/value columns, per-path manifest bounds, reader |
| 3 | Filter tree, scopes, projection, hot-span scan, explain counters |
| 4 | Derived `.traces` documents and declared rollups |
| 5 | Materialized paths, aggregation incl. hot rows |
| 6 | Path-aware full-text index |
| 7 | Background compaction, fenced manifest, incremental hot index |
| 8 | Production-shaped benchmarks and cost limits |

Phase 7 is a prerequisite for a production-quality phase 2 through 5. It runs in
parallel, not at the end.

## Non-goals

- A general SQL surface.
- A required full schema for every tenant.
- Vector or embedding indexes.
- Indexing every path without a budget.
- A global schema rewrite on a type change.
- A second database for custom fields.
- Elasticsearch-style mapping explosion.

## Sources

- [Introducing SmithDB](https://www.langchain.com/blog/introducing-smithdb)
- [Full text search in SmithDB](https://www.langchain.com/blog/full-text-search-in-smithdb-designing-an-inverted-index-for-object-storage)
- [How Brainstore works](https://www.braintrust.dev/blog/brainstore-architecture)
- [turbopuffer write and schema documentation](https://turbopuffer.com/docs/write)
- [turbopuffer query documentation](https://turbopuffer.com/docs/query)
- [Grafana Tempo architecture](https://grafana.com/docs/tempo/latest/operations/architecture/)

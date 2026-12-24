# HTTP API

TraceLake serves traces, custom path schemas, typed tables, eval logs, and
aggregation over one HTTP API. The default address is `127.0.0.1:8080`.

All request and response bodies are JSON. Error bodies have the shape
`{"error":"message"}`. Timestamps are RFC 3339 strings in UTC. Token counts and
costs are numbers.

The OpenAPI 3.1 contract is checked in at
[`openapi/tracelake.openapi.json`](../openapi/tracelake.openapi.json) and served
as public `GET /openapi.json`. Clients are in
[clients/typescript](../clients/typescript/README.md) (generated with
`@hey-api/openapi-ts`) and [clients/python](../clients/python/README.md).

## Authentication

Authentication is optional. With neither token variable set, the server trusts
the network. It binds to loopback by default regardless of auth. Invalid token
syntax, a blank configured token, or a duplicate token fails startup instead of
silently disabling authentication.

| Variable | Meaning |
|---|---|
| `TRACELAKE_API_TOKEN` | Admin bearer token. Required on every route when set. Reaches every tenant. |
| `TRACELAKE_TENANT_TOKENS` | Comma-separated `tenant:token[:read]` grants. |

Send the token as `Authorization: Bearer <token>`.

A tenant token may touch only its own tenant. A `read` grant may call GET routes
and the read-shaped POST routes: `/v1/traces/search`, any path ending in
`/query`, and any path ending in `/aggregate`. Every other POST and every DELETE
need a write grant for that tenant. `/v1/compact` needs the admin token.

A request with no token, or an unknown token, returns 401. A token for another
tenant, a read token on a write route, or a tenant token on `/v1/compact`
returns 403. Authentication errors use the same JSON `{"error":"message"}`
envelope as other errors.

A process started with `TRACELAKE_READ_ONLY=1` serves reads and returns 503 on
every mutation route, including ingest, OTLP, schema changes, eval ingest,
deletes, retention, and compaction.

The viewer under `/ui`, `/health`, `/health/live`, and `/metrics` are public
and skip the token check so probes, static assets, and scrapers can load.

## Limits

| Limit | Default | Configuration |
|---|---|---|
| Request body | 32 MiB | fixed |
| Query timeout | 30 s | `TRACELAKE_QUERY_TIMEOUT_MS` |
| Concurrent reads per tenant | 16 | `TRACELAKE_TENANT_CONCURRENCY` |
| Reads and ingest per tenant per second | disabled | `TRACELAKE_TENANT_RATE` |
| Search results | 50 | request `limit`, maximum 1000 |
| Aggregate groups | 100 | request `limit`, maximum 1000 |
| Record results | 100 | request `limit`, maximum 1000 |

The timeout and the concurrency cap apply to trace fetch, search, record query,
record aggregate, and span aggregate. Ingest is rate-capped but not
concurrency-capped. A request over the concurrency or rate cap returns 429. A
request past the timeout returns 504.

A `limit` over 1000 returns 400.

## Health

```
GET /health
```

Readiness probe. Returns 200 with `{"status":"ok","version":"0.1.0","read_only":false}`
once the hot store has loaded. Returns 503 with `status` set to `starting` or
`unavailable` while the hot store is loading or if its load failed. The version
is the server package version.

```
GET /health/live
```

Liveness probe. Returns 200 with `{"status":"ok","version":"0.1.0","read_only":false}`
while the HTTP process is answering. Both probes skip bearer authentication.

## Metrics

```
GET /metrics
```

Returns process-local operational counters in Prometheus text exposition format
with `Content-Type: text/plain; version=0.0.4; charset=utf-8`. Like the health
probes, `/metrics` is public and skips bearer authentication. Counters reset
when the process restarts and are not shared between processes.

Every label value comes from a fixed set, so series cardinality is bounded; no
tenant, namespace, trace, or span identifier appears in a label.

| Metric | Labels | Meaning |
|---|---|---|
| `tracelake_requests_total` | `operation`, `outcome` | HTTP requests handled. `operation` is one of `ingest`, `otlp_ingest`, `compact`, `trace_fetch`, `search`, `span_payload`, `span_aggregate`, `path_schema_get`, `path_schema_put`, `table_list`, `table_schema_get`, `table_schema_put`, `record_ingest`, `record_get`, `record_delete`, `record_query`, `record_aggregate`, `eval_ingest`, `trace_delete`, `retention`, or `namespace_list`. `outcome` is `ok`, `client_error` (4xx), or `server_error` (5xx). Requests refused by auth are not counted. |
| `tracelake_request_duration_ms_total` | `operation` | Sum of handled request durations in milliseconds by operation. |
| `tracelake_ingest_spans_written_total` | none | Spans successfully written by `POST /v1/spans` and `POST /otlp/v1/traces`. |
| `tracelake_compaction_passes_total` | `trigger`, `outcome` | Compaction passes. `trigger` is `manual` (`POST /v1/compact`) or `background` (the interval loop); `outcome` is `ok` or `error`. |
| `tracelake_compaction_duration_ms_total` | `trigger` | Sum of compaction pass durations in milliseconds. |
| `tracelake_compaction_spans_total` | `trigger` | Spans compacted into trace segments by successful passes. |
| `tracelake_compaction_segments_total` | `trigger` | Span and record segments published by successful passes. |

Object-store request counts and byte counters are not exposed yet. The server
hands its `Arc<dyn ObjectStore>` directly to the query and compaction crates, so
counting those calls would need a wrapper across crates rather than a server
counter.

## Errors

| Code | Meaning |
|---|---|
| 200 | Success |
| 400 | Invalid identifier, key, filter, schema, query, or limit |
| 401 | Missing or wrong bearer token |
| 403 | Token is for another tenant, or a read token tried to write |
| 404 | Trace, record, or schema not found |
| 409 | Incompatible schema change |
| 413 | Request body over 32 MiB |
| 415 | Missing or wrong `content-type` |
| 422 | JSON parsed but a field is missing or has the wrong type |
| 429 | Tenant at its concurrency or rate cap |
| 500 | Internal error. Every path returns `{"error":"internal error"}` and logs the detail to stderr. |
| 503 | The process is read-only, the database is read-only, or the hot store is still loading |
| 504 | Query exceeded its timeout |

## Token identity

```
GET /v1/whoami
```

Returns the permissions established by authentication:

```json
{"auth":"tenant","tenant_id":"acme","can_write":false}
```

`auth` is `none` when tokens are not configured, `admin` for the admin token, or
`tenant` for a tenant token. `tenant_id` is null for `none` and `admin`. A
missing or unknown token receives 401 when authentication is configured.

## List namespaces

```
GET /v1/namespaces
GET /v1/namespaces?tenant_id=acme
```

Returns every tenant/namespace with hot data, compacted data, tombstones, a
table schema, or a path schema. A tenant token always sees only its own tenant;
an open or admin caller may use `tenant_id` to narrow the list. Entries are
sorted by tenant, then namespace.

```json
{
  "namespaces": [{
    "tenant_id": "acme",
    "namespace": "prod",
    "span_count": 120,
    "last_write_time": "2026-10-01T12:00:00.000Z"
  }]
}
```

`span_count` combines hot span keys and compacted segment counts.
`last_write_time` is null until the namespace records a write.

## Ingest spans

```
POST /v1/spans
```

```json
{
  "spans": [
    {
      "tenant_id": "acme",
      "namespace": "prod",
      "trace_id": "trace-1",
      "span_id": "span-a",
      "parent_span_id": null,
      "span_type": "llm",
      "name": "completion",
      "start_time": "2026-10-01T12:00:00Z",
      "end_time": "2026-10-01T12:00:01Z",
      "status": "ok",
      "attributes": {"env": "prod"},
      "input": {"prompt": "hello"},
      "output": {"text": "world"},
      "tokens": {"prompt": 10, "completion": 20, "total": 30},
      "cost_usd": 0.001,
      "model": "gpt-4o",
      "provider": "openai",
      "error": null,
      "tags": ["support"],
      "scores": [{"name": "quality", "value": 0.8}]
    }
  ]
}
```

Response: `{"written": 1}`.

When tenant tokens are in use, every span in one batch must name the same
tenant. A mixed batch returns 403. Without auth, a batch may mix tenants and
each span is written under its own tenant.

`span_type` is `llm`, `tool`, `retriever`, `agent`, `chain`, `eval`, `system`,
or `{"custom":"name"}`. `status` is `ok`, `error`, or `timeout`.

`tenant_id`, `namespace`, `trace_id`, and `span_id` cannot be empty, contain
`/` or `\`, be `.` or `..`, contain a control character, or exceed 1024 bytes.
`start_time` must not be before the Unix epoch.

The write is one SlateDB batch. A 200 means the hot store accepted the batch.
Path-schema inference runs after the write; a failure there is logged and does
not fail the request.

## Fetch a trace

```
GET /v1/traces/{tenant_id}/{namespace}/{trace_id}
```

Response:

```json
{
  "tenant_id": "acme",
  "namespace": "prod",
  "trace_id": "trace-1",
  "spans": [
    {
      "tenant_id": "acme",
      "namespace": "prod",
      "trace_id": "trace-1",
      "span_id": "span-a",
      "parent_span_id": null,
      "span_type": "llm",
      "name": "completion",
      "start_time": "2026-10-01T12:00:00Z",
      "end_time": "2026-10-01T12:00:01Z",
      "status": "ok",
      "attributes": {"env": "prod"},
      "input": {"prompt": "hello"},
      "output": {"text": "world"},
      "tokens": {"prompt": 10, "completion": 20, "total": 30},
      "cost_usd": 0.001,
      "model": "gpt-4o",
      "provider": "openai",
      "error": null,
      "tags": ["support"],
      "scores": [{"name": "quality", "value": 0.8}]
    }
  ]
}
```

Spans are sorted by `start_time`, then `span_id`. Hot spans override compacted
copies with the same `span_id`. Returns 404 when no source holds the trace or
when it has been deleted.

### Unreadable spans

When a writer opens the hot store, a hot span it cannot decode, a span stored
under a key that is not its own, a span that cannot be summarized, or an invalid
trace-tombstone key is moved unchanged into the quarantine key family and
removed from normal reads. Startup continues after that batch is durable.
Read-only servers quarantine nothing: they skip unreadable hot entries and log
up to 20 keys. A trace with no readable hot or compacted spans therefore returns
404. Unreadable record values are not quarantined, and damaged compacted segment
files still return a server error rather than partial data.

## Delete a trace

```
DELETE /v1/traces/{tenant_id}/{namespace}/{trace_id}
```

Response: `{"deleted_spans": 2}`.

The hot spans are deleted and a tombstone is written. Compacted copies stay in
their segments until a compaction rewrites them; the tombstone hides them from
every read path in the meantime. The call returns 200 even when no span exists,
because the tombstone is still written.

## Search traces

```
POST /v1/traces/search
```

```json
{
  "tenant_id": "acme",
  "namespace": "prod",
  "time_start": "2026-10-01T00:00:00Z",
  "status": ["error", "timeout"],
  "model": "gpt-4o",
  "text_query": "hallucination",
  "sort": {"by": "cost", "order": "desc"},
  "limit": 50
}
```

Every filter is optional. `tenant_id` and `namespace` are required, and
unknown fields are rejected.

| Field | Type | Meaning |
|---|---|---|
| `time_start`, `time_end` | timestamp | Inclusive trace-start bounds |
| `status` | string or array | `ok`, `error`, or `timeout` |
| `model` / `models` | string or array | A span used this exact model |
| `span_type` / `span_types` | string or array | A span has this type (`llm`, `tool`, `retriever`, `agent`, `chain`, `eval`, `system`, or `custom:<name>`) |
| `tag` / `tags` | string or array | A span carries this tag |
| `root_name_prefix` | string or array | Root span name starts with a prefix |
| `span_latency_ms`, `trace_latency_ms` | range | Span or trace duration in milliseconds |
| `span_cost_usd`, `trace_cost_usd` | range | Span or trace cost in USD |
| `scores` | array | `{"name", "scope": "span" or "trace", "min", "max"}`; every entry must match |
| `text_query` | string | Tantivy query over span name, input, output, and error |
| `filter` | path filter | Predicate tree over custom paths |
| `sort` | object | `by`: `date` (default), `duration`, `cost`, `tokens`, `errors`, or `score`; `order`: `desc` (default) or `asc`; optional `score_name` |
| `limit` | integer | Page size, default 50, maximum 1000 |
| `cursor` | string | `next_cursor` from the previous page |

A range is `{"min": number, "max": number}` with either end optional. A trace
matches when at least one span satisfies every structural filter. A path filter
is evaluated against the whole trace according to its scope. `text_query` uses
Tantivy query syntax and combines with the structural filters.

Structural, full-text, and supported custom-path searches merge segment and hot
summary tables without reading trace packs, including traces split across
segments or hot and compacted layers. A custom filter an index cannot answer or
a declared rollup can still decode values or spans from a pack; older segments
without summaries use the legacy-summary fallback.

Response:

```json
{
  "traces": [
    {
      "trace_id": "trace-1",
      "start_time": "2026-10-01T12:00:00Z",
      "end_time": "2026-10-01T12:00:00.812Z",
      "duration_ms": 812.0,
      "status": "error",
      "span_count": 5,
      "error_count": 1,
      "tokens": 1200,
      "cost_usd": 0.42,
      "models": ["gpt-4o"],
      "tags": ["prod"],
      "span_types": ["agent", "llm"],
      "scores": [{"name": "quality", "min": 0.2, "max": 0.9, "count": 3}],
      "first_error": {
        "span_id": "span-2",
        "name": "completion",
        "message": "model timeout"
      },
      "root": {
        "span_id": "span-1",
        "name": "agent",
        "span_type": "agent",
        "status": "error",
        "start_time": "2026-10-01T12:00:00Z",
        "end_time": "2026-10-01T12:00:00.812Z",
        "duration_ms": 812.0,
        "input_preview": "{\"prompt\":\"hello\"}",
        "input_truncated": false,
        "output_preview": null,
        "output_truncated": false
      }
    }
  ],
  "next_cursor": null,
  "total": 1,
  "total_capped": false,
  "segments_total": 4,
  "segments_pruned": 2,
  "segments_examined": 2,
  "hot_traces": 0
}
```

`total` is exact up to 10000; above that `total_capped` is true. Previews are
bounded to 512 bytes of display text; use
`GET /v1/traces/{tenant}/{namespace}/{trace}/spans/{span_id}/payload` for the
full input and output. Traces without a value sort last in both orders, and ties
are broken by `trace_id` ascending.

## Aggregate spans

```
POST /v1/spans/aggregate
```

```json
{
  "tenant_id": "acme",
  "namespace": "prod",
  "group_by": ["model"],
  "metrics": [
    "count",
    {"p95": {"field": "latency_ms"}},
    {"sum": {"field": "cost_usd"}}
  ],
  "filter": {
    "predicate": {
      "scope": "any",
      "path": "attributes.user_id",
      "op": "eq",
      "value": "u1"
    }
  },
  "limit": 100
}
```

`group_by` names span columns or materialized attribute paths. `metrics` accepts
`count`, `sum`, `avg`, `min`, `max`, `p50`, `p95`, and `p99`. A numeric metric
needs a numeric field.

The filter is optional. When set, it selects whole traces; every span of a
matching trace is aggregated. An indexed single-span `attributes.*` predicate
reads the segment `.columns` and hot Parquet directly for hot-only,
single-segment, multi-segment, and hot+cold layouts. Predicates or scopes that
need span attributes still hydrate matching traces from their packs; the direct
and fallback paths both return exact results, and legacy segments without a
summary or path index use the fallback.

Response:

```json
{
  "rows": [
    {
      "model": "gpt-4o",
      "count": 120,
      "p95_latency_ms": 812.0,
      "sum_cost_usd": 1.42
    }
  ],
  "scanned_segments": 4,
  "pruned_segments": 0
}
```

Metric aliases are `count`, `<agg>_<field>`, for example `p95_latency_ms`. A
dotted field keeps its dots in the alias, for example
`avg_attributes.score`. Percentiles are approximate.

Available span columns: `trace_id`, `span_id`, `span_type`, `name`, `status`,
`model`, `provider`, `start_time_ns`, `end_time_ns`, `latency_ms`, `cost_usd`,
`tokens_total`, and `error`. A declared `attributes.*` path with
`materialize: true` adds its own column.

## Path schema

```
GET /v1/namespaces/{tenant_id}/{namespace}/schema
```

Returns the inferred path schema for spans in one namespace. Ingestion observes
`Span.attributes` and records each path with its type, epoch, and index flags. A
path that changes type keeps its old segments; an incompatible change becomes
`json` and increments the conflict count.

Response:

```json
{
  "version": 2,
  "tenant_id": "acme",
  "namespace": "prod",
  "collection": "spans",
  "paths": {
    "attributes.user_id": {
      "path": "attributes.user_id",
      "field_type": "string",
      "nullable": true,
      "filterable": true,
      "sortable": true,
      "group_by": true,
      "full_text_search": false,
      "materialize": false,
      "strict": false,
      "declared": false,
      "max_indexed_bytes": 65536,
      "epoch": 1,
      "observations": 1,
      "conflicts": 0
    }
  },
  "truncated": false
}
```

`field_type` is `bool`, `i64`, `f64`, `timestamp`, `string`, `json`, or an array
such as `[]string`. Returns 404 only for an empty namespace. A namespace that
has spans but no observed or declared paths returns 200 with an empty `paths`
object.

### Declare paths

```
PUT /v1/namespaces/{tenant_id}/{namespace}/schema
```

```json
{
  "paths": {
    "attributes.user_id": {
      "field_type": "string",
      "filterable": true,
      "group_by": true,
      "strict": true
    }
  }
}
```

A new path requires `field_type`. Unspecified flags keep their inferred values.
Declared paths pin their type; an incompatible observed value increments
`conflicts` instead of changing the declared type.

Path declarations may start with `attributes`, `input`, or `output`. For
`POST /v1/traces/search`, however, span-scoped filter paths must start with
`attributes`; `input.*`, `output.*`, and non-attribute span paths return 400
because HTTP search never reads payload values. Trace-scoped filter paths start
with `trace`. The legacy library `TraceLakeReader::search_traces` accepts
payload filter paths and `TraceSearch.include_paths`; the HTTP search body has
no `include_paths` field and rejects it as unknown.

A `trace.*` path must declare a `rollup`:

```json
{
  "paths": {
    "trace.max_score": {
      "field_type": "f64",
      "rollup": {"max": {"source": "attributes.score"}}
    }
  }
}
```

`rollup` supports `root`, `max`, `min`, `sum`, and `count` over a span path.
The result is available as `trace.max_score` in filters and in the legacy
library's `include_paths` projections.

Set `"materialize": true` on an `attributes.*` path to write it as a Parquet
column during compaction. The path must have an ordered scalar type and no
`[]`. A materialized path can be used in span aggregation `group_by` and
metrics.

Set `"full_text_search": true` on an `attributes.*` path to include it in the
segment text index. A namespace with a path schema indexes only the paths that
set this flag. A namespace without a schema indexes every attribute.

Response: the updated `NamespaceSchema`.

## Tables

A table is a typed schema with a string primary key. One schema is registered
per tenant, namespace, and table. A compatible change becomes the next version.

Field names use letters, digits, `_`, `.`, or `-`, up to 128 bytes.

### Register a schema

```
PUT /v1/tables/{tenant_id}/{namespace}/{table}/schema
```

```json
{
  "version": 1,
  "table": "findings",
  "primary_key": "finding_id",
  "fields": [
    {"name": "finding_id", "field_type": "string", "required": true},
    {"name": "severity", "field_type": "string", "required": true},
    {"name": "confidence", "field_type": "f64", "required": false},
    {"name": "source", "field_type": "string", "required": true, "default": "manual"}
  ]
}
```

`field_type` is `string`, `i64`, `f64`, `bool`, `json`, or `timestamp`.
`timestamp` is an integer count of nanoseconds since the Unix epoch.

### List tables

```
GET /v1/tables/{tenant_id}/{namespace}
```

Response: `{"tables":["inspect_ai_samples"]}`. The list is the registered
schema directories of the namespace, sorted. An empty namespace returns an
empty list.

The body must include `version`, but the registry ignores its value and assigns
the next version. The `table` field must match the path.

Response: `{"table": "findings", "version": 2}`.

Compatible changes are: add an optional field, add a required field with a
default, drop a field, and change a field's type. A primary-key change returns
409. An added required field without a default returns 400.

A type change rewrites every stored segment of the table under the new type and
converts the values. Text converts to numbers when it parses, numbers convert to
text, booleans convert to 0 and 1, and integral floats convert to integers. A
value that cannot convert stops the migration before anything is written and
returns 400; the schema and data stay unchanged. A field that changes to or from
`json` accepts any value converted to `json`, and cannot convert an object or
array to a scalar.

### Read a schema

```
GET /v1/tables/{tenant_id}/{namespace}/{table}/schema
```

Response: the registered `TableSchema`, or 404.

### Write records

```
POST /v1/tables/{tenant_id}/{namespace}/{table}/records
```

```json
{
  "records": [
    {"finding_id": "f-1", "severity": "high", "confidence": 0.9}
  ]
}
```

Records are validated against the registered schema. Unknown fields, missing
required fields, and wrong types return 400.

Response: `{"written": 1}`.

### Read a record

```
GET /v1/tables/{tenant_id}/{namespace}/{table}/records/{record_id}
```

Response: the record's fields as one JSON object, or 404. The primary key is
always present.

### Delete a record

```
DELETE /v1/tables/{tenant_id}/{namespace}/{table}/records/{record_id}
```

Response: `{"deleted": true}` when a hot copy existed, `{"deleted": false}`
when only compacted copies existed. A tombstone is written either way.

### Query records

```
POST /v1/tables/{tenant_id}/{namespace}/{table}/query
```

```json
{
  "filter": {
    "and": [
      {"eq": {"field": "severity", "value": "high"}},
      {"ge": {"field": "confidence", "value": 0.5}}
    ]
  },
  "projection": ["severity", "confidence"],
  "limit": 100
}
```

Filters are `and`, `or`, `eq`, `gt`, `ge`, `lt`, and `le`. A comparison matches
only when the field is present and not null. A filter or projection that names
an undeclared field, or uses a value of the wrong type, returns 400 before any
segment is read.

Response:

```json
{
  "records": [
    {"finding_id": "f-1", "severity": "high", "confidence": 0.9}
  ],
  "scanned_segments": 1,
  "pruned_segments": 0
}
```

The primary key is always included. Rows are sorted by primary key and capped
at `limit`.

### Aggregate records

```
POST /v1/tables/{tenant_id}/{namespace}/{table}/aggregate
```

The body and response match span aggregation, without a `filter`. A body with a
filter returns 400 because path filters are supported for span aggregation
only. Records with a tombstone are excluded, including from old column files.

## Ingest evals

```
POST /v1/evals
```

```json
{
  "tenant_id": "acme",
  "namespace": "evals",
  "log": {
    "eval": {
      "eval_id": "eval-1",
      "task": "gsm8k",
      "model": "openai/gpt-4o"
    },
    "samples": [
      {
        "id": "17",
        "epoch": 1,
        "input": "What is 2 + 2?",
        "target": "4",
        "output": {"completion": "4"},
        "scores": {"accuracy": {"value": "C"}},
        "metadata": {"trace_id": "trace-17"},
        "model_usage": {"openai/gpt-4o": {"total_tokens": 15}},
        "completed_at": "2026-10-01T12:00:02Z"
      }
    ]
  }
}
```

`log` is an inspect-ai eval log in JSON form, as produced by
`inspect log dump`. The endpoint registers or evolves `inspect_ai_samples` to
the current schema, then writes one row per sample. An empty `samples` list is
accepted and writes zero rows, so cancelled runs still have a namespace.

`sample_id` is `{eval_id}:{id}@{epoch}` so two eval runs with the same sample
ids keep both rows. `sample_label` is the original `{id}@{epoch}`. `status` is
`error` when the sample has an error, otherwise `success`. The typed `score`
column uses the first scorer by name. Inspect pass, fail, and partial sentinels
(`C`, `I`, `P`) map to 1.0, 0.0, and 0.5. The full scorer map stays in the
`scores` JSON column.

Response: `{"written": 1, "table": "inspect_ai_samples"}`.

To load Evaris eval runs, including zstd-compressed `.eval` archives, use
`examples/evaris-evals/ingest.py`; see [deploy.md](deploy.md#load-evaris-eval-logs)
and [examples/evaris-evals/README.md](../examples/evaris-evals/README.md).

## Retention

```
POST /v1/retention
```

```json
{"tenant_id": "acme", "namespace": "prod", "before": "2026-09-01T00:00:00Z"}
```

Deletes every trace whose latest span, hot or compacted, starts before
`before`. Writes tombstones so compacted copies stay hidden until compaction
rewrites them. Response: `{"deleted_traces": 12}`. A trace with any span at or
after `before` is kept whole. A read-only process returns 503.

## Compact

```
POST /v1/compact
```

Compacts spans and records written since the last run, applies tombstones, and
rewrites segments that still hold deleted rows.

Response:

```json
{"segments": ["segment-000003"], "record_segments": ["segment-000004"]}
```

A run with no new data and no deleted rows returns empty lists. A segment that
becomes empty is removed from its manifest. A read-only process returns 503.

## Data types

### Span

| Field | Type | Required | Notes |
|---|---|---|---|
| `tenant_id` | string | yes | Key segment |
| `namespace` | string | yes | Key segment |
| `trace_id` | string | yes | Key segment |
| `span_id` | string | yes | Key segment |
| `parent_span_id` | string or null | no | No referential check |
| `span_type` | enum | yes | See below |
| `name` | string | yes | Indexed as text |
| `start_time` | timestamp | yes | Must be non-negative |
| `end_time` | timestamp or null | no | Used for latency |
| `status` | enum | yes | `ok`, `error`, `timeout` |
| `attributes` | JSON | no | Defaults to null |
| `input` | JSON or null | no | Indexed as text |
| `output` | JSON or null | no | Indexed as text |
| `tokens` | object or null | no | `prompt`, `completion`, `total` as u32 |
| `cost_usd` | number or null | no | |
| `model` | string or null | no | |
| `provider` | string or null | no | |
| `error` | string or null | no | Indexed as text |
| `tags` | string array | no | Empty by default |
| `scores` | score array | no | Empty by default |

`SpanType` is `llm`, `tool`, `retriever`, `agent`, `chain`, `eval`, `system`, or
`{"custom":"name"}`. `SpanStatus` is `ok`, `error`, or `timeout`. A score is
`{"name":"quality","value":0.8}`.

Null `attributes` and empty `tags` or `scores` are omitted from a serialized
span. A client must treat a missing field as null or empty.

### Path filter

```json
{
  "and": [
    {"predicate": {"scope": "any", "path": "attributes.user_id", "op": "eq", "value": "u1"}},
    {"not": {"predicate": {"scope": "trace", "path": "trace.has_error", "op": "eq", "value": true}}}
  ]
}
```

A node is one of:

- `{"predicate": {...}}`
- `{"and": [ ... ]}` with at least one child
- `{"or": [ ... ]}` with at least one child
- `{"not": {...}}`

A predicate has `scope`, `path`, `op`, and optional `value`.

Scopes: `span`, `root`, `any`, `all`, `trace`. The default is `any`.

Operators:

| Operator | Value | Meaning |
|---|---|---|
| `eq`, `ne` | scalar | Equality or inequality |
| `gt`, `ge`, `lt`, `le` | scalar | Ordered comparison |
| `in` | array of scalars | Any listed value |
| `exists` | none | Path is present |
| `contains_any` | array of scalars | Any element matches |
| `contains_all` | array of scalars | Every element matches |
| `text` | string | Case-insensitive token match |

For HTTP trace search, span-scoped paths must start with `attributes`; payload
paths are rejected with 400. Trace-scoped paths start with `trace`. Declarations
and the legacy library search also permit `input` and `output` span paths.

The trace view exposes:

| Path | Type |
|---|---|
| `trace.trace_id` | string |
| `trace.span_count` | i64 |
| `trace.status` | string |
| `trace.error` | string or null |
| `trace.error_count` | i64 |
| `trace.has_error` | bool |
| `trace.models` | string array |
| `trace.span_types` | string array |
| `trace.tool_calls` | i64 |
| `trace.total_cost` | f64 |
| `trace.total_tokens` | i64 |
| `trace.duration_ms` | i64 |
| `trace.max_latency_ms` | i64 |
| `trace.max_score` | f64 or null |
| `trace.min_score` | f64 or null |
| `trace.attributes.*` | Root span attributes |

A declared `trace.*` rollup adds its own field.

### Table schema

| Field | Type | Notes |
|---|---|---|
| `version` | u32 | Required in the body; the registry assigns the stored value |
| `table` | string | Must match the path |
| `primary_key` | string | Must name a string field |
| `fields` | field array | At least one |

A field is `{"name":"...","field_type":"...","required":true|false,"default":...}`.
`default` is optional and applies when a record or an older pack omits the
field.

### Record filter

```json
{
  "and": [
    {"eq": {"field": "severity", "value": "high"}},
    {"ge": {"field": "confidence", "value": 0.5}}
  ]
}
```

A node is `and`, `or`, `eq`, `gt`, `ge`, `lt`, or `le`. `and` and `or` take an
array of nodes. A comparison takes `field` and `value`.

### Aggregate request

| Field | Type | Default |
|---|---|---|
| `group_by` | string array | empty |
| `metrics` | metric array | `["count"]` |
| `filter` | path filter | absent. Span aggregation only. |
| `limit` | integer | 100 |

A metric is `"count"` or an object such as `{"p95":{"field":"latency_ms"}}`.

### Aggregate response

| Field | Type |
|---|---|
| `rows` | array of objects |
| `scanned_segments` | integer |
| `pruned_segments` | integer |

Each row holds one key per `group_by` field and one key per metric alias.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `TRACELAKE_ADDR` | `127.0.0.1:8080` | Bind address |
| `TRACELAKE_API_TOKEN` | unset | Admin bearer token |
| `TRACELAKE_TENANT_TOKENS` | unset | Tenant-scoped tokens |
| `TRACELAKE_READ_ONLY` | `false` | Open the hot store for reads |
| `TRACELAKE_STORE` | `local` | `local`, `s3`, or `gcs` |
| `TRACELAKE_DATA_DIR` | `./tracelake-data` | Local store root |
| `TRACELAKE_BUCKET` | unset | S3 or GCS bucket |
| `TRACELAKE_REGION` | provider default | S3 region |
| `TRACELAKE_ENDPOINT` | unset | S3-compatible endpoint |
| `TRACELAKE_PREFIX` | `tracelake` | Prefix for remote hot and segment paths |
| `TRACELAKE_QUERY_TIMEOUT_MS` | `30000` | Read timeout |
| `TRACELAKE_TENANT_CONCURRENCY` | `16` | Concurrent reads per tenant |
| `TRACELAKE_TENANT_RATE` | `0` | Reads and ingest per second per tenant; `0` disables |
| `TRACELAKE_COMPACT_INTERVAL_MS` | `30000` | Background compaction interval; `0` disables |
| `TRACELAKE_COMPACT_MAX_SPANS` | `100000` | Spans per segment; `0` is unbounded |
| `TRACELAKE_COMPACT_MAX_SEGMENTS` | `8` | Segments per pass; `0` is unbounded |
| `TRACELAKE_SEGMENT_TIER` | `hot` | Tier on new segments: `hot`, `warm`, or `cold` |
| `TRACELAKE_PACK_CACHE` | unset | Local cache for hot and warm pack blocks |
| `TRACELAKE_UI_DIR` | `tracelake-ui/dist` | Directory of the built web viewer |
| `TRACELAKE_OTLP_TENANT` | unset | Default OTLP tenant when a resource names none |
| `TRACELAKE_OTLP_NAMESPACE` | unset | Default OTLP namespace when a resource names none |
| `TRACELAKE_OTLP_SPANS_PER_SECOND` | `0` | OTLP spans per second per tenant; `0` disables |
| `TRACELAKE_OTLP_BURST_SPANS` | `0` | OTLP burst per tenant; `0` means one second's worth |
| `TRACELAKE_MANIFEST_LEASE_MS` | `30000` | Local store manifest lock lease |
| `TRACELAKE_ORPHAN_GRACE_MS` | `900000` | Local store age before deleting unreferenced files |
| `TRACELAKE_SEARCH_TABLE_CACHE_BYTES` | `536870912` | Search summary table cache |
| `TRACELAKE_SEARCH_VALUES_CACHE_BYTES` | `268435456` | Decoded attribute value cache |

S3 and GCS use the provider credential chain (`AWS_*` or `GOOGLE_*`). The server
does not read access keys from its own settings.

## Example session

```bash
curl -sS localhost:8080/v1/spans -H 'content-type: application/json' \
  -d '{"spans":[{"tenant_id":"acme","namespace":"prod","trace_id":"t-1",
       "span_id":"s-1","parent_span_id":null,"span_type":"llm","name":"run",
       "start_time":"2026-10-01T12:00:00Z","end_time":null,"status":"ok",
       "input":null,"output":null,"tokens":null,"cost_usd":null,"model":null,
       "provider":null,"error":null}]}'

curl -sS localhost:8080/v1/traces/acme/prod/t-1 | jq '.spans | length'

curl -sS localhost:8080/v1/traces/search -H 'content-type: application/json' \
  -d '{"tenant_id":"acme","namespace":"prod","status":"error","limit":10}'

curl -sS -X POST localhost:8080/v1/compact
```

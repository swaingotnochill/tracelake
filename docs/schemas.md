# Schemas

TraceLake has two schema systems because it stores two kinds of data.

A **span path schema** is inferred from the JSON in `Span.attributes`. It makes
custom fields filterable and projectable without declaring a full span shape. A
**table schema** is declared for typed records: eval samples, findings, and
other side data.

The split is deliberate. Trace data is messy and changes shape. Side data has a
known shape and benefits from validation at the write boundary.

## Span paths

### Path grammar

A path addresses one value inside a span's JSON:

```text
attributes.user_id
attributes["user.id"]
input.messages[].content
input.messages[0].content
output.usage.total_tokens
```

- A bare key is `[A-Za-z_][A-Za-z0-9_-]*`.
- `[]` and `[*]` both mean "any array element". The canonical form is `[]`.
- A scalar comparison on a wildcard path means "any element matches".
- `contains_any` and `contains_all` are explicit array operators.
- The maximum path is 256 bytes and 16 segments.
- Paths are case-sensitive. The parser canonicalises the text form.

The roots are `attributes`, `input`, `output`, and `trace`. The first three read
the span. `trace` reads the derived trace view.

### Type inference

Ingestion observes `Span.attributes` and records each path with a type.

| JSON value | Inferred type |
|---|---|
| `null` | None. Null does not establish a type. |
| Boolean | `bool` |
| Integer in `i64` range | `i64` |
| Integer above `i64::MAX` | `json` |
| Other number | `f64` |
| String | `string` |
| Homogeneous array | `[]T` |
| Mixed array | `json` |
| Object | `json`, and its leaves are still extracted as their own paths |

Every path is nullable.

`i64` and `f64` widen to `f64`. Any other conflict becomes `json`. A string,
number, or bool that changes to another family increments the conflict count
and moves the type to `json`; older segments keep their own type.

`timestamp` is never inferred. Declare it.

### Type epochs

A path has a current type and an epoch. A numeric widening bumps the epoch
without a conflict. An incompatible change becomes `json` and increments the
conflict count.

A declared path pins its type. An incompatible observed value increments
`conflicts` instead of changing the declared type. A numeric widening such as
`i64` to `f64` is not counted as a conflict and leaves the declared type alone.
A path declared `strict` is recorded as strict, but the current ingest path
still accepts the span and records the conflict; it does not reject the write.

Old segments keep the type they were written with. The manifest carries per-path
bounds with the type they were computed from, so a query never compares bounds
across a type change. A typed comparison on a segment whose path type cannot
hold the value prunes the segment. A `json` or array path never prunes on a
typed comparison.

### What gets indexed

Compaction writes a `.paths` file per segment. It holds, per path:

- Presence for every document (span) where the path exists.
- Typed scalar values for `bool`, `i64`, `f64`, `timestamp`, and `string`.
- Presence only for `json`, array, and mixed paths.

At most 512 paths are indexed per segment. Beyond that the index is marked
truncated. A truncated index still prunes on the bounds of paths it did index.
A missing path cannot prune a truncated index or a segment written before the
index existed.

The manifest carries per-path min and max bounds and two flags:
`paths_indexed` and `paths_truncated`.

### Declarations

A declaration is optional. It pins a type, enables an index feature, or defines
a trace rollup.

```json
{
  "paths": {
    "attributes.user_id": {
      "field_type": "string",
      "filterable": true,
      "sortable": true,
      "group_by": true,
      "full_text_search": false,
      "materialize": false,
      "strict": true,
      "max_indexed_bytes": 65536
    }
  }
}
```

| Flag | Effect |
|---|---|
| `filterable` | Recorded in the schema. The current filter path does not enforce it. |
| `sortable` | Recorded. There is no sort surface yet. |
| `group_by` | Recorded. Aggregation checks that the column exists, not the flag. |
| `full_text_search` | The path enters the segment Tantivy index |
| `materialize` | The path becomes a Parquet column at compaction |
| `strict` | Marks the path strict. A mismatch is recorded as a conflict; the write is not rejected today. |
| `max_indexed_bytes` | Byte budget recorded for one indexed string value. The current index builder does not apply it. |

A new path requires `field_type`. An existing path keeps its inferred flags
unless the declaration changes them.

`materialize` applies only to `attributes.*` paths with an ordered scalar type
and no `[]`. The column is appended to `.columns` on the next compaction.

`full_text_search` applies only to `attributes.*`. A namespace with a path
schema indexes only the paths that set it. A namespace without a schema indexes
every attribute, which preserves the pre-declaration behavior.

### Trace view and rollups

The trace view is computed at query time from the trace's spans. It exposes:

```text
trace.trace_id
trace.span_count
trace.status
trace.error
trace.error_count
trace.has_error
trace.models
trace.span_types
trace.tool_calls
trace.total_cost
trace.total_tokens
trace.duration_ms
trace.max_latency_ms
trace.max_score
trace.min_score
trace.attributes.*
```

A declared `trace.*` path adds a computed field:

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

`rollup` supports `root`, `max`, `min`, `sum`, and `count`. The source is a span
path. `root` takes the value from the root span; the others fold across spans.

The distinction matters. Without a rollup, `scope = any` answers "does any span
match?" It does not answer "is the trace maximum below 0.5?" Use a rollup for
the second question.

### Query semantics

A path filter is a tree of predicates. Each predicate has a scope, a path, an
operator, and an optional value.

| Scope | Meaning |
|---|---|
| `span` | The span itself. In trace search it behaves like `any`. |
| `root` | The trace's root span |
| `any` | At least one span matches |
| `all` | Every span matches |
| `trace` | A field on the derived trace view |

Operators: `eq`, `ne`, `gt`, `ge`, `lt`, `le`, `in`, `exists`, `contains_any`,
`contains_all`, and `text`.

Evaluation order:

1. Validate the tree before any read.
2. Prune segments whose manifest bounds cannot match.
3. Use the path index for a single span-scoped predicate, or the whole index for
   a composite tree.
4. Fall back to an exact pack scan for `root`, `all`, `trace`, negation,
   `contains_*`, text on a non-indexed path, or a truncated index.
5. Merge hot spans last and test the complete trace.

A path filter selects whole traces. Structural filters then select which spans
inside those traces matched. That is why a trace can match a filter and still
report fewer matched spans than its total.

`text` matches query tokens case-insensitively. A single-token `attributes.*`
predicate can use the segment JSON text index when the path was declared
`full_text_search: true`. Multi-token predicates and other roots scan exact
values.

Projection with `include_paths` returns deduplicated values per trace. A
span-scoped path collects values from every span of the trace, not only the
spans that matched the structural filters. A `trace.*` path returns the derived
value once.

## Tables

### Shape

A table has a name, a version, a string primary key, and typed fields.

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

| Type | JSON value | Stored in a pack |
|---|---|---|
| `string` | string | Length-prefixed UTF-8 |
| `i64` | integer | 8 bytes, little-endian |
| `f64` | number | 8 bytes, IEEE 754 bits |
| `bool` | boolean | 1 byte |
| `json` | object, array, or scalar except null | Length-prefixed JSON |
| `timestamp` | integer | 8 bytes, nanoseconds since the Unix epoch |

The primary key must be a `string` field. Its value is the record's identity:
the storage key suffix and the pack directory entry both come from it. A record
carries no separate id field.

### Validation

Records are validated at two write boundaries: `put_records` and
`encode_record_pack`. Unknown fields, missing required fields, and wrong types
are rejected before any write. Reads trust the schema.

`validate_shape` runs on construction and again when a stored schema is loaded.
A hand-edited schema object is rejected before it reaches a query.

### Evolution

| Change | Allowed | How old records read |
|---|---|---|
| Add an optional field | yes | Field absent |
| Add a required field with a default | yes | The default |
| Add a required field without a default | no | Earlier records cannot satisfy it |
| Drop a field | yes | Field absent from the current schema |
| Change a field's type | yes | Segments are rewritten and values converted |
| Change the primary key | no | Record identity would change |

A type change is a migration, not a metadata edit. The registry reads every
segment of the table under the new schema, converts each value, and stages the
result before writing. A value that cannot convert stops the migration before
any write, so a failed change leaves the table and schema untouched.

Conversion rules:

- Text that parses as a number becomes a number.
- A number becomes text.
- A boolean becomes 0 or 1.
- An integral float becomes an integer.
- Any scalar, object, or array becomes `json`.
- An object or array cannot become a scalar.

Until the next compaction, hot rows written under the old type are converted on
read and again when a pack is written. Packs written before the change are
converted on read by the same rules.

A pack stores its own field names and types. A reader maps by name, skips fields
the current schema dropped, and fills declared defaults for fields the pack
predates. A field whose stored type differs from the declared type is reported
only when that field is read.

### Query

A record query has one filter tree, a projection, and a limit.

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
only when the field is present and not null.

The query validates fields and value types once, before any segment read. It
then prunes each segment with the per-field bounds, decodes only the needed
fields plus the primary key, merges hot records last, sorts by primary key, and
truncates to the limit.

`scanned_segments` and `pruned_segments` report what the planner did. A point
lookup checks each segment's bloom filter before reading a pack.

### Stats and pruning

Compaction writes per-field bounds into the table manifest:

- `i64` bounds for `i64` and `timestamp`.
- `f64` bounds for `f64`.
- Byte bounds for `string`.
- Up to 64 distinct values for low-cardinality string fields.

A field without bounds never prunes. A segment pruned by a filter cannot contain
a matching record. A property test pins that law.

### Storage

A table lives under `{segment_path}/{tenant}/{namespace}/tables/{table}/` with
one `schema.json`, one `manifest.json`, and one set of segment files per
compaction. The formats are in [storage.md](storage.md).

## inspect-ai eval logs

`POST /v1/evals` registers `inspect_ai_samples` if needed, flattens an inspect-ai
log, and writes one row per sample. The adapter is an ingest factory; storage
and query contain no eval-specific code.

| Column | Type | Source |
|---|---|---|
| `sample_id` | string | `{eval_id}:{id}@epoch`, unique across eval runs |
| `sample_label` | string | Original `{id}@{epoch}` label |
| `eval_id`, `task`, `model` | string | Eval header |
| `epoch` | i64 | Sample |
| `status` | string | `error` when the sample has an error, else `success` |
| `error` | string | Sample error |
| `scorer`, `score` | string, f64 | First scorer by name, or the named one |
| `total_tokens` | i64 | Sum of `model_usage.*.total_tokens` |
| `total_time_s` | f64 | `total_time` |
| `completed_at` | timestamp | `completed_at` as nanoseconds |
| `trace_id` | string | `metadata.trace_id` when present |
| `input`, `target`, `output` | json | Sample fields when present |
| `scores` | json | Full scorer map, including answers and explanations |

Inspect pass, fail, and partial sentinels (`C`, `I`, `P`) map to 1.0, 0.0, and
0.5. A numeric string parses as a number.

## Limits

| Limit | Value |
|---|---|
| Path length | 256 bytes |
| Path segments | 16 |
| Extracted paths per span | 1,024 |
| Extraction depth | 16 |
| Paths per namespace schema | 10,000 |
| Indexed paths per segment | 512 |
| Values per indexed path | 10,000 |
| Decoded paths per index | 4,096 |
| Default indexed string bytes | 64 KiB |
| Maximum declared indexed string bytes | 1 MiB |
| Array nesting in a declared type | 4 |
| Field name | 128 bytes |
| Distinct values in record stats | 64 |

A limit that is reached truncates instead of failing the write. A table schema
shape that fails validation is the exception: it returns an error.

## Measured cost

Record query cost and span aggregation cost depend on pruning and projection
more than on the store. The measurements are in
[benchmarks.md](benchmarks.md#record-and-schema-workloads).

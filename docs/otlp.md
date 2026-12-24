# OTLP over HTTP

TraceLake takes traces from any OpenTelemetry SDK or collector over OTLP/HTTP.
An exporter pointed at `/otlp/v1/traces` needs no TraceLake client library:
the server maps each OTLP span to a TraceLake span, using the OpenTelemetry
GenAI semantic conventions for models, tokens, and messages, and a few
`tracelake.*` attributes for what those conventions do not cover.

```
POST /otlp/v1/traces
```

## Sending spans

With the Python SDK and its standard OTLP/HTTP exporter:

```python
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

provider = TracerProvider(resource=Resource.create({
    "service.name": "support-agent",
    "tracelake.tenant": "acme",
    "tracelake.namespace": "support",
}))
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(
    endpoint="http://127.0.0.1:8080/otlp/v1/traces",
    headers={"Authorization": "Bearer <token>"},  # only when tokens are configured
)))
trace.set_tracer_provider(provider)
```

A collector uses its `otlphttp` exporter with
`traces_endpoint: http://127.0.0.1:8080/otlp/v1/traces`.

## Request and response

| Part | Value |
|------|-------|
| Body | An `ExportTraceServiceRequest` |
| `Content-Type` | `application/x-protobuf` (also `application/protobuf`) or `application/json` (OTLP/JSON); parameters such as `charset` are ignored |
| `Content-Encoding` | `gzip`, or none |
| Size | At most 32 MiB as sent and 32 MiB once decompressed; a larger body gets 413 |
| Work | Decompressing, decoding, and mapping run on blocking threads, four requests at a time; further requests wait, which bounds the memory a burst of large bodies can take (measured: 24 or 64 concurrent gzip bombs of 64 KB that inflate to 64 MiB each all got 413, with the server's resident memory peaking at 261 and 170 MB and staying there, and a small export sent during the burst answered in 0.2 to 0.4 s) |

OTLP/JSON is read as the OTLP specification and the proto3 JSON mapping
allow it, so the output of any conforming encoder is accepted:

- trace and span ids are hex strings (either case); bytes values are base64;
- keys may be lowerCamelCase (`startTimeUnixNano`) or the original
  snake_case (`start_time_unix_nano`);
- a missing field and `null` both mean the default: an empty list, 0, or
  an empty string; `{"arrayValue": {}}` is an empty array;
- integers of every width (`startTimeUnixNano`, `intValue`, `flags`, the
  dropped counts) may be numbers or decimal strings;
- doubles may be numbers or strings, including `"NaN"`, `"Infinity"`, and
  `"-Infinity"`;
- enums (`kind`, `status.code`) may be integers or their names
  (`"SPAN_KIND_CLIENT"`).

An OTLP/JSON body may be nested at most 128 JSON levels deep, the JSON
parser's limit. That allows 39 arrays nested in one attribute value (fewer
kvlists, which take more JSON levels each). A deeper body is refused with
400, while protobuf decodes up to 47 nested arrays, which are then stored and
flattened as described below. Both figures were measured.

A span whose trace, span, parent, or link id is not a hex string is
rejected alone, like a span whose id has the wrong length; its ids are quoted
as sent in `partial_success`. Any other value of the wrong type (a string
where an object belongs, a fraction in an integer) refuses the whole request
with 400 and names the path of the value.

The response is an `ExportTraceServiceResponse` in the request's encoding.
When every span was stored it is empty (`{}` in JSON). When some spans were
rejected the status is still 200 and the response carries
`partial_success`:

```json
{"partialSuccess": {"rejectedSpans": "3", "errorMessage": "3 of 100 spans rejected: ..."}}
```

`rejectedSpans` is an int64, so OTLP/JSON writes it as a string.

| Status | When | Body |
|--------|------|------|
| 200 | Stored, possibly with `partial_success` | `ExportTraceServiceResponse` |
| 400 | The body is not gzip, protobuf, or OTLP/JSON as declared | error |
| 401 | Tokens are configured and the request has none, or an unknown one | empty |
| 403 | A read-only token | empty |
| 413 | Body over 32 MiB as sent (plain-text body) or once decompressed (error body) | see left |
| 415 | Another `Content-Type` or `Content-Encoding` | error; JSON when the `Content-Type` itself is refused |
| 429 | The tenant is over its span rate; `Retry-After` is set | error |
| 500 | The hot store could not be read when the server started, for example because one of its files is missing (the reason is in the server log); no `Retry-After`, since only a restart helps. A span the server cannot decode is not such a failure: it is set aside and everything else is served (see [Unreadable spans](api.md#unreadable-spans) in the API guide) | error |
| 503 | The server cannot write: read-only, or its hot store is still loading after a start; `Retry-After: 5` | error |

An error body is `{"error": "..."}` for a JSON request and a
`google.rpc.Status` (`code`, `message`) for a protobuf request. A request
that fails stores nothing. The OpenTelemetry exporters retry on 429 and 503.

## Tenant and namespace

Each `ResourceSpans` is stored in one tenant and namespace, taken from its
resource attributes:

| Field | First | Then | Then |
|-------|-------|------|------|
| Tenant | `tracelake.tenant` | `service.namespace` | `TRACELAKE_OTLP_TENANT` |
| Namespace | `tracelake.namespace` | `service.name` | `TRACELAKE_OTLP_NAMESPACE` |

Only non-empty string values count. When none gives a tenant or a namespace,
that resource's spans are rejected (reported in `partial_success`), and the
other resources of the request are stored. Tenant and namespace follow the
same rules as everywhere in TraceLake: not empty, no `/` or `\\`, no control
characters, not `.` or `..`, at most 1,024 bytes; a span whose tenant or
namespace breaks them is rejected.

Tokens (see [the API's authentication](api.md)) decide before the resource:

- **Tenant token**: the token's tenant takes precedence. Every span of the
  request is stored in the token's tenant, whatever the resource says:
  `tracelake.tenant`, `service.namespace`, and `TRACELAKE_OTLP_TENANT` are
  not used to choose the tenant. A resource that names another tenant in
  `tracelake.tenant` is accepted like any other and its spans go to the
  token's tenant; a tenant token never writes to another tenant. The
  resource's own value stays readable in `attributes.resource.tracelake.tenant`.
- **Read-only tenant token**: 403.
- **Admin token**, or a server without tokens: the resource decides.

## Mapping

| OTLP | TraceLake span |
|------|----------------|
| `trace_id` (16 bytes) | `trace_id`, 32 lower-case hex digits |
| `span_id` (8 bytes) | `span_id`, 16 lower-case hex digits |
| `parent_span_id` | `parent_span_id`; empty or all zero means a root (`null`) |
| `name` | `name` |
| `start_time_unix_nano`, `end_time_unix_nano` | `start_time`, `end_time`, to the nanosecond |
| `status.code` = `STATUS_CODE_ERROR` | `status` `error`; `UNSET` and `OK` give `ok` |
| `status.message`, else the last `exception` event's `exception.type` and `exception.message` | `error` (`"<type>: <message>"`, or whichever exists), for error spans only |
| `gen_ai.operation.name` `chat`, `text_completion` / `execute_tool` / `embeddings` / `invoke_agent` | `span_type` `llm` / `tool` / `retriever` / `agent` |
| else `tracelake.span_type` (`llm`, `tool`, `retriever`, `agent`, `chain`, `eval`, `system`, `custom:<name>`) | `span_type`; another value falls through |
| else span kind `SERVER`, `CLIENT`, `PRODUCER`, `CONSUMER` / `INTERNAL`, `UNSPECIFIED` | `span_type` `system` / `chain` |
| `gen_ai.request.model` | `model` |
| `gen_ai.provider.name`, else the older `gen_ai.system` | `provider` |
| `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens` | `tokens.prompt`, `tokens.completion`; `total` is their sum; a missing one counts 0 |
| `gen_ai.input.messages`, `gen_ai.output.messages` | `input`, `output` |
| `tracelake.cost_usd` | `cost_usd` |
| `tracelake.score.<name>` | one `scores` entry `{"name": "<name>", "value": ...}` each, in attribute order |
| `tracelake.tags` | `tags` |
| every other span attribute | `attributes`, nested by dots |
| resource attributes | `attributes.resource`, nested by dots |
| scope, kind, trace state, events, links, dropped counts | `attributes.otel` |

Details of the fields:

- **Span type.** `gen_ai.operation.name` decides when it is one of the five
  values above; other operations (`create_agent`, `generate_content`, ...)
  fall through to `tracelake.span_type`, then to the span kind. The span
  kind alone never gives `agent`, `tool`, `llm`, or `retriever`: a span
  that crosses a process boundary (`SERVER`, `CLIENT`, `PRODUCER`,
  `CONSUMER`) is `system`, any other is `chain`. The fetch API
  shows a custom type as `{"custom": "<name>"}` and search as
  `custom:<name>`.
- **Messages.** A string that holds a JSON array or object (what the Python
  GenAI instrumentations send) no more than 32 levels deep is stored parsed; any other string is stored as
  text; an array or kvlist value is stored as JSON.
- **Numbers.** A missing token count is 0. A present one must be an integer
  from 0 to 4,294,967,295, and so must their sum, since TraceLake stores all
  three as 32-bit counts; otherwise `tokens` is left empty and both counts
  stay in `attributes`.
  `tracelake.cost_usd` and scores take a number or a string holding one, and
  must be finite. `tracelake.tags` takes an array of strings or a
  comma-separated string (blank items are dropped).
- **Not kept.** Span and link `flags`, the schema URLs of resources and
  scopes, and the status message of a span that is not an error. A span
  kind outside the six OTLP values is stored as `unspecified` (and typed by
  the rules above as such).
- **Which keys are consumed.** An attribute that filled a field above is not
  repeated in `attributes`. `gen_ai.operation.name` is the exception and
  stays, because the span type keeps less than it says (`chat` and
  `text_completion` are both `llm`). `tracelake.span_type` stays when the
  operation name decided the type, and `gen_ai.system` when
  `gen_ai.provider.name` gave the provider. A value that cannot fill its
  field (a cost of `"cheap"`, a token count of `-1`) stays in `attributes`
  and the field is left empty.

### Attributes

Attribute values become JSON: strings, booleans, and doubles as they are (NaN
and infinities as the strings `"NaN"`, `"Infinity"`, and `"-Infinity"`, as
OTLP/JSON writes them, since JSON has no such numbers); int64 as a number, or as a decimal string beyond
±2^53, where JSON numbers stop being exact; bytes as a base64 string; an array
as an array; a kvlist as an object with its keys as they are.

Keys are nested at their dots: `gen_ai.response.id` is stored as
`attributes.gen_ai.response.id`, that is
`{"gen_ai": {"response": {"id": ...}}}`, so the search API's path filters and
the viewer see a tree. Three rules keep this lossless:

- A key never nests below a prefix that is itself a key. With `a` = 1 and
  `a.b` = 2 the result is `{"a": 1, "a.b": 2}`; with `x.a` = 1 and
  `x.a.b` = 2 it is `{"x": {"a": 1, "a.b": 2}}`.
- A key with an empty segment (`a..b`, `.a`, `a.`), or with more than 32
  segments, stays flat at the top.
- A span attribute whose first segment is `resource` or `otel` stays flat
  at the top (`"otel.note"`), so it never mixes with the two objects the
  mapping fills.

When a key repeats, the last value wins.

Search filters address these values by path (see "Custom filter" in
[the API reference](api.md)). A path has at most 16 segments. Values nested
deeper are stored and returned but cannot be named by a filter path.

`attributes.otel` holds what OTLP sent beyond attributes:

| Key | Value | Present |
|-----|-------|---------|
| `span_kind` | `unspecified`, `internal`, `server`, `client`, `producer`, or `consumer` | always |
| `scope` | `{"name", "version", "attributes"}` of the instrumentation scope | when any is set; each key only when set |
| `trace_state` | the W3C trace state | when set |
| `events` | `[{"name", "time", "attributes", "dropped_attributes_count"}]` | when the span has events |
| `links` | `[{"trace_id", "span_id", "trace_state", "attributes", "dropped_attributes_count"}]`, ids in hex | when the span has links |
| `dropped_attributes_count`, `dropped_events_count`, `dropped_links_count` | counts | when above 0 |
| `truncated` | `[{"key", "original_bytes"}]`, see below | when a value was cut |
| `flattened` | `[{"key", "depth"}]`, see below | when a value was too deep |

Event times are RFC 3339 in UTC with as many fraction digits as they need
(none, 3, 6, or 9), like the span times. Inside an event or link, `time`,
`trace_state`, `attributes`, and `dropped_attributes_count` are left out
when unset, empty, or 0.

### Values over 1 MiB or 32 levels deep

Every attribute value nested more than 32 levels deep (arrays and objects,
kvlists included) is replaced by its JSON text and listed in
`attributes.otel.flattened` with its key and depth. With keys nested at most
32 levels, this keeps every stored span well inside the 128 levels TraceLake's
JSON reader accepts, so a span that is stored can always be read back,
searched, compacted, and loaded after a restart.

Every attribute value (resource, span, scope, event, and link attributes, the
messages included) larger than 1 MiB (1,048,576 bytes) is cut down to 1 MiB. A
string is measured in UTF-8 bytes and cut at a character boundary; an array
or kvlist is measured by its JSON text and replaced by that text cut the same
way. The cut is made before the mapping, so a messages value that was cut is
stored as text. Each cut is listed in `attributes.otel.truncated` with its
key (prefixed `resource.`, `scope.`, `events[<i>].`, or `links[<i>].`
when it is not a span attribute) and its size before the cut. The 32 MiB
request limit bounds a span's total size.

### Example

A chat span from the Python SDK with the GenAI conventions, in OTLP/JSON:

```json
{"resourceSpans": [{
  "resource": {"attributes": [
    {"key": "service.name", "value": {"stringValue": "support-agent"}},
    {"key": "tracelake.tenant", "value": {"stringValue": "acme"}},
    {"key": "tracelake.namespace", "value": {"stringValue": "support"}}]},
  "scopeSpans": [{"scope": {"name": "support-agent", "version": "0.3.0"}, "spans": [{
    "traceId": "5b8efff798038103d269b633813fc60c",
    "spanId": "eee19b7ec3c1b174",
    "parentSpanId": "eee19b7ec3c1b173",
    "name": "chat gpt-4o",
    "kind": 3,
    "startTimeUnixNano": "1795608000100000000",
    "endTimeUnixNano": "1795608001600000000",
    "attributes": [
      {"key": "gen_ai.operation.name", "value": {"stringValue": "chat"}},
      {"key": "gen_ai.request.model", "value": {"stringValue": "gpt-4o"}},
      {"key": "gen_ai.provider.name", "value": {"stringValue": "openai"}},
      {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "120"}},
      {"key": "gen_ai.usage.output_tokens", "value": {"intValue": "30"}},
      {"key": "gen_ai.input.messages", "value": {"stringValue":
        "[{\"role\":\"user\",\"parts\":[{\"type\":\"text\",\"content\":\"Where is my order?\"}]}]"}},
      {"key": "gen_ai.response.id", "value": {"stringValue": "chatcmpl-1"}},
      {"key": "tracelake.cost_usd", "value": {"doubleValue": 0.0021}},
      {"key": "tracelake.score.relevance", "value": {"doubleValue": 0.8}},
      {"key": "tracelake.tags", "value": {"stringValue": "prod,vip"}}],
    "status": {}}]}]}]}
```

is stored as:

```json
{
  "tenant_id": "acme",
  "namespace": "support",
  "trace_id": "5b8efff798038103d269b633813fc60c",
  "span_id": "eee19b7ec3c1b174",
  "parent_span_id": "eee19b7ec3c1b173",
  "span_type": "llm",
  "name": "chat gpt-4o",
  "start_time": "2026-11-25T12:00:00.100Z",
  "end_time": "2026-11-25T12:00:01.600Z",
  "status": "ok",
  "attributes": {
    "gen_ai": {"operation": {"name": "chat"}, "response": {"id": "chatcmpl-1"}},
    "resource": {
      "service": {"name": "support-agent"},
      "tracelake": {"tenant": "acme", "namespace": "support"}
    },
    "otel": {"span_kind": "client", "scope": {"name": "support-agent", "version": "0.3.0"}}
  },
  "input": [{"role": "user", "parts": [{"type": "text", "content": "Where is my order?"}]}],
  "output": null,
  "tokens": {"prompt": 120, "completion": 30, "total": 150},
  "cost_usd": 0.0021,
  "model": "gpt-4o",
  "provider": "openai",
  "error": null,
  "tags": ["prod", "vip"],
  "scores": [{"name": "relevance", "value": 0.8}]
}
```

## Invalid spans and partial success

A span is rejected, and the rest of the request stored, when:

- `trace_id` is not 16 bytes or is all zero; `span_id` is not 8 bytes or is
  all zero; `parent_span_id` is neither empty, all zero, nor 8 bytes;
- its start or end time is 0, its end is before its start, or a time is after
  2262-04-11 (TraceLake stores times as signed 64-bit nanoseconds);
- its resource gives no tenant or namespace, or one TraceLake cannot use as
  an identifier.

`partial_success.rejected_spans` is the number of rejected spans and
`partial_success.error_message` names the first 20:

```
3 of 100 spans rejected: 0101010101010101/5a0000000000000a: trace_id must be 16 bytes, got 8; 4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b04/5a00000000000032: end time is before start time; 4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b04/0000000000000000: span_id is all zero
```

Each entry is `<trace id>/<span id>: <reason>` with the ids in hex as they
arrived, whatever their length; more than 20 end with `; and <n> more`.

## Exporting again

Exporting a batch again has no effect. A span whose tenant, namespace, trace
id, and span id match a stored span, and whose mapped content is identical to
it, is not written: reads, search, `/v1/namespaces` `span_count`, and
`last_write_time` stay as they were, whether the stored copy is still hot or
already compacted. The check reads the batch's traces once per request (one
manifest read, and one bloom filter read per segment, per namespace). A span
with the same ids and different content is written, as `POST /v1/spans`
would, and reads return the newer copy; it moves `last_write_time`.

The check never costs an export its spans. If the stored copies cannot be
read from the segment store (a segment file is damaged or missing, or
compaction kept replacing the files the read was following), the server logs
that and writes the whole batch, as `POST /v1/spans` would: reads still
return each span once, and a span that was already compacted is counted in
both places until its older segment is rewritten. Only a failure of the hot
store, which could not take the write either, fails the export.

The span count stays exact while the spans are hot: a span that replaces a
hot copy under the same key (same ids and start time) is not counted again,
unlike `POST /v1/spans`, and this holds for two requests writing the same
new span at the same moment. Two cases follow the rules of
`POST /v1/spans` described under [List namespaces](api.md#list-namespaces): a
changed span whose first copy is already compacted is counted in both places
until the older segment is rewritten, and a changed span with a different start
time is a new key, so both copies are stored and counted (reads return one of
them per span id).

## Rate limits and availability

`TRACELAKE_OTLP_SPANS_PER_SECOND` limits how many spans each tenant may
export per second (0 or unset: no limit), with a bucket of
`TRACELAKE_OTLP_BURST_SPANS` spans (0 or unset: one second's worth). The
valid spans of a request count, whether or not they turn out to be repeats.
A request over the limit gets 429 with `Retry-After` in whole seconds (at
least 1) and stores nothing; the next request is admitted once the bucket
holds its spans again. A request larger than the bucket is admitted when the
bucket is full and leaves it in debt, so the long-run rate holds for any
batch size. The limit is per server process. `TRACELAKE_TENANT_RATE` does
not apply to this endpoint.

While the server cannot write, because it runs with `TRACELAKE_READ_ONLY` or
its hot store is still loading after a start, requests get 503 with
`Retry-After: 5`.

## Trees

Spans can arrive in any order: children before their parents, in separate
requests, or starting before their parents. A span is stored under its own
trace id, span id, and start time, and nothing is derived from a parent at
write time, so a trace fetch returns every span with its `parent_span_id`
and the viewer builds the tree when it reads. A search row's `root` is the
span without a parent, and the trace's `start_time` is its earliest span's. Both hold whether the spans are hot, compacted, or split
between the two.

## Throughput

Measured on a shared 4-core desktop with a release build, the local store
under `/tmp`, background compaction off (`TRACELAKE_COMPACT_INTERVAL_MS=0`),
and the client on the same machine. Each request carried 1,000 spans as
protobuf: 100 traces of 10 spans (an `invoke_agent` root, three chat spans
with about 400 bytes of input and output messages each, three tool spans, and
three embedding spans), 380 KB per request, 11.7 KB gzipped (synthetic spans
compress far better than real ones). The hot store grew from empty to 240,000
spans over the runs.

| Clients | Body | Spans per second | Runs |
|---------|------|------------------|------|
| 1 | protobuf | 8,900 to 9,900 | 6 |
| 1 | protobuf, gzip | 9,500 | 2 |
| 4 | protobuf | 18,600 to 26,900 | 8 |
| 4 | protobuf, gzip | 18,300 to 24,400 | 3 |
| 1 | protobuf, the same batches again (nothing written) | 16,900 to 17,100 | 2 |
| 1 | the same 1,000 spans as `POST /v1/spans` JSON (869 KB), for comparison | 9,800 | 1 |

The desktop was shared with other work, so runs of the same load differed by
up to a third with four clients.

A request of 1,000 spans takes about 100 ms with one client: about 60 ms to
decode, map, and compare the spans with the stored copies, and the rest to
write them.

## Settings

| Variable | Default | Purpose |
|----------|---------|---------|
| `TRACELAKE_OTLP_TENANT` | unset | Tenant for resources that name none |
| `TRACELAKE_OTLP_NAMESPACE` | unset | Namespace for resources that name none |
| `TRACELAKE_OTLP_SPANS_PER_SECOND` | `0` | Spans per second per tenant; `0` is unlimited |
| `TRACELAKE_OTLP_BURST_SPANS` | `0` | Bucket size in spans; `0` is one second's worth |

Only the HTTP transport is served; there is no gRPC endpoint. Metrics and
logs are not accepted.

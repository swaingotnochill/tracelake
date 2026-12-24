# TraceLake TypeScript SDK

TypeScript client and types for the TraceLake HTTP API, generated from
`openapi/tracelake.openapi.json` with
[`@hey-api/openapi-ts`](https://heyapi.dev).

## Generate and build

```bash
cd clients/typescript
npm install
npm run generate
npm run build
npm test
```

Generated files live in `src/generated/` and must not be edited by hand.
`src/index.ts` re-exports the generated SDK and adds `createTraceLakeClient`,
which wires the base URL, bearer token, and fetch implementation.

## Use

```ts
import { createTraceLakeClient } from '@tracelake/client';

const api = createTraceLakeClient({
  baseUrl: 'https://traces.example.com',
  apiToken: process.env.TRACELAKE_API_TOKEN,
});

await api.ingestSpans([
  {
    tenant_id: 'acme',
    namespace: 'prod',
    trace_id: 'trace-1',
    span_id: 'span-a',
    parent_span_id: null,
    span_type: 'llm',
    name: 'completion',
    start_time: '2026-10-01T12:00:00Z',
    status: 'ok',
    attributes: { user_id: 'u1' },
    input: { prompt: 'hello' },
    output: { text: 'world' },
  },
]);

const trace = await api.getTrace('acme', 'prod', 'trace-1');
const found = await api.searchTraces({
  tenant_id: 'acme',
  namespace: 'prod',
  status: 'error',
  limit: 50,
});
const rows = await api.aggregateSpans({
  tenant_id: 'acme',
  namespace: 'prod',
  group_by: ['model'],
  metrics: ['count', { p95: { field: 'latency_ms' } }],
});
```

Generated methods return the Hey API result shape
`{ data, error, response }` by default. Pass `throwOnError: true` when creating
the client to throw on non-2xx responses. The raw generated functions and types
are also exported from the package root.

## Integer precision

`createTraceLakeClient` always uses the dependency-free lossless JSON codec.
Safe integers remain `number`; an integer literal outside JavaScript's safe
range becomes `bigint` instead of being rounded. This applies to timestamp and
int64 fields and to integers inside arbitrary record or attribute payloads.
Request `bigint` values are serialized as unquoted JSON integer literals, so
the server sees the same representation it emits.

OpenAPI's generated field types continue to describe integers as `number`, in
line with Hey API. Facade responses use the exported `Lossless<T>` type, which
admits `number | bigint` for numeric fields. Code that has to round-trip exact
large integers should use the facade (not a raw generated standalone client)
and preserve the `bigint`. The `parseLosslessJson` and `stringifyLosslessJson`
helpers are exported for custom transports as well.

## OTLP

For binary OTLP payloads use
`api.ingestOtlp(bytes, 'application/x-protobuf', { 'content-encoding': 'gzip' })`.
Configured and per-call headers are merged, with per-call values taking
precedence; `contentType` and `apiToken` still set their respective headers.
Trailing slashes in `baseUrl` are normalized for OTLP and JSON calls. OTLP
returns the raw `Response`, including non-2xx responses, and does not apply
`throwOnError` or decode the protobuf body.

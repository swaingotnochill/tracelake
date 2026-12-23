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

For binary OTLP payloads use `api.ingestOtlp(bytes, 'application/x-protobuf')`.

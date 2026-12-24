# TraceLake Python client

Dependency-free client for the TraceLake HTTP API (Python 3.9+).

```python
from tracelake import TraceLakeClient

client = TraceLakeClient("https://traces.example.com", api_token="...")

client.ingest_spans([
    {
        "tenant_id": "acme",
        "namespace": "prod",
        "trace_id": "trace-1",
        "span_id": "span-a",
        "parent_span_id": None,
        "span_type": "llm",
        "name": "completion",
        "start_time": "2026-10-01T12:00:00Z",
        "status": "ok",
        "attributes": {"user_id": "u1"},
        "input": {"prompt": "hello"},
        "output": {"text": "world"},
    }
])

trace = client.get_trace("acme", "prod", "trace-1")
page = client.search("acme", "prod", status="error", limit=50)
rows = client.aggregate_spans(
    "acme",
    "prod",
    group_by=["model"],
    metrics=["count", {"p95": {"field": "latency_ms"}}],
)
```

## Methods

- `health()`, `liveness()`, `metrics()`, `whoami()`
- `ingest_spans(spans)`, `ingest_otlp(payload, content_type=...)`
- `get_trace`, `delete_trace`, `get_span_payload`
- `search`, `search_all`, `aggregate_spans`
- `get_path_schema`, `put_path_schema`
- `list_tables`, `put_table_schema`, `get_table_schema`
- `put_records`, `get_record`, `delete_record`, `query_records`, `aggregate_records`
- `ingest_eval`, `retention`, `compact`, `list_namespaces`

Every non-2xx response raises `TraceLakeError` with `.status`, `.body`, and
`.headers`. Response headers are a string dictionary when the server supplied
them, including `Retry-After`; transport failures set all three attributes to
`None`.
Path identifiers are URL-encoded, JSON bodies are sent with
`content-type: application/json`, and a configured token is sent as
`Authorization: Bearer <token>`. Redirects are followed, but both
`Authorization` and `Proxy-Authorization` are removed whenever the scheme,
host, or effective port changes. Same-origin redirects retain credentials.
The client uses only the Python standard library.

## Run tests

```bash
cd clients/python
python3 -m unittest discover -s tests -v
```

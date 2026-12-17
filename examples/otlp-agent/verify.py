#!/usr/bin/env python3
"""Checks TraceLake's OTLP endpoint against the "Done means" list, through the HTTP API.

    python verify.py --server http://127.0.0.1:18500 --protobuf-dump DIR --json-dump DIR ...

run.py starts the servers, runs the agent and calls this with every option set;
a check whose server or input is not given is reported as SKIP. Each check
prints PASS, FAIL or SKIP with what it measured; the exit code is 0 only when
nothing failed.

What the agent sent is read back from the request bodies it kept (agent.py
--dump-dir), decoded from protobuf or OTLP/JSON, mapped with an independent
implementation of the mapping in docs/otlp.md, and compared field by field
with what GET /v1/traces returns.
"""

from __future__ import annotations

import argparse
import base64
import copy
import gzip
import json
import logging
import math
import subprocess
import sys
import tempfile
import time
from collections import Counter, defaultdict
from pathlib import Path

import requests
from google.protobuf import json_format
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
    ExportTraceServiceResponse,
)
from opentelemetry.proto.common.v1.common_pb2 import (
    AnyValue,
    ArrayValue,
    InstrumentationScope,
    KeyValue,
    KeyValueList,
)
from opentelemetry.proto.resource.v1.resource_pb2 import Resource
from opentelemetry.proto.trace.v1.trace_pb2 import Span, Status

HERE = Path(__file__).resolve().parent
MIB = 1024 * 1024
OTLP_PATH = "/otlp/v1/traces"
BASE_NS = 1_795_600_000_000_000_000  # 2026-11-25T...; the targeted batches start here

# ---------------------------------------------------------------------------
# Building and encoding OTLP requests
# ---------------------------------------------------------------------------


def any_value(value) -> AnyValue:
    if isinstance(value, AnyValue):
        return value
    if isinstance(value, bool):
        return AnyValue(bool_value=value)
    if isinstance(value, int):
        return AnyValue(int_value=value)
    if isinstance(value, float):
        return AnyValue(double_value=value)
    if isinstance(value, str):
        return AnyValue(string_value=value)
    if isinstance(value, bytes):
        return AnyValue(bytes_value=value)
    if isinstance(value, (list, tuple)):
        return AnyValue(array_value=ArrayValue(values=[any_value(v) for v in value]))
    if isinstance(value, dict):
        return AnyValue(kvlist_value=KeyValueList(values=kvs(value)))
    raise TypeError(f"no AnyValue for {value!r}")


def kvs(mapping: dict) -> list[KeyValue]:
    return [KeyValue(key=k, value=any_value(v)) for k, v in mapping.items()]


def make_span(
    trace_id: bytes,
    span_id: bytes,
    name: str,
    start_ns: int,
    end_ns: int,
    parent: bytes = b"",
    kind: int = 1,
    attrs=None,
    status=None,
    events=(),
    links=(),
    **extra,
) -> Span:
    span = Span(
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent,
        name=name,
        kind=kind,
        start_time_unix_nano=start_ns,
        end_time_unix_nano=end_ns,
        attributes=kvs(attrs or {}),
        **extra,
    )
    if status is not None:
        span.status.CopyFrom(status)
    for event in events:
        span.events.add(**event)
    for link in links:
        span.links.add(**link)
    return span


def make_request(groups) -> ExportTraceServiceRequest:
    """groups: [(resource attrs dict, [spans])] — one ResourceSpans each, one scope."""
    request = ExportTraceServiceRequest()
    for resource_attrs, spans in groups:
        rs = request.resource_spans.add()
        rs.resource.CopyFrom(Resource(attributes=kvs(resource_attrs)))
        ss = rs.scope_spans.add()
        ss.scope.CopyFrom(InstrumentationScope(name="tracelake.verify", version="1.0"))
        ss.spans.extend(spans)
    return request


HEX_FIELDS = ("traceId", "spanId", "parentSpanId")


def to_otlp_json(request: ExportTraceServiceRequest) -> bytes:
    body = json_format.MessageToDict(request, use_integers_for_enums=True)
    for rs in body.get("resourceSpans", []):
        for ss in rs.get("scopeSpans", []):
            for span in ss.get("spans", []):
                for obj in [span, *span.get("links", [])]:
                    for key in HEX_FIELDS:
                        if key in obj:
                            obj[key] = base64.b64decode(obj[key]).hex()
    return json.dumps(body).encode()


def from_otlp_json(data: bytes) -> ExportTraceServiceRequest:
    body = json.loads(data)
    for rs in body.get("resourceSpans", []):
        for ss in rs.get("scopeSpans", []):
            for span in ss.get("spans", []):
                for obj in [span, *span.get("links", [])]:
                    for key in HEX_FIELDS:
                        if key in obj:
                            obj[key] = base64.b64encode(bytes.fromhex(obj[key])).decode()
    request = ExportTraceServiceRequest()
    json_format.ParseDict(body, request)
    return request


def encode(request: ExportTraceServiceRequest, fmt: str, gz: bool = False) -> tuple[bytes, dict]:
    if fmt == "json":
        body, headers = to_otlp_json(request), {"Content-Type": "application/json"}
    else:
        body, headers = request.SerializeToString(), {"Content-Type": "application/x-protobuf"}
    if gz:
        body = gzip.compress(body)
        headers["Content-Encoding"] = "gzip"
    return body, headers


def load_dump(directory: Path) -> list[tuple[Path, ExportTraceServiceRequest, bytes, dict]]:
    """Every request body the agent kept: (path, decoded request, raw bytes, headers)."""
    out = []
    for path in sorted(directory.glob("request-*")):
        raw = path.read_bytes()
        gz = path.suffix == ".gz"
        data = gzip.decompress(raw) if gz else raw
        is_json = ".json" in path.suffixes
        if is_json:
            request = from_otlp_json(data)
        else:
            request = ExportTraceServiceRequest()
            request.ParseFromString(data)
        headers = {"Content-Type": "application/json" if is_json else "application/x-protobuf"}
        if gz:
            headers["Content-Encoding"] = "gzip"
        out.append((path, request, raw, headers))
    return out


# ---------------------------------------------------------------------------
# The TraceLake API
# ---------------------------------------------------------------------------


class Api:
    def __init__(self, base: str, token: str | None = None):
        self.base = base.rstrip("/")
        self.token = token

    def headers(self, token=None, extra=None):
        headers = dict(extra or {})
        token = token if token is not None else self.token
        if token:
            headers["Authorization"] = f"Bearer {token}"
        return headers

    def export(self, body: bytes, headers: dict, token=None) -> requests.Response:
        return requests.post(self.base + OTLP_PATH, data=body, headers=self.headers(token, headers), timeout=60)

    def export_request(self, request, fmt="protobuf", gz=False, token=None) -> requests.Response:
        body, headers = encode(request, fmt, gz)
        return self.export(body, headers, token)

    def get(self, path, token=None):
        return requests.get(self.base + path, headers=self.headers(token), timeout=60)

    def post(self, path, payload, token=None):
        return requests.post(self.base + path, json=payload, headers=self.headers(token), timeout=120)

    def trace(self, tenant, namespace, trace_id):
        response = self.get(f"/v1/traces/{tenant}/{namespace}/{trace_id}")
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()

    def namespace_entry(self, tenant, namespace):
        response = self.get(f"/v1/namespaces?tenant_id={tenant}")
        response.raise_for_status()
        for entry in response.json()["namespaces"]:
            if entry["namespace"] == namespace:
                return entry
        return None

    def search_all(self, tenant, namespace, **filters):
        rows, cursor = [], None
        while True:
            payload = {
                "tenant_id": tenant,
                "namespace": namespace,
                "limit": 1000,
                "sort": {"by": "date", "order": "asc"},
                **filters,
            }
            if cursor:
                payload["cursor"] = cursor
            response = self.post("/v1/traces/search", payload)
            response.raise_for_status()
            body = response.json()
            rows.extend(body["traces"])
            cursor = body.get("next_cursor")
            if not cursor:
                return rows


def partial_success(response: requests.Response) -> tuple[int, str]:
    if "json" in (response.headers.get("Content-Type") or ""):
        body = response.json() if response.content else {}
        partial = body.get("partialSuccess") or body.get("partial_success") or {}
        return int(partial.get("rejectedSpans") or partial.get("rejected_spans") or 0), partial.get(
            "errorMessage"
        ) or partial.get("error_message") or ""
    parsed = ExportTraceServiceResponse()
    parsed.ParseFromString(response.content)
    return parsed.partial_success.rejected_spans, parsed.partial_success.error_message


# ---------------------------------------------------------------------------
# The mapping (docs/otlp.md), implemented independently of the server
# ---------------------------------------------------------------------------

OPERATION_TYPES = {
    "chat": "llm",
    "text_completion": "llm",
    "execute_tool": "tool",
    "embeddings": "retriever",
    "invoke_agent": "agent",
}
BUILTIN_TYPES = {"llm", "tool", "retriever", "agent", "chain", "eval", "system"}
KIND_TYPES = {0: "chain", 1: "chain", 2: "system", 3: "system", 4: "system", 5: "system"}
KIND_NAMES = {0: "unspecified", 1: "internal", 2: "server", 3: "client", 4: "producer", 5: "consumer"}
TOO_LONG = object()  # marker: a value whose JSON text is over 1 MiB


def any_to_json(value: AnyValue):
    which = value.WhichOneof("value")
    if which is None:
        return None
    if which == "string_value":
        return value.string_value
    if which == "bool_value":
        return value.bool_value
    if which == "int_value":
        return value.int_value if abs(value.int_value) <= 2**53 else str(value.int_value)
    if which == "double_value":
        number = value.double_value
        if math.isnan(number):
            return "NaN"  # JSON has no NaN or infinities: stored as OTLP/JSON writes them
        if math.isinf(number):
            return "Infinity" if number > 0 else "-Infinity"
        return number
    if which == "bytes_value":
        return base64.b64encode(value.bytes_value).decode()
    if which == "array_value":
        return [any_to_json(v) for v in value.array_value.values]
    return {kv.key: any_to_json(kv.value) for kv in value.kvlist_value.values}


def json_size(value) -> int:
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())


def value_size(value) -> int:
    """Size the 1 MiB limit applies to: a string's UTF-8 bytes, an array's or object's JSON text."""
    if isinstance(value, str):
        return len(value.encode())
    if isinstance(value, (list, dict)):
        return json_size(value)
    return 0


def cap(value):
    return TOO_LONG if value_size(value) > MIB else value


def nest(items: list[tuple[str, object]], top: bool = False) -> dict:
    """Dotted keys to nested objects; a key that is both a value and a prefix keeps the longer keys flat."""
    groups: dict[str, list[tuple[str | None, object]]] = {}
    out = {}
    for key, value in items:
        if top and "" in key.split(".") and "." in key:
            out[key] = value  # a key with an empty segment stays flat
            continue
        head, _, rest = key.partition(".")
        groups.setdefault(head, []).append((rest if "." in key else None, value))
    for head, entries in groups.items():
        exact = [v for rest, v in entries if rest is None]
        deeper = [(rest, v) for rest, v in entries if rest is not None]
        if top and head in ("resource", "otel"):
            for rest, v in entries:
                out[head if rest is None else f"{head}.{rest}"] = v
        elif exact and deeper:
            out[head] = exact[-1]
            for rest, v in deeper:
                out[f"{head}.{rest}"] = v
        elif exact:
            out[head] = exact[-1]
        else:
            out[head] = nest(deeper)
    return out


def as_number(value: AnyValue):
    which = value.WhichOneof("value")
    if which == "double_value":
        return value.double_value if math.isfinite(value.double_value) else None
    if which == "int_value":
        return float(value.int_value)
    if which == "string_value":
        try:
            number = float(value.string_value.strip())
        except ValueError:
            return None
        return number if number == number and abs(number) != float("inf") else None
    return None


def payload(value):
    """gen_ai.*.messages: a string holding a JSON array or object is parsed; other values are kept."""
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return value
        return parsed if isinstance(parsed, (list, dict)) else value
    return value


def parse_time(text: str | None) -> int | None:
    """RFC 3339 UTC ('...Z', up to 9 fraction digits) to unix nanoseconds."""
    if text is None:
        return None
    import datetime as dt

    main, _, frac = text.rstrip("Z").partition(".")
    seconds = int(dt.datetime.fromisoformat(main).replace(tzinfo=dt.timezone.utc).timestamp())
    return seconds * 1_000_000_000 + int((frac + "000000000")[:9])


def expected_span(
    resource: dict[str, AnyValue], scope: InstrumentationScope, span: Span, tenant: str, namespace: str
) -> dict:
    """The TraceLake span (as GET /v1/traces returns it) for one OTLP span, by the documented mapping."""
    attrs = {kv.key: kv.value for kv in span.attributes}  # the last of repeated keys wins
    used: set[str] = set()

    def text(key):
        value = attrs.get(key)
        return value.string_value if value is not None and value.WhichOneof("value") == "string_value" else None

    operation = text("gen_ai.operation.name")
    span_type = OPERATION_TYPES.get(operation)
    if span_type is None:
        declared = text("tracelake.span_type")
        if declared in BUILTIN_TYPES:
            span_type = declared
        elif declared and declared.startswith("custom:") and len(declared) > len("custom:"):
            span_type = {"custom": declared[len("custom:") :]}
        if span_type is not None:
            used.add("tracelake.span_type")
    if span_type is None:
        span_type = KIND_TYPES.get(span.kind, "chain")

    model = text("gen_ai.request.model")
    if model is not None:
        used.add("gen_ai.request.model")
    provider = text("gen_ai.provider.name")
    if provider is not None:
        used.add("gen_ai.provider.name")
    else:
        provider = text("gen_ai.system")
        if provider is not None:
            used.add("gen_ai.system")

    # Token counts: a missing one is 0; a present one must be an integer 0..2^32-1, and so must the sum,
    # otherwise tokens stay empty and both counts stay in attributes.
    counts = {}
    for key in ("gen_ai.usage.input_tokens", "gen_ai.usage.output_tokens"):
        value = attrs.get(key)
        if value is not None:
            ok = value.WhichOneof("value") == "int_value" and 0 <= value.int_value < 2**32
            counts[key] = value.int_value if ok else None
    tokens = None
    if counts and None not in counts.values():
        prompt = counts.get("gen_ai.usage.input_tokens", 0)
        completion = counts.get("gen_ai.usage.output_tokens", 0)
        if prompt + completion < 2**32:
            tokens = {"prompt": prompt, "completion": completion, "total": prompt + completion}
            used.update(counts)

    def message(key):
        if key in attrs:
            used.add(key)
            sent = any_to_json(attrs[key])
            return TOO_LONG if value_size(sent) > MIB else payload(sent)
        return None

    input_, output = message("gen_ai.input.messages"), message("gen_ai.output.messages")

    cost = None
    if "tracelake.cost_usd" in attrs:
        cost = as_number(attrs["tracelake.cost_usd"])
        if cost is not None:
            used.add("tracelake.cost_usd")
    scores = []
    for key, value in attrs.items():
        if key.startswith("tracelake.score.") and len(key) > len("tracelake.score."):
            number = as_number(value)
            if number is not None:
                scores.append({"name": key[len("tracelake.score.") :], "value": number})
                used.add(key)
    tags = []
    if "tracelake.tags" in attrs:
        value = attrs["tracelake.tags"]
        which = value.WhichOneof("value")
        if which == "string_value":
            tags = [t.strip() for t in value.string_value.split(",") if t.strip()]
            used.add("tracelake.tags")
        elif which == "array_value" and all(v.WhichOneof("value") == "string_value" for v in value.array_value.values):
            tags = [v.string_value for v in value.array_value.values]
            used.add("tracelake.tags")

    error = None
    if span.status.code == Status.STATUS_CODE_ERROR:
        if span.status.message:
            error = span.status.message
        else:
            for event in reversed(span.events):
                if event.name == "exception":
                    event_attrs = {kv.key: kv.value for kv in event.attributes}
                    parts = [
                        event_attrs[k].string_value
                        for k in ("exception.type", "exception.message")
                        if k in event_attrs and event_attrs[k].string_value
                    ]
                    error = ": ".join(parts) or None
                    break

    rest = [(k, cap(any_to_json(v))) for k, v in attrs.items() if k not in used]
    attributes = nest(rest, top=True)
    if resource:
        attributes["resource"] = nest([(k, cap(any_to_json(v))) for k, v in resource.items()])
    otel = {"span_kind": KIND_NAMES.get(span.kind, "unspecified")}
    scope_obj = {k: v for k, v in (("name", scope.name), ("version", scope.version)) if v}
    if scope.attributes:
        scope_obj["attributes"] = nest([(kv.key, cap(any_to_json(kv.value))) for kv in scope.attributes])
    if scope_obj:
        otel["scope"] = scope_obj
    if span.trace_state:
        otel["trace_state"] = span.trace_state
    if span.events:
        otel["events"] = []
        for event in span.events:
            entry = {"name": event.name}
            if event.time_unix_nano:
                entry["time"] = event.time_unix_nano
            if event.attributes:
                entry["attributes"] = nest([(kv.key, cap(any_to_json(kv.value))) for kv in event.attributes])
            if event.dropped_attributes_count:
                entry["dropped_attributes_count"] = event.dropped_attributes_count
            otel["events"].append(entry)
    if span.links:
        otel["links"] = []
        for link in span.links:
            entry = {"trace_id": link.trace_id.hex(), "span_id": link.span_id.hex()}
            if link.trace_state:
                entry["trace_state"] = link.trace_state
            if link.attributes:
                entry["attributes"] = nest([(kv.key, cap(any_to_json(kv.value))) for kv in link.attributes])
            if link.dropped_attributes_count:
                entry["dropped_attributes_count"] = link.dropped_attributes_count
            otel["links"].append(entry)
    for key in ("dropped_attributes_count", "dropped_events_count", "dropped_links_count"):
        if getattr(span, key):
            otel[key] = getattr(span, key)
    attributes["otel"] = otel

    return {
        "tenant_id": tenant,
        "namespace": namespace,
        "trace_id": span.trace_id.hex(),
        "span_id": span.span_id.hex(),
        "parent_span_id": span.parent_span_id.hex() if any(span.parent_span_id) else None,  # empty or all zero: a root
        "span_type": span_type,
        "name": span.name,
        "start_time": span.start_time_unix_nano,
        "end_time": span.end_time_unix_nano or None,
        "status": "error" if span.status.code == Status.STATUS_CODE_ERROR else "ok",
        "attributes": attributes,
        "input": input_,
        "output": output,
        "tokens": tokens,
        "cost_usd": cost,
        "model": model,
        "provider": provider,
        "error": error,
        "tags": tags,
        "scores": scores,
    }


# Which "mapping line" of the request each field belongs to.
LINES = {
    "ids, parents, names and times": ["trace_id", "span_id", "parent_span_id", "name", "start_time", "end_time"],
    "tenant and namespace": ["tenant_id", "namespace"],
    "status ERROR -> error, message from status or exception event": ["status", "error"],
    "span type from gen_ai.operation.name, tracelake.span_type, span kind": ["span_type"],
    "gen_ai model, provider, tokens, input, output": ["model", "provider", "tokens", "input", "output"],
    "tracelake.cost_usd, tracelake.score.*, tracelake.tags": ["cost_usd", "scores", "tags"],
    "remaining span attributes -> attributes": ["attributes"],
    "resource attributes -> attributes.resource": ["attributes.resource"],
    "span kind, scope, events, links, counts -> attributes.otel": ["attributes.otel"],
}


def normalize_actual(span: dict) -> dict:
    out = dict(span)
    out["start_time"] = parse_time(span.get("start_time"))
    out["end_time"] = parse_time(span.get("end_time"))
    out.setdefault("tags", [])
    out.setdefault("scores", [])
    out["scores"] = sorted(out["scores"], key=lambda s: s["name"])
    attributes = copy.deepcopy(span.get("attributes") or {})
    otel = attributes.get("otel")
    if isinstance(otel, dict):
        for event in otel.get("events", []):
            if isinstance(event.get("time"), str):
                event["time"] = parse_time(event["time"])
    out["attributes"] = attributes
    return out


def field_value(span: dict, field: str):
    if field.startswith("attributes."):
        return (span.get("attributes") or {}).get(field.split(".", 1)[1])
    if field == "attributes":
        return {k: v for k, v in (span.get("attributes") or {}).items() if k not in ("resource", "otel")}
    return span.get(field)


def values_match(expected, actual, truncated_keys: set, path: str = "") -> bool:
    if expected is TOO_LONG:
        return path in truncated_keys and value_size(actual) <= MIB
    if isinstance(expected, dict) and isinstance(actual, dict):
        if expected.keys() != actual.keys():
            return False
        return all(values_match(expected[k], actual[k], truncated_keys, f"{path}.{k}" if path else k) for k in expected)
    if isinstance(expected, list) and isinstance(actual, list):
        return len(expected) == len(actual) and all(
            values_match(e, a, truncated_keys, path) for e, a in zip(expected, actual, strict=True)
        )
    if isinstance(expected, bool) or isinstance(actual, bool):
        return expected is actual
    if isinstance(expected, float) and isinstance(actual, (int, float)):
        return expected == actual  # a JSON writer may print an integral double without ".0"
    return type(expected) is type(actual) and expected == actual


def compare_span(expected: dict, actual: dict) -> dict[str, str]:
    """Differences by mapping line: {line: description}."""
    actual = normalize_actual(actual)
    expected = dict(expected)
    expected["scores"] = sorted(expected["scores"], key=lambda s: s["name"])
    otel = (actual.get("attributes") or {}).get("otel") or {}
    truncated = {entry.get("key") for entry in otel.get("truncated", []) if isinstance(entry, dict)}
    # truncated keys are reported by their OTLP attribute name; map input/output too
    truncated_paths = set()
    for key in truncated:
        truncated_paths.add(key)
        if key == "gen_ai.input.messages":
            truncated_paths.add("input")
        if key == "gen_ai.output.messages":
            truncated_paths.add("output")
    diffs = {}
    for line, fields in LINES.items():
        for field in fields:
            want, got = field_value(expected, field), field_value(actual, field)
            if field == "attributes.otel" and isinstance(got, dict):
                got = {k: v for k, v in got.items() if k != "truncated"}
            if field in ("input", "output"):
                ok = (
                    values_match(want, got, truncated_paths, field)
                    if want is TOO_LONG
                    else values_match(want, got, set())
                )
            elif field.startswith("attributes"):
                ok = values_match(want, got, flat_truncated_paths(truncated))
            else:
                ok = values_match(want, got, set())
            if not ok:
                diffs[line] = f"{field}: sent {short(want)}, got {short(got)}"
                break
    return diffs


def flat_truncated_paths(keys: set) -> set:
    """Truncated attribute keys as the nested paths values_match walks ("a.b.c")."""
    return set(keys) | {f"resource.{k}" for k in keys}


def short(value, limit=300) -> str:
    if value is TOO_LONG:
        return "<over 1 MiB>"
    text = json.dumps(value, default=str, ensure_ascii=False)
    return text if len(text) <= limit else text[:limit] + f"... ({len(text)} chars)"


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------


class Report:
    def __init__(self):
        self.results: list[tuple[str, str, str]] = []

    def add(self, status: str, name: str, detail: str):
        self.results.append((status, name, detail))
        print(f"{status:4}  {name}: {detail}", flush=True)

    def check(self, name: str, ok: bool, detail: str):
        self.add("PASS" if ok else "FAIL", name, detail)
        return ok

    def skip(self, name: str, why: str):
        self.add("SKIP", name, why)


def sent_spans(requests_):
    """(tenant, namespace, resource attrs, scope, span) for every span in the requests, by the resource rule."""
    for request in requests_:
        for rs in request.resource_spans:
            resource = {kv.key: kv.value for kv in rs.resource.attributes}
            for ss in rs.scope_spans:
                for span in ss.spans:
                    yield resource, ss.scope, span


def tenant_namespace(resource: dict, env_tenant=None, env_namespace=None, token_tenant=None):
    def text(key):
        value = resource.get(key)
        return value.string_value if value is not None and value.string_value else None

    tenant = text("tracelake.tenant") or text("service.namespace") or env_tenant
    if token_tenant:
        tenant = token_tenant
    return tenant, text("tracelake.namespace") or text("service.name") or env_namespace


def fetch_spans(api: Api, tenant: str, namespace: str, trace_ids) -> dict[tuple[str, str], dict]:
    stored = {}
    for trace_id in sorted(set(trace_ids)):
        body = api.trace(tenant, namespace, trace_id)
        for span in (body or {}).get("spans", []):
            stored[(span["trace_id"], span["span_id"])] = span
    return stored


class MappingTally:
    """Compares sent and stored spans; counts differences and which cases were exercised, per mapping line."""

    def __init__(self):
        self.compared = 0
        self.diffs: dict[str, list[str]] = defaultdict(list)
        self.cases: Counter = Counter()

    def add(self, expected: dict, actual: dict | None, resource: dict, span: Span):
        if actual is None:
            self.diffs["ids, parents, names and times"].append(
                f"{expected['trace_id']}/{expected['span_id']}: not stored"
            )
            return
        self.compared += 1
        for line, text in compare_span(expected, actual).items():
            self.diffs[line].append(f"{expected['trace_id']}/{expected['span_id']} ({expected['name']}): {text}")
        self.note_cases(expected, resource, span)

    def note_cases(self, expected, resource, span):
        attrs = {kv.key: kv.value for kv in span.attributes}
        c = self.cases
        c["span"] += 1
        if expected["status"] == "error":
            if span.status.message:
                c["error message from status"] += 1
            elif expected["error"]:
                c["error message from exception event"] += 1
        operation = attrs.get("gen_ai.operation.name")
        if operation is not None and operation.string_value in OPERATION_TYPES:
            c[f"type from gen_ai.operation.name={operation.string_value}"] += 1
        elif "tracelake.span_type" in attrs and expected["span_type"] != KIND_TYPES.get(span.kind):
            c["type from tracelake.span_type"] += 1
        else:
            c[f"type from span kind {KIND_NAMES.get(span.kind)}"] += 1
        for key in ("model", "provider", "tokens", "input", "output", "cost_usd"):
            if expected[key] is not None:
                c[key] += 1
        if expected["scores"]:
            c["scores"] += 1
        if expected["tags"]:
            c["tags"] += 1
        if "gen_ai.system" in attrs and "gen_ai.provider.name" not in attrs:
            c["provider from gen_ai.system"] += 1
        if resource:
            c["resource attributes"] += 1

    REQUIRED = {
        "status ERROR -> error, message from status or exception event": [
            "error message from status",
            "error message from exception event",
        ],
        "span type from gen_ai.operation.name, tracelake.span_type, span kind": [
            "type from gen_ai.operation.name=chat",
            "type from gen_ai.operation.name=text_completion",
            "type from gen_ai.operation.name=execute_tool",
            "type from gen_ai.operation.name=embeddings",
            "type from gen_ai.operation.name=invoke_agent",
            "type from tracelake.span_type",
            "type from span kind server",
            "type from span kind client",
            "type from span kind producer",
            "type from span kind consumer",
            "type from span kind internal",
        ],
        "gen_ai model, provider, tokens, input, output": [
            "model",
            "provider",
            "provider from gen_ai.system",
            "tokens",
            "input",
            "output",
        ],
        "tracelake.cost_usd, tracelake.score.*, tracelake.tags": ["cost_usd", "scores", "tags"],
        "resource attributes -> attributes.resource": ["resource attributes"],
    }

    def report(self, report: Report, prefix: str):
        for line in LINES:
            problems = self.diffs.get(line, [])
            missing = [case for case in self.REQUIRED.get(line, []) if not self.cases[case]]
            covered = ", ".join(f"{case} {self.cases[case]}" for case in self.REQUIRED.get(line, []))
            detail = f"{self.compared} spans compared, {len(problems)} differ" + (
                f"; cases: {covered}" if covered else ""
            )
            if missing:
                detail += f"; never exercised: {', '.join(missing)}"
            if problems:
                detail += "; first: " + " | ".join(problems[:3])
            report.check(f"{prefix}: {line}", not problems and not missing and self.compared > 0, detail)


def check_agent_export(report: Report, api: Api, dump: Path, fmt: str, tally: MappingTally, expected_spans: int):
    name = f"1000 spans exported ({fmt})"
    summary = json.loads((dump / "summary.json").read_text())
    loaded = load_dump(dump)
    requests_ = [r for _, r, _, _ in loaded]
    spans = list(sent_spans(requests_))
    tenant, namespace = summary["tenant"], summary["namespace"]
    stored = fetch_spans(api, tenant, namespace, [s.trace_id.hex() for _, _, s in spans])
    entry = api.namespace_entry(tenant, namespace)
    span_count = entry["span_count"] if entry else None
    found = sum(1 for _, _, s in spans if (s.trace_id.hex(), s.span_id.hex()) in stored)
    report.check(
        name,
        summary["exported_ok"] == expected_spans
        and summary["export_failed"] == 0
        and summary["rejected"] == 0
        and len(spans) == expected_spans
        and found == expected_spans
        and span_count == expected_spans,
        f"agent: {summary['exported_ok']} spans accepted in {len(loaded)} requests ({'gzip, ' if summary['gzip'] else ''}{fmt}), {summary['export_failed']} failed, {summary['rejected']} rejected; "
        f"read back {found}/{len(spans)} over {len(summary['traces'])} traces; /v1/namespaces span_count {span_count}",
    )
    for resource, scope, span in spans:
        t, n = tenant_namespace(resource)
        expected = expected_span(resource, scope, span, t, n)
        tally.add(expected, stored.get((expected["trace_id"], expected["span_id"])), resource, span)
    return spans, stored


def check_trees(
    report: Report, api: Api, name: str, tenant: str, namespace: str, spans: list[Span], roots: dict[str, str]
):
    """Every trace's stored parent links equal the sent ones, spans come sorted by start, search names the right root."""
    sent_parent = {
        (s.trace_id.hex(), s.span_id.hex()): s.parent_span_id.hex() if any(s.parent_span_id) else None for s in spans
    }
    problems = []
    traces = sorted({s.trace_id.hex() for s in spans})
    rows = {row["trace_id"]: row for row in api.search_all(tenant, namespace)}
    for trace_id in traces:
        body = api.trace(tenant, namespace, trace_id)
        if body is None:
            problems.append(f"{trace_id}: not found")
            continue
        got = {(s["trace_id"], s["span_id"]): s.get("parent_span_id") for s in body["spans"]}
        want = {k: v for k, v in sent_parent.items() if k[0] == trace_id}
        if got != want:
            problems.append(f"{trace_id}: parent links differ")
        starts = [parse_time(s["start_time"]) for s in body["spans"]]
        if starts != sorted(starts):
            problems.append(f"{trace_id}: spans not sorted by start time")
        ids = {s["span_id"] for s in body["spans"]}
        orphans = [s["span_id"] for s in body["spans"] if s.get("parent_span_id") and s["parent_span_id"] not in ids]
        if orphans:
            problems.append(f"{trace_id}: spans whose parent is missing: {orphans}")
        row = rows.get(trace_id)
        root = (row or {}).get("root") or {}
        if root.get("span_id") != roots[trace_id]:
            problems.append(f"{trace_id}: search root {root.get('span_id')}, expected {roots[trace_id]}")
        if row and row.get("span_count") != len(want):
            problems.append(f"{trace_id}: search span_count {row.get('span_count')}, expected {len(want)}")
    if not traces:
        problems.append("no spans to check")
    return report.check(
        name,
        not problems,
        f"{len(traces)} traces, {len(spans)} spans: "
        + ("parents, order, search root and span_count correct" if not problems else "; ".join(problems[:5])),
    )


def ids(n: int, prefix: int, length: int) -> bytes:
    return prefix.to_bytes(4, "big") + n.to_bytes(length - 4, "big")


def mapping_batch() -> tuple[dict, list[Span]]:
    """Spans for the mapping cases the agent does not produce."""
    trace = ids(1, 0x6D617070, 16)
    root_id = ids(1, 0x6D617070, 8)
    s = lambda n: ids(n, 0x6D617070, 8)  # noqa: E731
    t0 = BASE_NS
    exc = lambda t, typ=None, msg=None: {
        "name": "exception",
        "time_unix_nano": t,
        "attributes": kvs({k: v for k, v in (("exception.type", typ), ("exception.message", msg)) if v}),
    }  # noqa: E731
    err = lambda msg="": Status(code=Status.STATUS_CODE_ERROR, message=msg)  # noqa: E731
    big = "ß" * (600 * 1024) + "x" * 10  # 1.2 MB of 2-byte characters
    spans = [
        make_span(
            trace,
            root_id,
            "POST /v1/answer",
            t0,
            t0 + 5_000_000_000,
            kind=2,
            trace_state="vendor=1,other=2",
            attrs={
                "app.count": 7,
                "app.ratio": 0.25,
                "app.enabled": True,
                "app.big_int": 2**60,
                "app.raw": b"\x00\x01\xfe",
                "app.list": ["a", 1, 2.5, False],
                "app.kv": {"inner.key": "v", "n": 3},
                "app": "both a value and a prefix",
                "a.b": 1,
                "a.b.c": 2,
                "resource.region": "eu",
                "otel.note": "stays flat",
                "tracelake.tags": "alpha, beta,gamma",
                "http.route": "/v1/answer",
            },
            dropped_attributes_count=2,
            dropped_events_count=1,
            dropped_links_count=3,
            events=[
                {
                    "name": "cache.miss",
                    "time_unix_nano": t0 + 1_500,
                    "attributes": kvs({"cache.key": "q:1", "cache.size": 12}),
                }
            ],
        ),
        make_span(
            trace,
            s(2),
            "GET /search",
            t0 + 10,
            t0 + 20_000,
            root_id,
            kind=3,
            status=err("boom: upstream 502"),
            events=[exc(t0 + 15_000, "httpx.HTTPStatusError", "502 Bad Gateway")],
        ),
        make_span(trace, s(3), "send results", t0 + 30, t0 + 40, root_id, kind=4),
        make_span(trace, s(4), "process results", t0 + 50, t0 + 60, s(3), kind=5),
        make_span(trace, s(5), "internal step", t0 + 70, t0 + 80, root_id, kind=1),
        make_span(trace, s(6), "unspecified kind", t0 + 90, t0 + 100, root_id, kind=0),
        make_span(
            trace, s(7), "judge", t0 + 110, t0 + 120, root_id, kind=3, attrs={"tracelake.span_type": "custom:judge"}
        ),
        make_span(
            trace, s(8), "bogus type", t0 + 130, t0 + 140, root_id, kind=3, attrs={"tracelake.span_type": "bogus"}
        ),
        make_span(
            trace,
            s(9),
            "chat wins",
            t0 + 150,
            t0 + 160,
            root_id,
            kind=3,
            attrs={"gen_ai.operation.name": "chat", "tracelake.span_type": "tool"},
        ),
        make_span(
            trace,
            s(10),
            "unknown op",
            t0 + 170,
            t0 + 180,
            root_id,
            kind=3,
            attrs={"gen_ai.operation.name": "create_agent", "tracelake.span_type": "retriever"},
        ),
        make_span(
            trace,
            s(11),
            "two exceptions",
            t0 + 190,
            t0 + 200,
            root_id,
            status=err(),
            events=[exc(t0 + 191, "ValueError", "first"), exc(t0 + 192, None, "only the last one counts")],
        ),
        make_span(
            trace,
            s(12),
            "exception type only",
            t0 + 210,
            t0 + 220,
            root_id,
            status=err(),
            events=[exc(t0 + 211, "TimeoutError")],
        ),
        make_span(trace, s(13), "error without message", t0 + 230, t0 + 240, root_id, status=err()),
        make_span(
            trace,
            s(14),
            "ok span with exception",
            t0 + 250,
            t0 + 260,
            root_id,
            events=[exc(t0 + 251, "KeyError", "handled")],
        ),
        make_span(
            trace,
            s(15),
            "legacy provider",
            t0 + 270,
            t0 + 280,
            root_id,
            kind=3,
            attrs={
                "gen_ai.operation.name": "chat",
                "gen_ai.system": "anthropic",
                "gen_ai.request.model": "claude-3-haiku",
            },
        ),
        make_span(
            trace,
            s(16),
            "both providers",
            t0 + 290,
            t0 + 300,
            root_id,
            kind=3,
            attrs={
                "gen_ai.operation.name": "chat",
                "gen_ai.provider.name": "aws.bedrock",
                "gen_ai.system": "aws_bedrock",
            },
        ),
        make_span(
            trace,
            s(17),
            "text and kvlist payloads",
            t0 + 310,
            t0 + 320,
            root_id,
            kind=3,
            attrs={
                "gen_ai.operation.name": "text_completion",
                "gen_ai.input.messages": "plain text, not JSON",
                "gen_ai.output.messages": {"role": "assistant", "content": "hi"},
                "gen_ai.usage.input_tokens": 12,
            },
        ),
        make_span(
            trace,
            s(18),
            "string cost and int score",
            t0 + 330,
            t0 + 340,
            root_id,
            attrs={
                "tracelake.cost_usd": "0.0125",
                "tracelake.score.quality": 1,
                "tracelake.score.relevance": 0.5,
                "tracelake.tags": ["x", "y"],
            },
        ),
        make_span(
            trace,
            s(19),
            "unusable cost",
            t0 + 350,
            t0 + 360,
            root_id,
            attrs={"tracelake.cost_usd": "n/a", "tracelake.score.bad": "high"},
        ),
        make_span(
            trace,
            s(20),
            "linked",
            t0 + 370,
            t0 + 380,
            root_id,
            links=[
                {
                    "trace_id": trace,
                    "span_id": s(2),
                    "trace_state": "k=v",
                    "attributes": kvs({"link.reason": "retry of"}),
                },
                {"trace_id": ids(9, 1, 16), "span_id": ids(9, 1, 8)},
            ],
        ),
        make_span(
            trace,
            s(21),
            "1 MiB cut",
            t0 + 390,
            t0 + 400,
            root_id,
            kind=3,
            attrs={
                "gen_ai.operation.name": "chat",
                "app.huge": big,
                "gen_ai.input.messages": json.dumps([{"role": "user", "content": big}]),
                "app.small": "fits",
            },
        ),
    ]
    resource = {
        "service.name": "mapping-svc",
        "tracelake.tenant": "demo",
        "tracelake.namespace": "mapping",
        "host.name": "verify-host",
        "k8s.pod.uid": "abc",
        "cloud.region": "eu-west-1",
    }
    return resource, spans


def check_mapping_batch(report: Report, api: Api, tally: MappingTally):
    resource_attrs, spans = mapping_batch()
    request = make_request([(resource_attrs, spans)])
    response = api.export_request(request, "protobuf")
    rejected, message = partial_success(response) if response.ok else (None, response.text)
    report.check(
        "mapping batch accepted",
        response.status_code == 200 and rejected == 0,
        f"HTTP {response.status_code}, {len(spans)} spans, rejected {rejected} {message!r}"[:400],
    )
    stored = fetch_spans(api, "demo", "mapping", [spans[0].trace_id.hex()])
    resource = {kv.key: kv.value for kv in request.resource_spans[0].resource.attributes}
    scope = request.resource_spans[0].scope_spans[0].scope
    for span in spans:
        expected = expected_span(resource, scope, span, "demo", "mapping")
        tally.add(expected, stored.get((expected["trace_id"], expected["span_id"])), resource, span)
    # The cut values: at most 1 MiB, a prefix of what was sent, and listed with their size.
    cut = stored.get((spans[20].trace_id.hex(), spans[20].span_id.hex()))
    if cut is None:
        report.check("attributes over 1 MiB are cut", False, "span not stored")
        return
    huge = ((cut.get("attributes") or {}).get("app") or {}).get("huge")
    listed = {e["key"]: e.get("original_bytes") for e in cut["attributes"].get("otel", {}).get("truncated", [])}
    sent_huge = next(kv.value.string_value for kv in spans[20].attributes if kv.key == "app.huge")
    sent_input = next(kv.value.string_value for kv in spans[20].attributes if kv.key == "gen_ai.input.messages")
    problems = []
    if (
        not isinstance(huge, str)
        or len(huge.encode()) > MIB
        or not sent_huge.startswith(huge)
        or len(huge.encode()) < MIB - 4
    ):
        problems.append(
            f"app.huge: {len(huge.encode()) if isinstance(huge, str) else huge!r} bytes, prefix={isinstance(huge, str) and sent_huge.startswith(huge)}"
        )
    cut_input = cut.get("input")
    if not isinstance(cut_input, str) or value_size(cut_input) > MIB or not sent_input.startswith(cut_input):
        problems.append(
            f"input: {value_size(cut_input)} bytes, a prefix of the sent text: {isinstance(cut_input, str) and sent_input.startswith(cut_input)}"
        )
    for key in ("app.huge", "gen_ai.input.messages"):
        if not isinstance(listed.get(key), int) or listed[key] <= MIB:
            problems.append(f"otel.truncated lacks {key} with its size (has {listed})")
    if cut["attributes"].get("app", {}).get("small") != "fits":
        problems.append("a small attribute of the same span was changed")
    report.check(
        "attributes over 1 MiB are cut",
        not problems,
        f"sent app.huge {len(sent_huge.encode())} bytes and input {len(sent_input.encode())} bytes; stored app.huge {len(huge.encode()) if isinstance(huge, str) else '?'} bytes, input {value_size(cut_input)} bytes; otel.truncated {listed}"
        + ("; " + "; ".join(problems) if problems else ""),
    )


def check_encodings(report: Report, api: Api):
    """The same spans as protobuf, protobuf+gzip, JSON and JSON+gzip are stored identically; other types get 415, garbage 400."""
    results = {}
    for fmt, gz in (("protobuf", False), ("protobuf", True), ("json", False), ("json", True)):
        namespace = f"enc-{fmt}{'-gzip' if gz else ''}"
        trace = ids(2, 0x656E6301, 16)
        spans = [
            make_span(
                trace,
                ids(1, 0x656E6301, 8),
                "root",
                BASE_NS,
                BASE_NS + 900,
                kind=2,
                attrs={"gen_ai.operation.name": "invoke_agent", "x": "ü ✓"},
            ),
            make_span(
                trace,
                ids(2, 0x656E6301, 8),
                "child",
                BASE_NS + 5,
                BASE_NS + 800,
                ids(1, 0x656E6301, 8),
                kind=3,
                attrs={"gen_ai.operation.name": "chat", "gen_ai.usage.input_tokens": 5, "big": 2**62},
            ),
        ]
        response = api.export_request(
            make_request([({"tracelake.tenant": "demo", "tracelake.namespace": namespace}, spans)]), fmt, gz
        )
        body = api.trace("demo", namespace, trace.hex()) if response.status_code == 200 else None
        for span in (body or {}).get("spans", []):
            span.pop("namespace", None)  # each encoding went to its own namespace, named in the resource too
            span["attributes"]["resource"]["tracelake"].pop("namespace", None)
        results[(fmt, gz)] = (response.status_code, response.headers.get("Content-Type"), body and body["spans"])
    first = results[("protobuf", False)][2]
    same = all(r[0] == 200 and r[2] == first and first for r in results.values())
    types_ok = results[("protobuf", False)][1].startswith("application/x-protobuf") and results[("json", False)][
        1
    ].startswith("application/json")
    bad_type = requests.post(
        api.base + OTLP_PATH, data=b"{}", headers=api.headers(None, {"Content-Type": "text/plain"}), timeout=30
    )
    garbage = requests.post(
        api.base + OTLP_PATH,
        data=b"\xff\xfenot protobuf",
        headers=api.headers(None, {"Content-Type": "application/x-protobuf"}),
        timeout=30,
    )
    bad_json = requests.post(
        api.base + OTLP_PATH,
        data=b'{"resourceSpans": [',
        headers=api.headers(None, {"Content-Type": "application/json"}),
        timeout=30,
    )
    bad_gzip = requests.post(
        api.base + OTLP_PATH,
        data=b"not gzip",
        headers=api.headers(None, {"Content-Type": "application/json", "Content-Encoding": "gzip"}),
        timeout=30,
    )
    report.check(
        "protobuf and JSON, plain or gzipped",
        same
        and types_ok
        and bad_type.status_code == 415
        and garbage.status_code == 400
        and bad_json.status_code == 400
        and bad_gzip.status_code == 400,
        f"4 encodings -> HTTP {sorted({r[0] for r in results.values()})}, stored spans identical: {same}; response types {results[('protobuf', False)][1]} / {results[('json', False)][1]}; "
        f"text/plain -> {bad_type.status_code}, bad protobuf -> {garbage.status_code}, bad JSON -> {bad_json.status_code} {bad_json.text[:80]!r}, bad gzip -> {bad_gzip.status_code}",
    )


def check_partial(report: Report, api: Api, fmt: str):
    namespace = f"partial-{fmt}"
    prefix = 0x70617231 if fmt == "protobuf" else 0x70617232
    trace = ids(1, prefix, 16)
    root = ids(1, prefix, 8)
    spans = [make_span(trace, root, "batch root", BASE_NS, BASE_NS + 10_000_000, kind=2)]
    for n in range(2, 101):
        spans.append(
            make_span(
                trace,
                ids(n, prefix, 8),
                f"step {n}",
                BASE_NS + n * 1000,
                BASE_NS + n * 1000 + 500,
                root,
                attrs={"step": n},
            )
        )
    invalid = {
        17: ("all-zero trace id", dict(trace_id=b"\x00" * 16)),
        42: ("span id of 4 bytes", dict(span_id=b"\x01\x02\x03\x04")),
        77: ("end before start", dict(end_time_unix_nano=BASE_NS)),
    }
    bad_ids = []
    for n, (_, change) in invalid.items():
        for field, value in change.items():
            setattr(spans[n - 1], field, value)
        bad_ids.append((spans[n - 1].trace_id.hex(), spans[n - 1].span_id.hex()))
    response = api.export_request(
        make_request([({"tracelake.tenant": "demo", "tracelake.namespace": namespace}, spans)]), fmt
    )
    rejected, message = partial_success(response) if response.status_code == 200 else (None, response.text)
    body = api.trace("demo", namespace, trace.hex())
    stored_ids = {s["span_id"] for s in (body or {}).get("spans", [])}
    valid_ids = {s.span_id.hex() for i, s in enumerate(spans, start=1) if i not in invalid}
    entry = api.namespace_entry("demo", namespace)
    named = all(f"{t}/{s}" in message for t, s in bad_ids) if message else False
    report.check(
        f"100 spans with 3 invalid: 97 saved, the 3 reported ({fmt})",
        response.status_code == 200
        and rejected == 3
        and stored_ids == valid_ids
        and named
        and entry
        and entry["span_count"] == 97,
        f"HTTP {response.status_code}, rejected_spans {rejected}, stored {len(stored_ids)} (all 97 valid: {stored_ids == valid_ids}), span_count {entry and entry['span_count']}; "
        f"error_message names all 3: {named}: {message!r}"[:700],
    )


def snapshot(api: Api, tenant: str, namespace: str, trace_ids) -> dict:
    return {
        "namespace": api.namespace_entry(tenant, namespace),
        "traces": {t: api.trace(tenant, namespace, t) for t in sorted(trace_ids)},
        "search": api.search_all(tenant, namespace),
    }


def check_reexport(report: Report, api: Api, dump: Path, fmt: str, stage: str):
    loaded = load_dump(dump)
    summary = json.loads((dump / "summary.json").read_text())
    tenant, namespace = summary["tenant"], summary["namespace"]
    trace_ids = [t["trace_id"] for t in summary["traces"]]
    before = snapshot(api, tenant, namespace, trace_ids)
    time.sleep(0.01)  # so a rewrite would move last_write_time (millisecond precision)
    statuses, rejected = Counter(), 0
    for _, _, raw, headers in loaded:
        response = api.export(raw, headers)
        statuses[response.status_code] += 1
        if response.status_code == 200:
            rejected += partial_success(response)[0]
    after = snapshot(api, tenant, namespace, trace_ids)
    changed = [k for k in before if before[k] != after[k]]
    report.check(
        f"re-exporting has no effect ({fmt}, {stage})",
        bool(loaded)
        and before["namespace"] is not None
        and statuses == Counter({200: len(loaded)})
        and rejected == 0
        and not changed,
        f"re-sent {len(loaded)} requests as they were first sent: HTTP {dict(statuses)}, rejected {rejected}; "
        f"span_count {before['namespace'] and before['namespace']['span_count']} -> {after['namespace'] and after['namespace']['span_count']}, "
        f"last_write_time {before['namespace'] and before['namespace']['last_write_time']} -> {after['namespace'] and after['namespace']['last_write_time']}, "
        f"{len(trace_ids)} trace bodies and the search listing {'unchanged' if not changed else 'CHANGED: ' + ', '.join(changed)}",
    )


def tree_batches() -> tuple[list[ExportTraceServiceRequest], list[Span], dict[str, str]]:
    """Two traces whose spans arrive children first, out of time order, some children starting before their parents."""
    resource = {"tracelake.tenant": "demo", "tracelake.namespace": "trees", "service.name": "trees"}
    t = BASE_NS + 3_600_000_000_000
    a = ids(1, 0x74726565, 16)
    sid = lambda n: ids(n, 0x74726565, 8)  # noqa: E731
    ms = 1_000_000
    # Trace A: R -> (A -> (A1, A2), B -> B1 -> B11); A1 starts 40 ms before R, B11 before B1 and B.
    R, A, B, A1, A2, B1, B11 = (sid(n) for n in range(1, 8))
    trace_a = {
        "R": make_span(a, R, "root", t, t + 900 * ms, kind=2),
        "A": make_span(a, A, "A", t + 10 * ms, t + 300 * ms, R),
        "A1": make_span(a, A1, "A1 (starts before the root)", t - 40 * ms, t + 50 * ms, A),
        "A2": make_span(a, A2, "A2", t + 200 * ms, t + 290 * ms, A),
        "B": make_span(a, B, "B", t + 400 * ms, t + 800 * ms, R),
        "B1": make_span(a, B1, "B1", t + 450 * ms, t + 700 * ms, B),
        "B11": make_span(a, B11, "B11 (starts before B1 and B)", t + 380 * ms, t + 500 * ms, B1),
    }
    # Trace B: a root that starts after every other span of its trace, a chain of 5 in reverse time.
    b = ids(2, 0x74726565, 16)
    chain = [
        make_span(
            b,
            sid(100 + n),
            f"level {n}",
            t - n * 10 * ms,
            t + 100 * ms - n * ms,
            sid(99 + n) if n else b"",
            kind=2 if n == 0 else 1,
        )
        for n in range(6)
    ]
    requests_ = [
        make_request([(resource, [trace_a["B11"], trace_a["A2"], chain[5], chain[3]])]),
        make_request([(resource, [trace_a["A1"], trace_a["B1"], chain[4], trace_a["B"]])]),
        make_request([(resource, [chain[1], trace_a["R"], chain[2], trace_a["A"], chain[0]])]),
    ]
    roots = {a.hex(): R.hex(), b.hex(): chain[0].span_id.hex()}
    return requests_, list(trace_a.values()) + chain, roots


def check_tokens(report: Report, api: Api, tokens: dict, admin: str):
    """TRACELAKE_TENANT_TOKENS acme:<write>,globex:<write>,acme:<read>:read plus an admin token."""
    write, other_write, read = tokens["acme"], tokens["globex"], tokens["acme-read"]
    admin_api = Api(api.base, admin)
    t = BASE_NS + 7_200_000_000_000

    def one(n, tenant_attrs, namespace="tok"):
        trace = ids(n, 0x746F6B00, 16)
        return trace.hex(), make_request(
            [
                (
                    {**tenant_attrs, "tracelake.namespace": namespace},
                    [make_span(trace, ids(n, 0x746F6B00, 8), f"span {n}", t, t + 1000, kind=2)],
                )
            ]
        )

    results = []
    own_id, own = one(1, {"tracelake.tenant": "acme"})
    r = api.export_request(own, token=write)
    results.append(
        ("acme token, tracelake.tenant=acme", r.status_code, 200, admin_api.trace("acme", "tok", own_id) is not None)
    )
    before = admin_api.get("/v1/namespaces?tenant_id=globex").json()
    other_id, other = one(2, {"tracelake.tenant": "globex"})
    r = api.export_request(other, token=write)
    stored = admin_api.trace("acme", "tok", other_id)
    in_own = (
        admin_api.trace("globex", "tok", other_id) is None
        and stored is not None
        and all(s["tenant_id"] == "acme" for s in stored["spans"])
    )
    results.append(("acme token, tracelake.tenant=globex (token wins, stored under acme)", r.status_code, 200, in_own))
    mixed = make_request(
        [
            (
                {"tracelake.tenant": "acme", "tracelake.namespace": "tok"},
                [make_span(ids(3, 0x746F6B00, 16), ids(3, 0x746F6B00, 8), "mixed ok", t, t + 1)],
            ),
            (
                {"tracelake.tenant": "globex", "tracelake.namespace": "tok"},
                [make_span(ids(4, 0x746F6B00, 16), ids(4, 0x746F6B00, 8), "mixed bad", t, t + 1)],
            ),
        ]
    )
    r = api.export_request(mixed, "json", token=write)
    in_own = all(
        admin_api.trace("acme", "tok", ids(n, 0x746F6B00, 16).hex()) is not None
        and admin_api.trace("globex", "tok", ids(n, 0x746F6B00, 16).hex()) is None
        for n in (3, 4)
    )
    results.append(("acme token, one acme + one globex resource (JSON; both stored under acme)", r.status_code, 200, in_own))
    after = admin_api.get("/v1/namespaces?tenant_id=globex").json()
    results.append(("globex untouched by those two (its namespace list is unchanged)", 200, 200, before == after))
    fb_id, fb = one(5, {"service.namespace": "globex"})
    r = api.export_request(fb, token=write)
    results.append(
        (
            "acme token, service.namespace=globex (overridden, stored under acme)",
            r.status_code,
            200,
            admin_api.trace("acme", "tok", fb_id) is not None and admin_api.trace("globex", "tok", fb_id) is None,
        )
    )
    ro_id, ro = one(6, {"tracelake.tenant": "acme"})
    r = api.export_request(ro, token=read)
    results.append(("read-only acme token", r.status_code, 403, admin_api.trace("acme", "tok", ro_id) is None))
    r = api.export_request(ro, token="")
    results.append(("no token", r.status_code, 401, admin_api.trace("acme", "tok", ro_id) is None))
    r = api.export_request(ro, token="not-a-token")
    results.append(("unknown token", r.status_code, 401, admin_api.trace("acme", "tok", ro_id) is None))
    g_id, g = one(7, {"tracelake.tenant": "globex"})
    r = api.export_request(g, token=other_write)
    results.append(
        (
            "globex token, tracelake.tenant=globex",
            r.status_code,
            200,
            admin_api.trace("globex", "tok", g_id) is not None,
        )
    )
    a_id, a = one(8, {"tracelake.tenant": "globex"})
    r = api.export_request(a, token=admin)
    results.append(
        (
            "admin token, tracelake.tenant=globex (resource decides)",
            r.status_code,
            200,
            admin_api.trace("globex", "tok", a_id) is not None,
        )
    )
    ok = all(code == want and stored_ok for _, code, want, stored_ok in results)
    report.check(
        "a tenant token writes only to its own tenant",
        ok,
        "; ".join(
            f"{label}: HTTP {code} (want {want}){'' if stored_ok else ' STORAGE WRONG'}"
            for label, code, want, stored_ok in results
        ),
    )


def check_token_agent(report: Report, api: Api, dump: Path, admin: str):
    summary = json.loads((dump / "summary.json").read_text())
    admin_api = Api(api.base, admin)
    entry = admin_api.namespace_entry(summary["tenant"], summary["namespace"])
    report.check(
        "agent with a tenant token (--token)",
        summary["exported_ok"] == summary["spans"]
        and summary["rejected"] == 0
        and entry
        and entry["span_count"] == summary["spans"],
        f"{summary['exported_ok']}/{summary['spans']} spans accepted with the {summary['tenant']} write token; span_count {entry and entry['span_count']}",
    )


def check_rate_limit(report: Report, api: Api, rate: float, burst: int):
    t = BASE_NS + 10_800_000_000_000
    traces, responses = [], []
    for n in (1, 2):  # a full burst, then at once another: the second is over the limit
        trace = ids(n, 0x72617465, 16)
        root = ids(n * 1000, 0x72617465, 8)
        spans = [make_span(trace, root, "burst root", t, t + 1000, kind=2)]
        spans += [
            make_span(trace, ids(n * 1000 + k, 0x72617465, 8), f"s{k}", t + k, t + k + 1, root) for k in range(1, burst)
        ]
        traces.append(trace.hex())
        responses.append(
            api.export_request(
                make_request([({"tracelake.tenant": "ratelimited", "tracelake.namespace": "burst"}, spans)])
            )
        )
    retry_after = responses[1].headers.get("Retry-After")
    stored = [len((api.trace("ratelimited", "burst", trace) or {}).get("spans", [])) for trace in traces]
    report.check(
        "rate-limited tenant gets 429 with Retry-After",
        [r.status_code for r in responses] == [200, 429]
        and retry_after is not None
        and retry_after.strip().isdigit()
        and int(retry_after) >= 1
        and stored == [burst, 0],
        f"limit {rate:g} spans/s, burst {burst}; two requests of {burst} spans at once -> HTTP {[r.status_code for r in responses]}, Retry-After {retry_after!r}; "
        f"spans stored {stored} (a refused request stores nothing); body {responses[1].text[:100]!r}",
    )
    # The standard exporter waits for Retry-After and gets everything through.
    time.sleep(min(10.0, burst / rate + 1))
    with tempfile.TemporaryDirectory() as tmp:
        started = time.monotonic()
        proc = subprocess.run(
            [
                sys.executable,
                str(HERE / "agent.py"),
                "--endpoint",
                api.base + OTLP_PATH,
                "--spans",
                str(int(burst * 3)),
                "--batch-size",
                str(max(1, burst // 2)),
                "--tenant",
                "ratelimited",
                "--namespace",
                "agent",
                "--seed",
                "5",
                "--dump-dir",
                tmp,
            ],
            capture_output=True,
            text=True,
            timeout=600,
        )
        took = time.monotonic() - started
        summary = json.loads((Path(tmp) / "summary.json").read_text()) if (Path(tmp) / "summary.json").exists() else {}
    entry = api.namespace_entry("ratelimited", "agent")
    retries = proc.stderr.count("server answered 429")
    report.check(
        "the OTLP exporter retries after 429 and delivers every span",
        proc.returncode == 0 and retries > 0 and entry and entry["span_count"] == burst * 3,
        f"agent sent {burst * 3} spans in batches of {max(1, burst // 2)}: exit {proc.returncode}, {retries} answers 429 then retried, took {took:.1f}s, "
        f"span_count {entry and entry['span_count']} (accepted {summary.get('exported_ok')})",
    )


def check_unavailable(report: Report, api: Api):
    t = BASE_NS
    trace = ids(1, 0x726F6E6C, 16)
    request = make_request(
        [
            (
                {"tracelake.tenant": "demo", "tracelake.namespace": "read-only"},
                [make_span(trace, ids(1, 0x726F6E6C, 8), "x", t, t + 1)],
            )
        ]
    )
    response = api.export_request(request)
    value = response.headers.get("Retry-After")
    report.check(
        "a server that cannot write answers 503 with Retry-After",
        response.status_code == 503 and value is not None and value.strip().isdigit() and int(value) >= 1,
        f"read-only server: HTTP {response.status_code}, Retry-After {value!r}, body {response.text[:120]!r}",
    )


def check_fallbacks(report: Report, api: Api, env_api: Api | None, env_tenant: str | None, env_namespace: str | None):
    t = BASE_NS + 14_400_000_000_000
    problems = []
    # service.namespace / service.name when tracelake.* are absent.
    trace = ids(1, 0x66616C6C, 16)
    r = api.export_request(
        make_request(
            [
                (
                    {"service.namespace": "northwind", "service.name": "billing-svc"},
                    [make_span(trace, ids(1, 0x66616C6C, 8), "fallback", t, t + 1, kind=2)],
                )
            ]
        )
    )
    if r.status_code != 200 or api.trace("northwind", "billing-svc", trace.hex()) is None:
        problems.append(f"service.namespace/service.name: HTTP {r.status_code}, not stored under northwind/billing-svc")
    # tracelake.* win over service.*.
    trace2 = ids(2, 0x66616C6C, 16)
    r = api.export_request(
        make_request(
            [
                (
                    {
                        "tracelake.tenant": "demo",
                        "tracelake.namespace": "fallback-wins",
                        "service.namespace": "northwind",
                        "service.name": "billing-svc",
                    },
                    [make_span(trace2, ids(2, 0x66616C6C, 8), "explicit", t, t + 1)],
                )
            ]
        )
    )
    if r.status_code != 200 or api.trace("demo", "fallback-wins", trace2.hex()) is None:
        problems.append(f"tracelake.* over service.*: HTTP {r.status_code}")
    # Nothing names a tenant and the server has no TRACELAKE_OTLP_TENANT: rejected, with a reason.
    trace3 = ids(3, 0x66616C6C, 16)
    r = api.export_request(
        make_request(
            [
                ({"host.name": "x"}, [make_span(trace3, ids(3, 0x66616C6C, 8), "nowhere", t, t + 1)]),
                (
                    {"tracelake.tenant": "demo", "tracelake.namespace": "fallback-mixed"},
                    [make_span(trace3, ids(4, 0x66616C6C, 8), "somewhere", t, t + 1)],
                ),
            ]
        )
    )
    rejected, message = partial_success(r) if r.status_code == 200 else (None, r.text)
    if r.status_code != 200 or rejected != 1 or api.trace("demo", "fallback-mixed", trace3.hex()) is None:
        problems.append(f"no tenant anywhere: HTTP {r.status_code}, rejected {rejected} {message!r}")
    detail = f"service.namespace/service.name used when tracelake.* absent; tracelake.* preferred; a resource naming no tenant rejected ({message!r})"
    # Environment variables.
    if env_api is not None:
        trace4 = ids(5, 0x66616C6C, 16)
        r = env_api.export_request(
            make_request([({"host.name": "x"}, [make_span(trace4, ids(5, 0x66616C6C, 8), "env", t, t + 1)])])
        )
        if r.status_code != 200 or env_api.trace(env_tenant, env_namespace, trace4.hex()) is None:
            problems.append(
                f"TRACELAKE_OTLP_TENANT/NAMESPACE: HTTP {r.status_code}, not stored under {env_tenant}/{env_namespace}"
            )
        detail += f"; env fallback stored under {env_tenant}/{env_namespace}"
    report.check(
        "tenant and namespace from resource attributes, then environment",
        not problems,
        "; ".join(problems) if problems else detail,
    )


EDGE_ATTRIBUTES = {
    "edge.empty_list": [],
    "edge.nan": math.nan,
    "edge.inf": math.inf,
    "edge.neg_inf": -math.inf,
    "edge.list_with_nan": [1.5, math.nan],
    "edge.map": {"a": 1, "b.c": "d"},
    "edge.empty_map": {},
    "edge.empty_string": "",
    "tracelake.cost_usd": math.nan,
    "tracelake.score.quality": math.inf,
}
# How docs/otlp.md stores them: NaN and infinities as the strings OTLP/JSON writes (the cost
# and the score are not finite numbers, so they stay in attributes), empty lists and maps as they are.
EDGE_STORED = {
    "edge": {
        "empty_list": [],
        "nan": "NaN",
        "inf": "Infinity",
        "neg_inf": "-Infinity",
        "list_with_nan": [1.5, "NaN"],
        "map": {"a": 1, "b.c": "d"},
        "empty_map": {},
        "empty_string": "",
    },
    "tracelake": {"cost_usd": "NaN", "score": {"quality": "Infinity"}},
}


class _Captured(logging.Handler):
    def __init__(self):
        super().__init__(logging.WARNING)
        self.messages: list[str] = []

    def emit(self, record):
        self.messages.append(record.getMessage())


def check_sdk_edge_values(report: Report, api: Api, fmt: str):
    """Values the Python SDK accepts but JSON has no plain form for, through the standard exporter of fmt."""
    from opentelemetry.exporter.otlp.json.http.trace_exporter import OTLPSpanExporter as JSONExporter
    from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter as ProtobufExporter
    from opentelemetry.sdk.resources import Resource as SdkResource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    namespace = f"edge-values-{fmt}"
    exporter = (JSONExporter if fmt == "json" else ProtobufExporter)(endpoint=api.base + OTLP_PATH, timeout=10)
    results = []
    export = exporter.export
    exporter.export = lambda spans: results.append(export(spans)) or results[-1]
    kept = InMemorySpanExporter()
    provider = TracerProvider(
        resource=SdkResource.create(
            {"service.name": "edge-values", "tracelake.tenant": "demo", "tracelake.namespace": namespace}
        )
    )
    provider.add_span_processor(SimpleSpanProcessor(kept))
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    captured = _Captured()
    logging.getLogger("opentelemetry").addHandler(captured)
    try:
        with provider.get_tracer("tracelake.verify").start_as_current_span("edge values", attributes=EDGE_ATTRIBUTES):
            pass
        provider.shutdown()
    finally:
        logging.getLogger("opentelemetry").removeHandler(captured)
    sent = kept.get_finished_spans()
    request = encode_spans(sent)
    rs = request.resource_spans[0]
    span = rs.scope_spans[0].spans[0]
    resource = {kv.key: kv.value for kv in rs.resource.attributes}
    stored = fetch_spans(api, "demo", namespace, [span.trace_id.hex()]).get((span.trace_id.hex(), span.span_id.hex()))
    problems = []
    if [r.name for r in results] != ["SUCCESS"]:
        problems.append(f"export {[r.name for r in results]}: {' | '.join(captured.messages)[:300]}")
    if stored is None:
        problems.append("span not stored")
    else:
        attributes = stored.get("attributes") or {}
        got = {k: attributes.get(k) for k in EDGE_STORED}
        if got != EDGE_STORED:
            problems.append(f"stored {short(got)}, expected {short(EDGE_STORED)}")
        if stored.get("cost_usd") is not None or stored.get("scores"):
            problems.append(
                f"cost_usd {stored.get('cost_usd')!r}, scores {stored.get('scores')!r}: a NaN or infinite number filled a field"
            )
        diffs = compare_span(expected_span(resource, rs.scope_spans[0].scope, span, "demo", namespace), stored)
        problems += [f"{line}: {text}" for line, text in diffs.items()]
    report.check(
        f"empty lists and maps, NaN and infinities through the standard {fmt} exporter",
        not problems,
        "; ".join(problems)
        if problems
        else "exported and stored: empty list [], empty map {}, NaN/inf/-inf as 'NaN'/'Infinity'/'-Infinity', cost NaN and score inf left in attributes",
    )


def guarded(report: Report, name: str, fn, *args, **kwargs):
    """Run one check; an exception (a refused request, an unexpected body) is a FAIL of that check, not the end."""
    try:
        return fn(report, *args, **kwargs)
    except Exception as error:  # noqa: BLE001 - reported, and the other checks still run
        report.add("FAIL", name, f"{type(error).__name__}: {error}"[:600])
        return None


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Check TraceLake's OTLP endpoint through its HTTP API.")
    parser.add_argument("--server", required=True, help="plain server (no tokens)")
    parser.add_argument("--protobuf-dump", type=Path, help="agent.py --dump-dir of the protobuf run")
    parser.add_argument("--json-dump", type=Path, help="agent.py --dump-dir of the JSON run")
    parser.add_argument("--spans", type=int, default=1000, help="spans each agent run exported [1000]")
    parser.add_argument("--token-server", help="server with TRACELAKE_TENANT_TOKENS and TRACELAKE_API_TOKEN")
    parser.add_argument("--tenant-tokens", help="the tokens as acme=..,globex=..,acme-read=..")
    parser.add_argument("--admin-token", help="TRACELAKE_API_TOKEN of --token-server")
    parser.add_argument(
        "--token-dump", type=Path, help="agent.py --dump-dir of a run with --token against --token-server"
    )
    parser.add_argument("--rate-server", help="server with a low TRACELAKE_OTLP_SPANS_PER_SECOND")
    parser.add_argument("--rate", type=float, default=20, help="its spans per second [20]")
    parser.add_argument("--burst", type=int, default=40, help="its burst [40]")
    parser.add_argument("--env-tenant", help="TRACELAKE_OTLP_TENANT of --rate-server")
    parser.add_argument("--env-namespace", help="TRACELAKE_OTLP_NAMESPACE of --rate-server")
    parser.add_argument("--readonly-server", help="a TRACELAKE_READ_ONLY=1 server")
    args = parser.parse_args(argv)

    report = Report()
    api = Api(args.server)
    tally = MappingTally()
    agent_spans = {}
    for fmt, dump in (("protobuf", args.protobuf_dump), ("json", args.json_dump)):
        if dump is None:
            report.skip(f"1000 spans exported ({fmt})", "no dump given")
            continue
        result = guarded(report, f"1000 spans exported ({fmt})", check_agent_export, api, dump, fmt, tally, args.spans)
        if result is not None:
            agent_spans[fmt] = (dump, result[0])
    guarded(report, "mapping batch", check_mapping_batch, api, tally)
    tally.report(report, "round trip")
    guarded(report, "protobuf and JSON, plain or gzipped", check_encodings, api)
    for fmt in ("protobuf", "json"):
        guarded(
            report,
            f"empty lists and maps, NaN and infinities through the standard {fmt} exporter",
            check_sdk_edge_values,
            api,
            fmt,
        )
    for fmt in ("protobuf", "json"):
        guarded(report, f"100 spans with 3 invalid ({fmt})", check_partial, api, fmt)
    # Trees: the agent's traces (children exported before parents, some children pre-dating them) and two built ones.
    tree_requests, tree_spans, tree_roots = tree_batches()
    statuses = []
    for tree_request, fmt in zip(tree_requests, ("protobuf", "json", "protobuf"), strict=True):
        response = api.export_request(tree_request, fmt)
        statuses.append(response.status_code if response.status_code != 200 else partial_success(response)[0] or 200)
    report.check("tree batches accepted (3 requests, children first)", statuses == [200, 200, 200], f"HTTP {statuses}")
    tree_sets = [("trees", "demo", "trees", tree_spans, tree_roots)]
    for fmt, (dump, spans) in agent_spans.items():
        summary = json.loads((dump / "summary.json").read_text())
        roots = {s.trace_id.hex(): s.span_id.hex() for _, _, s in spans if not s.parent_span_id}
        skewed = sum(1 for _, _, s in spans if any(kv.key == "host.clock_skew_suspected" for kv in s.attributes))
        tree_sets.append(
            (
                f"agent {fmt} ({skewed} children pre-date their parent)",
                summary["tenant"],
                summary["namespace"],
                [s for _, _, s in spans],
                roots,
            )
        )
    for label, tenant, namespace, spans, roots in tree_sets:
        guarded(
            report,
            f"trees correct out of order: {label}",
            check_trees,
            api,
            f"trees correct out of order: {label}",
            tenant,
            namespace,
            spans,
            roots,
        )
    for fmt, (dump, _) in agent_spans.items():
        guarded(report, f"re-exporting has no effect ({fmt}, spans hot)", check_reexport, api, dump, fmt, "spans hot")
    if args.rate_server:
        guarded(
            report,
            "tenant and namespace fallbacks",
            check_fallbacks,
            api,
            Api(args.rate_server),
            args.env_tenant,
            args.env_namespace,
        )
    else:
        guarded(report, "tenant and namespace fallbacks", check_fallbacks, api, None, None, None)
    # Compact, then trees and re-export again against segments.
    try:
        response = api.post("/v1/compact", {})
        report.check(
            "compaction",
            response.status_code == 200,
            f"POST /v1/compact -> HTTP {response.status_code} {response.text[:160]}",
        )
    except requests.RequestException as error:
        report.add("FAIL", "compaction", str(error))
    for label, tenant, namespace, spans, roots in tree_sets:
        guarded(
            report,
            f"trees correct out of order, compacted: {label}",
            check_trees,
            api,
            f"trees correct out of order, compacted: {label}",
            tenant,
            namespace,
            spans,
            roots,
        )
    for fmt, (dump, _) in agent_spans.items():
        guarded(
            report,
            f"re-exporting has no effect ({fmt}, spans compacted)",
            check_reexport,
            api,
            dump,
            fmt,
            "spans compacted",
        )

    if args.token_server and args.tenant_tokens and args.admin_token:
        tokens = dict(item.split("=", 1) for item in args.tenant_tokens.split(","))
        guarded(
            report,
            "a tenant token writes only to its own tenant",
            check_tokens,
            Api(args.token_server),
            tokens,
            args.admin_token,
        )
        if args.token_dump:
            guarded(
                report,
                "agent with a tenant token (--token)",
                check_token_agent,
                Api(args.token_server),
                args.token_dump,
                args.admin_token,
            )
    else:
        report.skip("a tenant token writes only to its own tenant", "no --token-server")
    if args.rate_server:
        guarded(report, "rate limit", check_rate_limit, Api(args.rate_server), args.rate, args.burst)
    else:
        report.skip("rate-limited tenant gets 429 with Retry-After", "no --rate-server")
    if args.readonly_server:
        guarded(
            report,
            "a server that cannot write answers 503 with Retry-After",
            check_unavailable,
            Api(args.readonly_server),
        )
    else:
        report.skip("a server that cannot write answers 503 with Retry-After", "no --readonly-server")

    counts = Counter(status for status, _, _ in report.results)
    print(f"\nverify: {counts['PASS']} passed, {counts['FAIL']} failed, {counts['SKIP']} skipped")
    return 1 if counts["FAIL"] else 0


if __name__ == "__main__":
    sys.exit(main())

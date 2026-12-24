#!/usr/bin/env python3
"""OTel GenAI OTLP benchmark for TraceLake.

A repo-local benchmark protocol built on the OpenTelemetry GenAI semantic
conventions and OTLP/HTTP: deterministic agent traces are exported to
`POST /otlp/v1/traces` and then queried through the public HTTP API with
exact oracles derived from the same corpus. It is *not* an official
OpenTelemetry benchmark; it is a reproducible workload shaped like an LLM
tracing stack.

Run against a started server:

    python3 benchmark/otel-genai-otlp/bench.py \
        --server http://127.0.0.1:18080 \
        --traces 1000 --spans-per-trace 10 --payload-bytes 1024 \
        --batch-spans 64 --ingest-concurrency 8 \
        --query-iterations 20 --query-concurrency 4 \
        --mixed-seconds 10 \
        --output target/otel-genai-benchmark.json

Only the Python standard library is required. OTLP/JSON is used as the wire
format; gzip compression and a bearer token are supported.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import http.client
import json
import os
import platform
import random
import socket
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse

MIB = 1024 * 1024
# OTLP exporters retry 429/503; the server answers 503 when its four decode
# slots are all busy, so a client with more workers retries like one.
INGEST_RETRIES = 8
DEFAULT_START_NS = 1_766_500_000_000_000_000  # a fixed 2026 timestamp
TRACE_SPACING_NS = 10_000_000_000  # 10 s between traces keeps recency strict
MODELS = (
    ("gpt-4o", "openai"),
    ("claude-sonnet-4", "anthropic"),
)
WORDS = (
    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
    "india", "juliet", "kilo", "lima", "mike", "november", "oscar", "papa",
    "quebec", "romeo", "sierra", "tango", "uniform", "victor", "whiskey",
    "xray", "yankee", "zulu", "latency", "tokens", "prompt", "context",
    "retrieval", "tool", "answer", "summary", "invoice", "customer", "ticket",
)


# ---------------------------------------------------------------------------
# Small HTTP client with per-thread keep-alive connections.
# ---------------------------------------------------------------------------


class ApiError(Exception):
    def __init__(self, status: int, body: Any, path: str) -> None:
        super().__init__(f"HTTP {status} from {path}: {body}")
        self.status = status
        self.body = body
        self.path = path


class Api:
    """Minimal JSON HTTP client; one instance per thread reuses its socket."""

    def __init__(self, server: str, token: str | None) -> None:
        parsed = urlparse(server)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError(f"bad server URL: {server}")
        self.scheme = parsed.scheme
        self.host = parsed.hostname
        self.port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self.base = parsed.path.rstrip("/")
        self.token = token
        self.connection: http.client.HTTPConnection | None = None

    def _connect(self) -> http.client.HTTPConnection:
        if self.connection is None:
            cls = (
                http.client.HTTPSConnection
                if self.scheme == "https"
                else http.client.HTTPConnection
            )
            self.connection = cls(self.host, self.port, timeout=120)
        return self.connection

    def request(
        self,
        method: str,
        path: str,
        body: bytes | None = None,
        content_type: str | None = None,
        extra_headers: dict[str, str] | None = None,
        *,
        raw: bool = False,
    ) -> tuple[int, Any, dict[str, str]]:
        headers: dict[str, str] = {"accept": "application/json"}
        if content_type:
            headers["content-type"] = content_type
        if self.token:
            headers["authorization"] = f"Bearer {self.token}"
        if extra_headers:
            headers.update(extra_headers)
        url = self.base + path
        for attempt in range(2):
            try:
                connection = self._connect()
                connection.request(method, url, body=body, headers=headers)
                response = connection.getresponse()
                payload = response.read()
                status = response.status
                response_headers = {
                    key.lower(): value for key, value in response.getheaders()
                }
                break
            except (http.client.HTTPException, OSError):
                self.close()
                if attempt == 1:
                    raise
        if raw:
            return status, payload, response_headers
        decoded: Any = None
        if payload:
            try:
                decoded = json.loads(payload.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                decoded = payload.decode("utf-8", errors="replace")
        if status >= 400:
            raise ApiError(status, decoded, path)
        return status, decoded, response_headers

    def json(
        self,
        method: str,
        path: str,
        body: Any | None = None,
        *,
        extra_headers: dict[str, str] | None = None,
    ) -> Any:
        data = (
            json.dumps(body, separators=(",", ":")).encode()
            if body is not None
            else None
        )
        _, decoded, _ = self.request(
            method,
            path,
            data,
            "application/json" if data is not None else None,
            extra_headers,
        )
        return decoded

    def close(self) -> None:
        if self.connection is not None:
            try:
                self.connection.close()
            except OSError:
                pass
            self.connection = None

    def __del__(self) -> None:
        self.close()


# ---------------------------------------------------------------------------
# Corpus and oracles.
# ---------------------------------------------------------------------------


def attr(key: str, value: Any) -> dict[str, Any]:
    if isinstance(value, bool):
        return {"key": key, "value": {"boolValue": value}}
    if isinstance(value, int):
        return {"key": key, "value": {"intValue": str(value)}}
    if isinstance(value, float):
        return {"key": key, "value": {"doubleValue": value}}
    return {"key": key, "value": {"stringValue": str(value)}}


def hex_id(seed: int, *parts: Any, length: int) -> str:
    text = "|".join([str(seed), *[str(part) for part in parts]])
    return hashlib.md5(text.encode()).hexdigest()[:length]


def words_text(rng: random.Random, target: int) -> str:
    out: list[str] = []
    size = 0
    while size < target:
        word = rng.choice(WORDS)
        out.append(word)
        size += len(word) + 1
    return " ".join(out)[:target]


class Corpus:
    """Deterministic OTel GenAI traces and every query answer over them."""

    def __init__(
        self,
        seed: int,
        traces: int,
        spans_per_trace: int,
        payload_bytes: int,
    ) -> None:
        if spans_per_trace != 10:
            raise SystemExit(
                "the GenAI corpus has ten spans per trace; "
                "use --spans-per-trace 10"
            )
        self.seed = seed
        self.traces = traces
        self.payload_bytes = payload_bytes
        self.start_ns = DEFAULT_START_NS
        self.trace_ids: list[str] = []
        self.failed: list[int] = []
        self.requests: list[dict[str, Any]] = []
        self.spans: list[dict[str, Any]] = []
        self.per_trace: list[list[dict[str, Any]]] = []
        self.model_totals: dict[str, dict[str, Any]] = {}
        for model, _ in MODELS:
            self.model_totals[model] = {
                "count": 0,
                "tokens": 0,
                "cost": 0.0,
                "latencies": [],
            }
        self.null_model_count = 0
        self._build()

    def _build(self) -> None:
        rng = random.Random(self.seed)
        for index in range(self.traces):
            trace_id = hex_id(self.seed, "trace", index, length=32)
            self.trace_ids.append(trace_id)
            failed = index % 9 == 8
            if failed:
                self.failed.append(index)
            trace_start = self.start_ns + index * TRACE_SPACING_NS
            trace_spans: list[dict[str, Any]] = []
            root_id = hex_id(self.seed, "span", index, "root", length=16)

            def span(
                name: str,
                parent: str,
                start: int,
                duration_ns: int,
                attributes: list[dict[str, Any]],
                *,
                kind: int = 1,
                error: str | None = None,
                identity: str | None = None,
            ) -> dict[str, Any]:
                span_id = hex_id(
                    self.seed, "span", index, identity or name, length=16
                )
                status = {"code": 2, "message": error or ""} if error else {"code": 1}
                entry = {
                    "traceId": trace_id,
                    "spanId": span_id,
                    "parentSpanId": parent,
                    "name": name,
                    "kind": kind,
                    "startTimeUnixNano": str(start),
                    "endTimeUnixNano": str(start + duration_ns),
                    "status": status,
                    "attributes": attributes,
                }
                trace_spans.append(entry)
                return entry

            def payload(label: str, salt: int) -> str:
                seed = self.seed * 1000003 + index * 7919 + salt
                return json.dumps(
                    [
                        {
                            "role": label,
                            "content": words_text(
                                random.Random(seed), self.payload_bytes
                            ),
                        }
                    ],
                    separators=(",", ":"),
                )

            root_error = "timeout after 30s: ticket escalation failed" if failed else None
            span(
                "invoke_agent",
                root_id,
                trace_start,
                900_000_000,
                [
                    attr("gen_ai.operation.name", "invoke_agent"),
                    attr("gen_ai.agent.name", "support-agent"),
                ],
                error=None,
            )
            # Give the root its own id: the helper derived ids from the name,
            # so the root's parent must be empty, not its own id.
            trace_spans[0]["spanId"] = root_id
            trace_spans[0]["parentSpanId"] = ""

            model, provider = MODELS[index % 2]
            prompt_tokens = 100 + index % 50
            completion_tokens = 20 + index % 20
            cost = round(prompt_tokens * 0.000002 + completion_tokens * 0.000008, 8)

            chat_attrs = [
                attr("gen_ai.operation.name", "chat"),
                attr("gen_ai.request.model", model),
                attr("gen_ai.provider.name", provider),
                attr("gen_ai.usage.input_tokens", prompt_tokens),
                attr("gen_ai.usage.output_tokens", completion_tokens),
                attr("tracelake.cost_usd", cost),
            ]
            chat_one_error = root_error if failed else None
            chat_one_start = trace_start + 50_000_000
            chat_one_duration = 250_000_000 + (index % 7) * 10_000_000
            chat_attrs_one = list(chat_attrs)
            chat_attrs_one.append(attr("gen_ai.input.messages", payload("user", 1)))
            output_one = (
                "the tool call failed with timeout after 30s"
                if failed
                else words_text(random.Random(self.seed * 1000003 + index * 7919 + 2), self.payload_bytes)
            )
            chat_attrs_one.append(
                attr(
                    "gen_ai.output.messages",
                    json.dumps(
                        [{"role": "assistant", "content": output_one}],
                        separators=(",", ":"),
                    ),
                )
            )
            span(
                "chat",
                root_id,
                chat_one_start,
                chat_one_duration,
                chat_attrs_one,
                kind=3,
                error=chat_one_error,
                identity="chat-1",
            )
            chat_two_start = chat_one_start + chat_one_duration + 20_000_000
            chat_two_duration = 180_000_000 + (index % 5) * 10_000_000
            chat_attrs_two = list(chat_attrs)
            chat_attrs_two.append(attr("gen_ai.input.messages", payload("user", 1)))
            chat_attrs_two.append(
                attr(
                    "gen_ai.output.messages",
                    json.dumps(
                        [
                            {
                                "role": "assistant",
                                "content": words_text(
                                    random.Random(self.seed * 1000003 + index * 7919 + 3),
                                    self.payload_bytes,
                                ),
                            }
                        ],
                        separators=(",", ":"),
                    ),
                )
            )
            span(
                "chat",
                root_id,
                chat_two_start,
                chat_two_duration,
                chat_attrs_two,
                kind=3,
                identity="chat-2",
            )
            tool_one_start = chat_one_start + 40_000_000
            span(
                "execute_tool lookup_invoice",
                root_id,
                tool_one_start,
                45_000_000,
                [
                    attr("gen_ai.operation.name", "execute_tool"),
                    attr("gen_ai.tool.name", "lookup_invoice"),
                ],
                kind=3,
            )
            span(
                "execute_tool refund_policy",
                root_id,
                tool_one_start + 60_000_000,
                40_000_000,
                [
                    attr("gen_ai.operation.name", "execute_tool"),
                    attr("gen_ai.tool.name", "refund_policy"),
                ],
                kind=3,
            )
            span(
                "chain plan",
                root_id,
                trace_start + 10_000_000,
                30_000_000,
                [attr("tracelake.span_type", "chain")],
            )
            span(
                "chain verify",
                hex_id(self.seed, "span", index, "chain plan", length=16),
                trace_start + 80_000_000,
                25_000_000,
                [attr("tracelake.span_type", "chain")],
            )
            span(
                "embeddings",
                root_id,
                trace_start + 90_000_000,
                35_000_000,
                [
                    attr("gen_ai.operation.name", "embeddings"),
                    attr("gen_ai.request.model", model),
                    attr("gen_ai.provider.name", provider),
                ],
                kind=3,
            )
            span(
                "retriever kb",
                root_id,
                trace_start + 130_000_000,
                50_000_000,
                [attr("tracelake.span_type", "retriever")],
            )
            span(
                "eval quality",
                root_id,
                trace_start + 860_000_000,
                20_000_000,
                [
                    attr("tracelake.span_type", "eval"),
                    attr("tracelake.score.relevance", 0.85 if not failed else 0.4),
                ],
            )
            assert len(trace_spans) == 10, len(trace_spans)
            # Aggregate oracle over every span, grouped by its model:
            # the two chat spans and the embeddings span carry a model.
            for entry in trace_spans:
                keys = {item["key"] for item in entry["attributes"]}
                latency_ms = (
                    int(entry["endTimeUnixNano"])
                    - int(entry["startTimeUnixNano"])
                ) / 1_000_000
                if "gen_ai.request.model" not in keys:
                    self.null_model_count += 1
                    continue
                group = self.model_totals[model]
                group["count"] += 1
                group["latencies"].append(latency_ms)
                if "gen_ai.usage.input_tokens" in keys:
                    group["tokens"] += prompt_tokens + completion_tokens
                if "tracelake.cost_usd" in keys:
                    group["cost"] += cost
            self.per_trace.append(trace_spans)
            for entry in trace_spans:
                self.spans.append(entry)
        self.total_spans = len(self.spans)
        self.requests = self._requests()

    def _requests(self) -> list[dict[str, Any]]:
        trace_ids = self.trace_ids
        failed_trace_ids = [trace_ids[index] for index in self.failed]
        # Every span of trace i is within its 10 s window, so recency orders
        # traces by descending index.
        recent_expected = list(reversed(trace_ids))
        failed_expected = list(reversed(failed_trace_ids))
        return {
            "recent": recent_expected,
            "failed": failed_expected,
            "text_timeout": failed_expected,
            "total_spans": self.total_spans,
        }

    def otlp_body(self, indices: list[int]) -> bytes:
        spans = []
        for index in indices:
            spans.extend(self.per_trace[index])
        resource = {
            "resource": {
                "attributes": [
                    attr("service.name", "genai-benchmark"),
                    attr("tracelake.tenant", "bench"),
                    attr("tracelake.namespace", "otel-genai"),
                ]
            },
            "scopeSpans": [
                {
                    "scope": {"name": "tracelake-benchmark", "version": "0.1.0"},
                    "spans": spans,
                }
            ],
        }
        return json.dumps(
            {"resourceSpans": [resource]}, separators=(",", ":")
        ).encode()

    def expected_trace_shape(self, index: int) -> dict[str, Any]:
        trace = self.per_trace[index]
        spans: dict[str, dict[str, Any]] = {}
        for entry in trace:
            tokens = None
            model = None
            provider = None
            cost = None
            for item in entry["attributes"]:
                value = item["value"]
                if item["key"] == "gen_ai.usage.input_tokens":
                    prompt = int(value["intValue"])
                    tokens = {"prompt": prompt}
                elif item["key"] == "gen_ai.usage.output_tokens":
                    completion = int(value["intValue"])
                    tokens = {**(tokens or {}), "completion": completion}
                elif item["key"] == "gen_ai.request.model":
                    model = value["stringValue"]
                elif item["key"] == "gen_ai.provider.name":
                    provider = value["stringValue"]
                elif item["key"] == "tracelake.cost_usd":
                    cost = value["doubleValue"]
            if tokens is not None:
                tokens["total"] = tokens["prompt"] + tokens["completion"]
            spans[entry["spanId"]] = {
                "parent": entry["parentSpanId"] or None,
                "name": entry["name"],
                "status": "error" if entry["status"]["code"] == 2 else "ok",
                "model": model,
                "provider": provider,
                "tokens": tokens,
                "cost": cost,
            }
        return spans


# ---------------------------------------------------------------------------
# Statistics helpers.
# ---------------------------------------------------------------------------


def percentile(samples: list[float], fraction: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    rank = max(1, min(len(ordered), int((fraction * len(ordered) + 0.999999))))
    return ordered[rank - 1]


def summarize(samples: list[float]) -> dict[str, Any]:
    if not samples:
        return {"count": 0}
    ordered = sorted(samples)
    return {
        "count": len(ordered),
        "min_ms": round(ordered[0], 3),
        "median_ms": round(statistics.median(ordered), 3),
        "p95_ms": round(percentile(ordered, 0.95), 3),
        "p99_ms": round(percentile(ordered, 0.99), 3),
        "max_ms": round(ordered[-1], 3),
        "mean_ms": round(statistics.fmean(ordered), 3),
    }


def timed(call) -> tuple[Any, float]:
    started = time.perf_counter_ns()
    result = call()
    elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
    return result, elapsed_ms


# ---------------------------------------------------------------------------
# Workload phases.
# ---------------------------------------------------------------------------


def get_health(api: Api, timeout_s: float = 60.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            _, body, _ = api.request("GET", "/health", raw=True)
            if body:
                parsed = json.loads(body)
                if parsed.get("status") == "ok":
                    return parsed
        except Exception as error:  # noqa: BLE001 - readiness polling
            last = error
        time.sleep(0.1)
    raise SystemExit(f"server did not become ready: {last}")


def ingest(
    server: str,
    token: str | None,
    corpus: Corpus,
    tenant: str,
    namespace: str,
    batch_spans: int,
    concurrency: int,
    gzip_body: bool,
) -> dict[str, Any]:
    batch_traces = max(1, batch_spans // 10)
    batches: list[list[int]] = [
        list(range(start, min(start + batch_traces, corpus.traces)))
        for start in range(0, corpus.traces, batch_traces)
    ]
    payloads = [corpus.otlp_body(indices) for indices in batches]
    if gzip_body:
        payloads = [gzip.compress(body) for body in payloads]
    headers = {
        "content-type": "application/json",
        "accept": "application/json",
    }
    if gzip_body:
        headers["content-encoding"] = "gzip"

    worker_local = threading.local()

    def api() -> Api:
        client = getattr(worker_local, "api", None)
        if client is None:
            client = Api(server, token)
            worker_local.api = client
        return client

    latencies: list[float] = []
    errors: list[str] = []
    rejected = 0
    lock = threading.Lock()

    retries = 0

    def send(index: int) -> None:
        nonlocal rejected, retries
        started = time.perf_counter_ns()
        try:
            attempt = 0
            while True:
                status, body, response_headers = api().request(
                    "POST",
                    "/otlp/v1/traces",
                    payloads[index],
                    headers["content-type"],
                    {
                        key: value
                        for key, value in headers.items()
                        if key not in ("content-type", "accept")
                    }
                    or None,
                    raw=True,
                )
                attempt += 1
                if status in (429, 503) and attempt <= INGEST_RETRIES:
                    delay = float(response_headers.get("retry-after", "0.1"))
                    time.sleep(min(delay, 5.0))
                    with lock:
                        retries += 1
                    continue
                break
            elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            with lock:
                latencies.append(elapsed_ms)
                if status != 200:
                    detail = body[:200].decode("utf-8", errors="replace") if body else ""
                    errors.append(f"batch {index}: status {status} {detail}")
                    return
                if body:
                    parsed = json.loads(body)
                    partial = parsed.get("partialSuccess") or {}
                    rejected += int(partial.get("rejectedSpans", 0) or 0)
                    if partial.get("errorMessage"):
                        errors.append(f"batch {index}: {partial['errorMessage'][:200]}")
        except Exception as error:  # noqa: BLE001 - recorded, not hidden
            with lock:
                errors.append(f"batch {index}: {error}")

    started = time.perf_counter_ns()
    workers = max(1, min(concurrency, len(payloads)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(send, range(len(payloads))))
    wall_s = (time.perf_counter_ns() - started) / 1e9
    sent_bytes = sum(len(payload) for payload in payloads)
    accepted = corpus.total_spans - rejected
    freshness = measure_freshness(server, token, corpus)
    return {
        "requests": len(payloads),
        "concurrency": workers,
        "gzip": gzip_body,
        "spans_sent": corpus.total_spans,
        "spans_accepted": accepted,
        "spans_rejected": rejected,
        "errors": errors[:20],
        "error_count": len(errors),
        "retries": retries,
        "wall_seconds": round(wall_s, 4),
        "spans_per_second": round(corpus.total_spans / wall_s, 1)
        if wall_s > 0
        else 0,
        "bytes_sent": sent_bytes,
        "mib_per_second": round(sent_bytes / MIB / wall_s, 3) if wall_s > 0 else 0,
        "batch_spans": batch_spans,
        "request_latency": summarize(latencies),
        "freshness": freshness,
    }


def measure_freshness(
    server: str,
    token: str | None,
    corpus: Corpus,
) -> dict[str, Any]:
    """Writes one trace last and times how long until it reads back whole."""
    api = Api(server, token)
    try:
        probe_id = corpus.trace_ids[-1]
        body = json.dumps(
            {"resourceSpans": [
                {
                    "resource": {
                        "attributes": [
                            attr("service.name", "genai-benchmark"),
                            attr("tracelake.tenant", "bench"),
                            attr("tracelake.namespace", "otel-genai"),
                        ]
                    },
                    "scopeSpans": [
                        {
                            "scope": {"name": "freshness"},
                            "spans": corpus.per_trace[-1],
                        }
                    ],
                }
            ]},
            separators=(",", ":"),
        ).encode()
        status, response, _ = api.request(
            "POST", "/otlp/v1/traces", body, "application/json", raw=True
        )
        if status != 200:
            return {
                "visible_ms": None,
                "visible": False,
                "error": f"probe write returned {status}: {response[:200]!r}",
            }
        ack = time.perf_counter_ns()
        path = f"/v1/traces/bench/{quote('otel-genai', safe='')}/{probe_id}"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            try:
                _, decoded, _ = api.request("GET", path)
                if isinstance(decoded, dict) and len(decoded.get("spans", [])) == 10:
                    elapsed_ms = (time.perf_counter_ns() - ack) / 1_000_000
                    return {"visible_ms": round(elapsed_ms, 3), "visible": True}
            except Exception:  # noqa: BLE001 - poll until visible
                pass
            time.sleep(0.001)
        return {"visible_ms": 10_000.0, "visible": False}
    finally:
        api.close()


def page_all(api: Api, body: dict[str, Any]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    cursor = None
    for _ in range(100):
        request = dict(body)
        if cursor:
            request["cursor"] = cursor
        response = api.json("POST", "/v1/traces/search", request)
        rows.extend(response.get("traces", []))
        cursor = response.get("next_cursor")
        if not cursor:
            break
    return rows


def run_queries(
    api: Api,
    corpus: Corpus,
    tenant: str,
    namespace: str,
    iterations: int,
    label: str,
) -> dict[str, Any]:
    ids = corpus.trace_ids
    expected = corpus._requests()
    failures: list[str] = []

    def passing(name: str, check) -> None:
        try:
            check()
        except Exception as error:  # noqa: BLE001 - oracle failure recorded
            failures.append(f"{label}/{name}: {error}")

    recent_samples: list[float] = []
    failed_samples: list[float] = []
    text_samples: list[float] = []
    fetch_samples: list[float] = []
    aggregate_samples: list[float] = []

    def recent() -> None:
        for _ in range(iterations):
            response, ms = timed(
                lambda: api.json(
                    "POST",
                    "/v1/traces/search",
                    {
                        "tenant_id": tenant,
                        "namespace": namespace,
                        "limit": 100,
                    },
                )
            )
            recent_samples.append(ms)
            got = [row.get("trace_id") for row in response.get("traces", [])]
            want = expected["recent"][:100]
            if got != want:
                raise AssertionError(
                    f"recent ids mismatch: got {len(got)}, want {len(want)}"
                )
            if response.get("total_capped"):
                raise AssertionError("recent total unexpectedly capped")
            if response.get("total") != corpus.traces:
                raise AssertionError(
                    f"recent total {response.get('total')} != {corpus.traces}"
                )

    def failed_search() -> None:
        for _ in range(iterations):
            started = time.perf_counter_ns()
            rows = page_all(
                api,
                {
                    "tenant_id": tenant,
                    "namespace": namespace,
                    "status": "error",
                    "limit": 100,
                },
            )
            failed_samples.append((time.perf_counter_ns() - started) / 1_000_000)
            got = [row.get("trace_id") for row in rows]
            want = expected["failed"]
            if got != want:
                raise AssertionError(
                    f"failed ids mismatch: got {len(got)} ({got[:3]}), "
                    f"want {len(want)} ({want[:3]})"
                )
            for row in rows:
                if row.get("status") != "error" or row.get("span_count") != 10:
                    raise AssertionError(f"bad failed row: {row.get('trace_id')}")

    def text_search() -> None:
        for _ in range(iterations):
            started = time.perf_counter_ns()
            rows = page_all(
                api,
                {
                    "tenant_id": tenant,
                    "namespace": namespace,
                    "text_query": "timeout",
                    "limit": 100,
                },
            )
            text_samples.append((time.perf_counter_ns() - started) / 1_000_000)
            got = sorted(row.get("trace_id") for row in rows)
            want = sorted(expected["text_timeout"])
            if got != want:
                raise AssertionError(
                    f"text ids mismatch: got {len(got)}, want {len(want)}; "
                    f"extra {sorted(set(got) - set(want))[:3]} "
                    f"missing {sorted(set(want) - set(got))[:3]}"
                )

    def fetch_sample() -> None:
        step = max(1, corpus.traces // 50)
        sample = list(range(0, corpus.traces, step))[:50]
        for index in sample:
            trace_id = ids[index]
            expected_spans = corpus.expected_trace_shape(index)
            path = (
                f"/v1/traces/{quote(tenant, safe='')}/"
                f"{quote(namespace, safe='')}/{trace_id}"
            )
            trace, ms = timed(lambda: api.json("GET", path))
            fetch_samples.append(ms)
            spans = trace.get("spans", [])
            if len(spans) != 10:
                raise AssertionError(
                    f"trace {trace_id}: {len(spans)} spans, want 10"
                )
            by_id = {span["span_id"]: span for span in spans}
            if set(by_id) != set(expected_spans):
                raise AssertionError(f"trace {trace_id}: span ids differ")
            for span_id, want in expected_spans.items():
                got = by_id[span_id]
                if got.get("name") != want["name"]:
                    raise AssertionError(f"trace {trace_id}: name differs")
                if got.get("status") != want["status"]:
                    raise AssertionError(f"trace {trace_id}: status differs")
                if got.get("parent_span_id") != want["parent"]:
                    raise AssertionError(f"trace {trace_id}: parent differs")
                if want["model"] is not None and got.get("model") != want["model"]:
                    raise AssertionError(f"trace {trace_id}: model differs")
                if want["tokens"] is not None:
                    tokens = got.get("tokens") or {}
                    if (
                        tokens.get("prompt") != want["tokens"]["prompt"]
                        or tokens.get("completion") != want["tokens"]["completion"]
                        or tokens.get("total") != want["tokens"]["total"]
                    ):
                        raise AssertionError(f"trace {trace_id}: tokens differ")
                    if want["cost"] is not None and abs(
                        (got.get("cost_usd") or 0.0) - want["cost"]
                    ) > 1e-9:
                        raise AssertionError(f"trace {trace_id}: cost differs")

    def aggregate() -> None:
        for _ in range(iterations):
            response, ms = timed(
                lambda: api.json(
                    "POST",
                    "/v1/spans/aggregate",
                    {
                        "tenant_id": tenant,
                        "namespace": namespace,
                        "group_by": ["model"],
                        "metrics": [
                            "count",
                            {"sum": {"field": "tokens_total"}},
                            {"sum": {"field": "cost_usd"}},
                            {"p95": {"field": "latency_ms"}},
                        ],
                        "limit": 100,
                    },
                )
            )
            aggregate_samples.append(ms)
            rows = response.get("rows", [])
            by_model: dict[Any, dict[str, Any]] = {
                row.get("model"): row for row in rows
            }
            if set(by_model) - set(corpus.model_totals) != {None}:
                raise AssertionError(f"unexpected aggregate models: {set(by_model)}")
            for model, totals in corpus.model_totals.items():
                row = by_model.get(model)
                if row is None:
                    raise AssertionError(f"missing model row {model}")
                if row.get("count") != totals["count"]:
                    raise AssertionError(
                        f"model {model} count {row.get('count')} != {totals['count']}"
                    )
                if row.get("sum_tokens_total") != totals["tokens"]:
                    raise AssertionError(
                        f"model {model} tokens {row.get('sum_tokens_total')} "
                        f"!= {totals['tokens']}"
                    )
                if abs((row.get("sum_cost_usd") or 0.0) - totals["cost"]) > 1e-6:
                    raise AssertionError(
                        f"model {model} cost {row.get('sum_cost_usd')} "
                        f"!= {totals['cost']}"
                    )
                latency = row.get("p95_latency_ms")
                if not isinstance(latency, (int, float)):
                    raise AssertionError(f"model {model} p95 missing: {latency}")
            null_row = by_model.get(None)
            if null_row is None:
                raise AssertionError("missing null-model row")
            if null_row.get("count") != corpus.null_model_count:
                raise AssertionError(
                    f"null model count {null_row.get('count')} "
                    f"!= {corpus.null_model_count}"
                )

    passing("recent", recent)
    passing("failed", failed_search)
    passing("text", text_search)
    passing("fetch", fetch_sample)
    passing("aggregate", aggregate)
    return {
        "recent": summarize(recent_samples),
        "failed_search": summarize(failed_samples),
        "text_search": summarize(text_samples),
        "fetch": summarize(fetch_samples),
        "aggregate": summarize(aggregate_samples),
        "oracle_failures": failures,
    }


def compact(api: Api, max_passes: int = 40) -> dict[str, Any]:
    spans: list[float] = []
    segments_total = 0
    record_segments_total = 0
    for _ in range(max_passes):
        started = time.perf_counter_ns()
        response = api.json("POST", "/v1/compact")
        elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
        spans.append(elapsed_ms)
        segments = response.get("segments", [])
        records = response.get("record_segments", [])
        segments_total += len(segments)
        record_segments_total += len(records)
        if not segments and not records:
            break
    else:
        raise SystemExit("compaction did not settle within the pass cap")
    return {
        "passes": len(spans),
        "segments": segments_total,
        "record_segments": record_segments_total,
        "wall_ms": round(sum(spans), 3),
        "pass_latency": summarize(spans),
    }


def mixed_workload(
    server: str,
    token: str | None,
    corpus: Corpus,
    tenant: str,
    namespace: str,
    seconds: float,
    concurrency: int,
    iterations: int,
) -> dict[str, Any]:
    if seconds <= 0:
        return {"enabled": False}
    ids = corpus.trace_ids
    expected = corpus._requests()
    weights = [
        ("fetch", 40),
        ("recent", 20),
        ("failed", 20),
        ("text", 10),
        ("aggregate", 10),
    ]
    total_weight = sum(weight for _, weight in weights)
    worker_local = threading.local()
    lock = threading.Lock()
    latencies: dict[str, list[float]] = {
        name: [] for name, _ in weights
    }
    errors: list[str] = []
    requests = 0
    deadline = time.monotonic() + seconds

    def api() -> Api:
        client = getattr(worker_local, "api", None)
        if client is None:
            client = Api(server, token)
            worker_local.api = client
        return client

    def run(worker: int) -> None:
        nonlocal requests
        rng = random.Random(corpus.seed + worker * 9973 + 17)
        index = 0
        while time.monotonic() < deadline:
            draw = rng.randrange(total_weight)
            chosen = None
            for name, weight in weights:
                if draw < weight:
                    chosen = name
                    break
                draw -= weight
            index += 1
            client = api()
            started = time.perf_counter_ns()
            try:
                if chosen == "fetch":
                    trace_id = ids[rng.randrange(len(ids))]
                    path = (
                        f"/v1/traces/{quote(tenant, safe='')}/"
                        f"{quote(namespace, safe='')}/{trace_id}"
                    )
                    trace = client.json("GET", path)
                    if len(trace.get("spans", [])) != 10:
                        raise AssertionError("fetch span count")
                elif chosen == "recent":
                    response = client.json(
                        "POST",
                        "/v1/traces/search",
                        {
                            "tenant_id": tenant,
                            "namespace": namespace,
                            "limit": 100,
                        },
                    )
                    got = [r.get("trace_id") for r in response.get("traces", [])]
                    if got != expected["recent"][:100]:
                        raise AssertionError("recent ids")
                elif chosen == "failed":
                    response = client.json(
                        "POST",
                        "/v1/traces/search",
                        {
                            "tenant_id": tenant,
                            "namespace": namespace,
                            "status": "error",
                            "limit": 100,
                        },
                    )
                    got = [r.get("trace_id") for r in response.get("traces", [])]
                    if got != expected["failed"][:100]:
                        raise AssertionError("failed ids")
                elif chosen == "text":
                    response = client.json(
                        "POST",
                        "/v1/traces/search",
                        {
                            "tenant_id": tenant,
                            "namespace": namespace,
                            "text_query": "timeout",
                            "limit": 100,
                        },
                    )
                    got = {r.get("trace_id") for r in response.get("traces", [])}
                    if not got <= set(expected["text_timeout"]):
                        raise AssertionError("text set")
                else:
                    response = client.json(
                        "POST",
                        "/v1/spans/aggregate",
                        {
                            "tenant_id": tenant,
                            "namespace": namespace,
                            "group_by": ["model"],
                            "metrics": ["count", {"p95": {"field": "latency_ms"}}],
                            "limit": 100,
                        },
                    )
                    if len(response.get("rows", [])) < 2:
                        raise AssertionError("aggregate rows")
                elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
                with lock:
                    latencies[chosen].append(elapsed_ms)
                    requests += 1
            except Exception as error:  # noqa: BLE001 - collected
                with lock:
                    errors.append(f"{chosen}: {error}")

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        list(pool.map(run, range(concurrency)))
    all_latencies = [ms for values in latencies.values() for ms in values]
    return {
        "enabled": True,
        "seconds": seconds,
        "concurrency": concurrency,
        "requests": requests,
        "requests_per_second": round(requests / seconds, 2)
        if seconds > 0
        else 0,
        "error_count": len(errors),
        "errors": errors[:20],
        "overall": summarize(all_latencies),
        "by_operation": {
            name: summarize(values) for name, values in latencies.items()
        },
    }


# ---------------------------------------------------------------------------
# Main.
# ---------------------------------------------------------------------------


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--server", default="http://127.0.0.1:8080")
    parser.add_argument("--token", default=os.environ.get("TRACELAKE_API_TOKEN"))
    parser.add_argument("--tenant", default="bench")
    parser.add_argument("--namespace", default="otel-genai")
    parser.add_argument("--seed", type=int, default=240533)
    parser.add_argument("--traces", type=int, default=1000)
    parser.add_argument("--spans-per-trace", type=int, default=10)
    parser.add_argument("--payload-bytes", type=int, default=1024)
    parser.add_argument("--batch-spans", type=int, default=64)
    parser.add_argument("--ingest-concurrency", type=int, default=4)
    parser.add_argument("--query-iterations", type=int, default=20)
    parser.add_argument("--query-concurrency", type=int, default=4)
    parser.add_argument("--mixed-seconds", type=float, default=10.0)
    parser.add_argument("--gzip", action="store_true", help="gzip OTLP bodies")
    parser.add_argument("--skip-compaction", action="store_true")
    parser.add_argument("--query-only", action="store_true")
    parser.add_argument(
        "--output",
        default="target/otel-genai-benchmark.json",
        help="scorecard JSON path",
    )
    parser.add_argument(
        "--title",
        default="otel-genai-otlp-v1",
        help="label recorded in the scorecard",
    )
    return parser.parse_args(argv)


def gather_host() -> dict[str, Any]:
    info: dict[str, Any] = {
        "hostname": socket.gethostname(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
    }
    if sys.platform == "darwin":
        try:
            import subprocess

            info["cpu"] = subprocess.run(
                ["sysctl", "-n", "machdep.cpu.brand_string"],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            ).stdout.strip()
            info["memory_bytes"] = int(
                subprocess.run(
                    ["sysctl", "-n", "hw.memsize"],
                    capture_output=True,
                    text=True,
                    timeout=5,
                    check=False,
                ).stdout.strip()
                or 0
            )
        except Exception:  # noqa: BLE001 - metadata best effort
            pass
    return info


def main(argv: list[str]) -> int:
    options = parse_args(argv)
    if options.traces <= 0:
        raise SystemExit("--traces must be positive")
    corpus = Corpus(
        options.seed,
        options.traces,
        options.spans_per_trace,
        options.payload_bytes,
    )
    api = Api(options.server, options.token)
    health = get_health(api)
    print(
        f"server ready: version {health.get('version')} at {options.server}; "
        f"corpus {options.traces} traces x {options.spans_per_trace} spans "
        f"({corpus.total_spans} spans), payload {options.payload_bytes} B "
        f"per field, {len(corpus.failed)} failing traces"
    )
    scorecard: dict[str, Any] = {
        "title": options.title,
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "server": options.server,
        "server_health": health,
        "host": gather_host(),
        "dataset": {
            "seed": options.seed,
            "traces": options.traces,
            "spans_per_trace": options.spans_per_trace,
            "spans": corpus.total_spans,
            "payload_bytes_per_field": options.payload_bytes,
            "failed_traces": len(corpus.failed),
            "models": [model for model, _ in MODELS],
        },
        "config": {
            "batch_spans": options.batch_spans,
            "ingest_concurrency": options.ingest_concurrency,
            "gzip": options.gzip,
            "query_iterations": options.query_iterations,
            "query_concurrency": options.query_concurrency,
            "mixed_seconds": options.mixed_seconds,
        },
    }
    ingest_result = None
    if not options.query_only:
        ingest_result = ingest(
            options.server,
            options.token,
            corpus,
            options.tenant,
            options.namespace,
            options.batch_spans,
            options.ingest_concurrency,
            options.gzip,
        )
        scorecard["ingest"] = ingest_result
        print(
            f"ingest: {ingest_result['spans_per_second']} spans/s over "
            f"{ingest_result['wall_seconds']} s, requests "
            f"{ingest_result['request_latency']}, freshness "
            f"{ingest_result['freshness']}"
        )
        hot = run_queries(
            api,
            corpus,
            options.tenant,
            options.namespace,
            max(1, options.query_iterations // 4),
            "hot",
        )
        scorecard["hot"] = hot
        print(f"hot queries: failures {hot['oracle_failures']}")
        if not options.skip_compaction:
            compacted = compact(api)
            scorecard["compaction"] = compacted
            print(
                f"compaction: {compacted['passes']} passes, "
                f"{compacted['segments']} segments, {compacted['wall_ms']} ms"
            )
    compacted_queries = run_queries(
        api,
        corpus,
        options.tenant,
        options.namespace,
        max(1, options.query_iterations),
        "compacted",
    )
    scorecard["queries"] = compacted_queries
    print(f"compacted queries: failures {compacted_queries['oracle_failures']}")
    mixed = mixed_workload(
        options.server,
        options.token,
        corpus,
        options.tenant,
        options.namespace,
        options.mixed_seconds,
        options.query_concurrency,
        options.query_iterations,
    )
    scorecard["mixed"] = mixed
    if mixed.get("enabled"):
        print(
            f"mixed: {mixed['requests_per_second']} req/s, "
            f"errors {mixed['error_count']}"
        )
    oracle_failures = list(compacted_queries.get("oracle_failures", []))
    if "hot" in scorecard:
        oracle_failures += scorecard["hot"].get("oracle_failures", [])
    if ingest_result is not None:
        if ingest_result.get("error_count", 0) or ingest_result.get("spans_rejected", 0):
            oracle_failures.append(
                f"ingest errors={ingest_result.get('error_count')} "
                f"rejected={ingest_result.get('spans_rejected')}"
            )
        if not ingest_result.get("freshness", {}).get("visible"):
            oracle_failures.append("fresh read after ingest ACK was not visible")
    if mixed.get("enabled") and mixed.get("error_count", 0):
        oracle_failures.append(f"mixed errors={mixed.get('error_count')}")
    scorecard["oracle_failures"] = oracle_failures
    scorecard["passed"] = not oracle_failures
    output = Path(options.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(scorecard, indent=2, sort_keys=True) + "\n")
    print(f"scorecard: {output}")
    if oracle_failures:
        print(f"FAILED oracle checks: {len(oracle_failures)}")
        for failure in oracle_failures[:20]:
            print(f"  - {failure}")
        return 1
    print("all oracle checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

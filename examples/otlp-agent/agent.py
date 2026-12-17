#!/usr/bin/env python3
"""A small customer-support agent that exports its traces to TraceLake over OTLP/HTTP.

The agent is simulated (no model API is called), but everything it reports goes
through the standard OpenTelemetry SDK: a TracerProvider with a
BatchSpanProcessor, spans named and attributed after the GenAI semantic
conventions, and the standard OTLP/HTTP exporters: opentelemetry-exporter-otlp-proto-http
for --format protobuf, opentelemetry-exporter-otlp-json-http for --format json.

Each run handles one support ticket: the agent checks the request, looks up
knowledge-base articles, asks a chat model what to do, calls tools (which call
HTTP services), sometimes hands off to a refund sub-agent, publishes a ticket
event, and a judge scores the answer. Some calls fail and are retried; some runs
fail outright.

The spans depend only on --seed and --start-time: the same pair gives the same
spans, ids included.

    python agent.py --endpoint http://127.0.0.1:8080/otlp/v1/traces --spans 1000
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import random
import sys
import threading
from dataclasses import dataclass, field
from pathlib import Path

from opentelemetry import trace
from opentelemetry.exporter.otlp.common.http import Compression
from opentelemetry.exporter.otlp.json.http.trace_exporter import OTLPSpanExporter as OTLPJSONSpanExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceResponse
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExportResult
from opentelemetry.sdk.trace.id_generator import IdGenerator
from opentelemetry.trace import Link, SpanKind, Status, StatusCode

DEFAULT_START = "2026-11-20T09:00:00Z"

# ---------------------------------------------------------------------------
# Watching what the exporter sends
# ---------------------------------------------------------------------------


class ExportLedger:
    """Sits between the exporter and its HTTP transport and watches every request.

    Counts accepted requests and the spans the server reported as rejected in
    partial_success, prints refusals (429 and 503 included, which the exporter
    retries), and with --dump-dir keeps every accepted request body exactly as
    sent, so that verify.py can compare it with what the server stored.

    The exporters take no public hook for this, so the ledger wraps the
    transport of the exporter's HTTP client (exporter._client._transport), a
    private member; requirements.txt pins the versions it was written against.
    It only observes: requests and answers pass through unchanged.
    """

    def __init__(self, inner, json_format_: bool, dump_dir: Path | None):
        self.inner = inner
        self.json = json_format_
        self.dump_dir = dump_dir
        self.lock = threading.Lock()
        self.accepted_requests = 0
        self.rejected_spans = 0
        self.messages: list[str] = []

    # BaseHTTPTransport
    def request(self, method, url, *, headers=None, timeout=None, data=None):
        result = self.inner.request(method, url, headers=headers, timeout=timeout, data=data)
        if result.status_code is not None:
            self.observe(headers or {}, data, result)
        return result

    def close(self):
        self.inner.close()

    def is_connection_error(self, exception):
        return self.inner.is_connection_error(exception)

    def observe(self, headers, data, result):
        with self.lock:
            if not 200 <= result.status_code < 300:
                retry_after = result.headers().get("retry-after")
                print(
                    f"server answered {result.status_code} {result.content()[:200]!r}"
                    + (f" (Retry-After {retry_after})" if retry_after else ""),
                    file=sys.stderr,
                )
                return
            self.accepted_requests += 1
            rejected, message = self.partial_success(result.content())
            if rejected:
                self.rejected_spans += rejected
                self.messages.append(message)
            if self.dump_dir is not None:
                lowered = {k.lower(): v for k, v in headers.items()}
                suffix = ".json" if self.json else ".pb"
                if (lowered.get("content-encoding") or "").lower() == "gzip":
                    suffix += ".gz"
                (self.dump_dir / f"request-{self.accepted_requests:04d}{suffix}").write_bytes(data)

    def partial_success(self, body: bytes) -> tuple[int, str]:
        try:
            if self.json:
                parsed = json.loads(body) if body.strip() else {}
                partial = parsed.get("partialSuccess") or {}
                return int(partial.get("rejectedSpans") or 0), partial.get("errorMessage") or ""
            parsed = ExportTraceServiceResponse()
            parsed.ParseFromString(body)
            return parsed.partial_success.rejected_spans, parsed.partial_success.error_message
        except Exception as error:  # an unreadable answer is reported, not fatal
            return 0, f"unreadable response body: {error}"


# ---------------------------------------------------------------------------
# Deterministic ids
# ---------------------------------------------------------------------------


class SeededIdGenerator(IdGenerator):
    def __init__(self, rng: random.Random):
        self.rng = rng

    def generate_span_id(self) -> int:
        while True:
            value = self.rng.getrandbits(64)
            if value:
                return value

    def generate_trace_id(self) -> int:
        while True:
            value = self.rng.getrandbits(128)
            if value:
                return value

    def is_trace_id_random(self) -> bool:
        return True


# ---------------------------------------------------------------------------
# Exceptions the simulated agent records
# ---------------------------------------------------------------------------


class ServiceUnavailable(Exception):
    pass


class RateLimitError(Exception):
    pass


class ToolTimeout(Exception):
    pass


for _cls, _module in ((ServiceUnavailable, "httpx"), (RateLimitError, "openai"), (ToolTimeout, "support_agent.tools")):
    _cls.__module__ = _module
ServiceUnavailable.__qualname__ = "HTTPStatusError"

# ---------------------------------------------------------------------------
# The plan of one run: a tree of spans with durations, built before any span
# is started so that the total number of spans can be trimmed to --spans.
# ---------------------------------------------------------------------------


@dataclass
class Node:
    name: str
    kind: SpanKind = SpanKind.INTERNAL
    attrs: dict = field(default_factory=dict)
    work_ms: float = 5.0  # own time before the first child
    tail_ms: float = 2.0  # own time after the last child
    gap_ms: float = 1.0  # time between children
    children: list["Node"] = field(default_factory=list)
    error: str | None = None  # status description (may be "" for ERROR without message)
    exception: BaseException | None = None
    skew_ms: float = 0.0  # this span's clock runs behind its parent's
    link_to: "Node | None" = None
    events: list[tuple[str, dict]] = field(default_factory=list)
    span_context: object = None

    def size(self) -> int:
        return 1 + sum(child.size() for child in self.children)


def trim(root: Node, limit: int) -> None:
    """Remove last leaves until the tree holds at most limit spans."""
    while root.size() > limit:
        node = root
        parent = None
        while node.children:
            parent, node = node, node.children[-1]
        parent.children.pop()


MODELS = {
    # model: (provider, $ per 1M input tokens, $ per 1M output tokens)
    "gpt-4o-2024-08-06": ("openai", 2.50, 10.00),
    "gpt-4o-mini": ("openai", 0.15, 0.60),
    "claude-sonnet-4-5": ("anthropic", 3.00, 15.00),
    "gpt-3.5-turbo-instruct": ("openai", 1.50, 2.00),
    "text-embedding-3-small": ("openai", 0.02, 0.0),
}

SCENARIOS = [
    {
        "topic": "order-status",
        "ask": [
            "Where is my order {order}? It was supposed to arrive on Monday.",
            "Can you check the status of order {order}? The tracking page hasn't changed in 4 days.",
        ],
        "tools": ["lookup_order", "track_shipment"],
        "answer": "Your order {order} left our warehouse on {date} and is with {carrier}. The latest scan was in {city}; delivery is expected within 2 business days.",
    },
    {
        "topic": "refund",
        "ask": [
            "I want a refund for order {order}, the blender arrived cracked.",
            "Order {order} was charged twice. Please refund the duplicate payment.",
        ],
        "tools": ["lookup_order", "check_refund_policy"],
        "refund": True,
        "answer": "I've issued a refund of {amount} for order {order}. It will reach your card within 5-7 business days. Reference: {ref}.",
    },
    {
        "topic": "address-change",
        "ask": ["Can I still change the delivery address for {order}? I moved to {city}."],
        "tools": ["lookup_order", "update_shipping_address"],
        "answer": "Done: order {order} will now ship to your new address in {city}. You'll get an updated confirmation email shortly.",
    },
    {
        "topic": "product-question",
        "ask": [
            "Does the AeroPress Go work with paper filters from other brands?",
            "Is the X200 vacuum compatible with the older battery pack?",
        ],
        "tools": ["search_catalog"],
        "answer": "Yes. According to the product guide it works with any standard 64 mm filter; see article KB-{kb} for details.",
    },
    {
        "topic": "account",
        "ask": ["I can't log in, the reset email never arrives. My account email is {email}."],
        "tools": ["lookup_customer", "send_password_reset"],
        "answer": "I've sent a new password reset link to {email}. It's valid for 30 minutes; please check your spam folder too.",
    },
]

TOOL_SERVICES = {
    "lookup_order": ("GET", "orders.internal", "/orders/{order}"),
    "track_shipment": ("GET", "shipping.internal", "/shipments/{order}/events"),
    "check_refund_policy": ("GET", "policy.internal", "/policies/refunds"),
    "update_shipping_address": ("PATCH", "orders.internal", "/orders/{order}/address"),
    "search_catalog": ("GET", "catalog.internal", "/search"),
    "lookup_customer": ("GET", "crm.internal", "/customers"),
    "send_password_reset": ("POST", "auth.internal", "/password-resets"),
    "issue_refund": ("POST", "payments.internal", "/refunds"),
}

SYSTEM_PROMPT = (
    "You are Ada, the support assistant for Northwind Home. Be concise and friendly. "
    "Use tools to look up facts; never invent order details. Escalate refunds over $500."
)

CITIES = ["Rotterdam", "Leeds", "Austin", "Osaka", "Lyon", "Porto", "Denver", "Kraków"]
CARRIERS = ["DHL", "UPS", "PostNL", "FedEx"]


def text_part(content: str) -> dict:
    return {"type": "text", "content": content}


def messages_json(messages: list[dict]) -> str:
    return json.dumps(messages, ensure_ascii=False)


class RunBuilder:
    """Builds the plan of one agent run from a seeded random generator."""

    def __init__(self, rng: random.Random, run_index: int):
        self.rng = rng
        self.run_index = run_index
        self.calls = 0
        self.last_chat: Node | None = None

    def ms(self, low: float, high: float) -> float:
        return round(self.rng.uniform(low, high), 3)

    def call_id(self) -> str:
        self.calls += 1
        return f"call_{self.rng.getrandbits(48):012x}"

    def chat(
        self, model: str, messages: list[dict], output: list[dict], finish: str, rate_limited: bool = False
    ) -> Node:
        provider, price_in, price_out = MODELS[model]
        prompt_tokens = sum(len(json.dumps(m)) for m in messages) // 4 + self.rng.randint(20, 60)
        completion_tokens = sum(len(json.dumps(m)) for m in output) // 4 + self.rng.randint(5, 30)
        cost = round(prompt_tokens * price_in / 1e6 + completion_tokens * price_out / 1e6, 8)
        attrs = {
            "gen_ai.operation.name": "chat",
            "gen_ai.provider.name": provider,
            "gen_ai.request.model": model,
            "gen_ai.request.temperature": 0.2,
            "gen_ai.request.max_tokens": 1024,
            "gen_ai.response.model": model,
            "gen_ai.response.id": f"chatcmpl-{self.rng.getrandbits(64):016x}",
            "gen_ai.response.finish_reasons": [finish],
            "gen_ai.usage.input_tokens": prompt_tokens,
            "gen_ai.usage.output_tokens": completion_tokens,
            "gen_ai.input.messages": messages_json(messages),
            "gen_ai.output.messages": messages_json(output),
            "server.address": "api.openai.com" if provider == "openai" else "api.anthropic.com",
            "tracelake.cost_usd": cost,
        }
        node = Node(
            f"chat {model}",
            SpanKind.CLIENT,
            attrs,
            work_ms=self.ms(350, 900) + completion_tokens * self.ms(8, 20),
            tail_ms=self.ms(1, 4),
        )
        if rate_limited:
            node.attrs = {
                k: v
                for k, v in attrs.items()
                if not k.startswith(("gen_ai.usage", "gen_ai.output", "gen_ai.response", "tracelake.cost"))
            }
            node.attrs["error.type"] = "429"
            node.work_ms = self.ms(80, 200)
            node.error = f"429 Too Many Requests: rate limit reached for {model} in organization org-northwind"
            node.exception = RateLimitError(f"Error code: 429 - rate limit reached for {model}")
        return node

    def http_call(self, tool: str, fields: dict, fail: bool) -> Node:
        method, host, path = TOOL_SERVICES[tool]
        route = path
        path = path.format(**fields)
        attrs = {
            "http.request.method": method,
            "url.full": f"https://{host}{path}",
            "url.template": route,
            "server.address": host,
            "server.port": 443,
            "http.response.status_code": 503 if fail else 200,
        }
        node = Node(f"{method} {route}", SpanKind.CLIENT, attrs, work_ms=self.ms(25, 320), tail_ms=self.ms(0.2, 1))
        if fail:
            attrs["error.type"] = "503"
            node.error = ""  # ERROR without a description: the exception event carries the message
            node.exception = ServiceUnavailable(
                f"Server error '503 Service Unavailable' for url 'https://{host}{path}'"
            )
        return node

    def tool(self, name: str, fields: dict, flaky: bool, fatal: bool) -> tuple[Node, dict]:
        arguments = {"order_id": fields["order"]} if "order" in TOOL_SERVICES[name][2] else {"query": fields["query"]}
        result = self.tool_result(name, fields)
        attrs = {
            "gen_ai.operation.name": "execute_tool",
            "gen_ai.tool.name": name,
            "gen_ai.tool.type": "function",
            "gen_ai.tool.call.id": self.call_id(),
            "gen_ai.tool.call.arguments": json.dumps(arguments),
        }
        node = Node(
            f"execute_tool {name}",
            SpanKind.INTERNAL,
            attrs,
            work_ms=self.ms(1, 6),
            tail_ms=self.ms(1, 5),
            gap_ms=self.ms(150, 400),
        )
        if fatal:
            node.children.append(self.http_call(name, fields, fail=True))
            node.children.append(self.http_call(name, fields, fail=True))
            node.error = ""
            node.exception = ToolTimeout(
                f"{name} failed after 2 attempts: upstream {TOOL_SERVICES[name][1]} unavailable"
            )
            return node, {"error": "upstream unavailable"}
        if flaky:
            node.children.append(self.http_call(name, fields, fail=True))
        node.children.append(self.http_call(name, fields, fail=False))
        attrs["gen_ai.tool.call.result"] = json.dumps(result)
        return node, result

    def tool_result(self, name: str, fields: dict) -> dict:
        order = fields["order"]
        return {
            "lookup_order": {
                "order_id": order,
                "status": "shipped",
                "total": fields["amount"],
                "carrier": fields["carrier"],
            },
            "track_shipment": {"order_id": order, "last_scan": fields["city"], "eta_days": 2},
            "check_refund_policy": {"window_days": 30, "damaged_items": "full refund", "max_auto_refund": 500},
            "update_shipping_address": {"order_id": order, "updated": True},
            "search_catalog": {"results": [{"kb": f"KB-{fields['kb']}", "title": "Filter compatibility"}]},
            "lookup_customer": {"customer_id": fields["customer"], "email_verified": True},
            "send_password_reset": {"sent": True, "expires_in_minutes": 30},
            "issue_refund": {"refund_id": fields["ref"], "amount": fields["amount"], "status": "pending"},
        }[name]

    def build(self) -> Node:
        rng = self.rng
        scenario = rng.choice(SCENARIOS)
        fields = {
            "order": f"NW-{rng.randint(100000, 999999)}",
            "city": rng.choice(CITIES),
            "carrier": rng.choice(CARRIERS),
            "date": f"November {rng.randint(10, 19)}",
            "amount": f"${rng.randint(19, 480)}.{rng.randint(0, 99):02d}",
            "ref": f"RF-{rng.randint(10000, 99999)}",
            "kb": rng.randint(1000, 9999),
            "email": f"customer{rng.randint(100, 999)}@example.com",
            "customer": f"cus_{rng.getrandbits(40):010x}",
        }
        question = rng.choice(scenario["ask"]).format(**fields)
        fields["query"] = question[:60]
        model = rng.choice(["gpt-4o-2024-08-06", "gpt-4o-2024-08-06", "claude-sonnet-4-5"])
        run_fails = rng.random() < 0.08
        tags = ["support", scenario["topic"], rng.choice(["plan:free", "plan:pro", "plan:business"])]

        root = Node(
            "invoke_agent support-agent",
            SpanKind.SERVER,
            {
                "gen_ai.operation.name": "invoke_agent",
                "gen_ai.agent.name": "support-agent",
                "gen_ai.agent.id": "asst_northwind_support_v3",
                "gen_ai.conversation.id": f"conv_{rng.getrandbits(64):016x}",
                "gen_ai.provider.name": MODELS[model][0],
                "gen_ai.request.model": model,
                "gen_ai.input.messages": messages_json([{"role": "user", "parts": [text_part(question)]}]),
                "app.ticket_id": f"T-{rng.randint(200000, 299999)}",
                "app.customer_id": fields["customer"],
                "app.channel": rng.choice(["web", "email", "mobile"]),
                "tracelake.tags": tags,
            },
            work_ms=self.ms(2, 8),
            gap_ms=self.ms(1, 5),
            tail_ms=self.ms(2, 10),
        )

        # 1. Input guardrail (an eval span with a score).
        root.children.append(
            Node(
                "guardrail input_moderation",
                attrs={
                    "tracelake.span_type": "eval",
                    "guardrail.name": "input_moderation",
                    "guardrail.decision": "allow",
                    "tracelake.score.safety": round(rng.uniform(0.93, 1.0), 4),
                },
                work_ms=self.ms(20, 60),
            )
        )

        # 2. Rewrite the question for search (legacy completion model).
        rewritten = f"{scenario['topic'].replace('-', ' ')}: {question[:80]}"
        prompt = f"Rewrite the customer message as a short search query.\n\nMessage: {question}\nQuery:"
        rw_in, rw_out = len(prompt) // 4, len(rewritten) // 4
        root.children.append(
            Node(
                "text_completion gpt-3.5-turbo-instruct",
                SpanKind.CLIENT,
                {
                    "gen_ai.operation.name": "text_completion",
                    "gen_ai.provider.name": "openai",
                    "gen_ai.request.model": "gpt-3.5-turbo-instruct",
                    "gen_ai.usage.input_tokens": rw_in,
                    "gen_ai.usage.output_tokens": rw_out,
                    "gen_ai.input.messages": messages_json([{"role": "user", "parts": [text_part(prompt)]}]),
                    "gen_ai.output.messages": messages_json(
                        [{"role": "assistant", "parts": [text_part(rewritten)], "finish_reason": "stop"}]
                    ),
                    "tracelake.cost_usd": round(rw_in * 1.5e-6 + rw_out * 2e-6, 8),
                },
                work_ms=self.ms(150, 400),
            )
        )

        # 3. Retrieval: embed the query, vector search, rerank.
        retrieval = Node("retrieve_context", work_ms=self.ms(0.5, 2), gap_ms=self.ms(0.2, 1))
        retrieval.children.append(
            Node(
                "embeddings text-embedding-3-small",
                SpanKind.CLIENT,
                {
                    "gen_ai.operation.name": "embeddings",
                    "gen_ai.system": "openai",  # older instrumentations set gen_ai.system, not gen_ai.provider.name
                    "gen_ai.request.model": "text-embedding-3-small",
                    "gen_ai.usage.input_tokens": len(rewritten) // 4 + 1,
                    "gen_ai.embeddings.dimension.count": 1536,
                    "tracelake.cost_usd": round((len(rewritten) // 4 + 1) * 2e-8, 10),
                },
                work_ms=self.ms(60, 180),
            )
        )
        # Now and then nothing in the knowledge base is close enough: empty lists.
        hits = 0 if rng.random() < 0.12 else 5
        doc_ids = [f"kb-{rng.randint(1000, 9999)}" for _ in range(hits)]
        doc_scores = sorted((round(rng.uniform(0.55, 0.92), 4) for _ in range(hits)), reverse=True)
        retrieval.children.append(
            Node(
                "vector_search support-kb",
                attrs={
                    "tracelake.span_type": "retriever",
                    "db.system.name": "qdrant",
                    "db.collection.name": "support-kb",
                    "retrieval.top_k": 5,
                    "retrieval.document_ids": doc_ids,
                    "retrieval.scores": doc_scores,
                },
                work_ms=self.ms(12, 70),
            )
        )
        retrieval.children.append(
            Node(
                "rerank",
                attrs={
                    "tracelake.span_type": "custom:rerank",
                    "rerank.model": "bge-reranker-v2-m3",
                    "rerank.input_count": hits,
                    "rerank.kept": min(3, hits),
                },
                work_ms=self.ms(30, 90),
            )
        )
        root.children.append(retrieval)

        # 4. Plan, then the tool loop: chat -> tool calls -> chat ...
        root.children.append(
            Node("plan_steps", attrs={"agent.plan.steps": len(scenario["tools"]) + 1}, work_ms=self.ms(1, 4))
        )
        messages = [
            {"role": "system", "parts": [text_part(SYSTEM_PROMPT)]},
            {"role": "user", "parts": [text_part(question)]},
        ]
        fatal_step = rng.randrange(len(scenario["tools"])) if run_fails else None
        for step, tool_name in enumerate(scenario["tools"]):
            call_id = f"call_{rng.getrandbits(48):012x}"
            tool_call = {
                "type": "tool_call",
                "id": call_id,
                "name": tool_name,
                "arguments": {"order_id": fields["order"]},
            }
            output = [{"role": "assistant", "parts": [tool_call], "finish_reason": "tool_call"}]
            if rng.random() < 0.1:
                root.children.append(self.chat(model, messages, output, "tool_calls", rate_limited=True))
            root.children.append(self.chat(model, messages, output, "tool_calls"))
            tool_node, result = self.tool(tool_name, fields, flaky=rng.random() < 0.15, fatal=step == fatal_step)
            tool_node.attrs["gen_ai.tool.call.id"] = call_id
            root.children.append(tool_node)
            messages = (
                messages
                + output
                + [{"role": "tool", "parts": [{"type": "tool_call_response", "id": call_id, "response": result}]}]
            )
            if step == fatal_step:
                root.error = f"run aborted: tool {tool_name} failed"
                root.exception = ToolTimeout(f"{tool_name} failed after 2 attempts")
                root.attrs["gen_ai.output.messages"] = messages_json(
                    [
                        {
                            "role": "assistant",
                            "parts": [
                                text_part(
                                    "Sorry, I can't reach our systems right now. A colleague will follow up by email."
                                )
                            ],
                            "finish_reason": "stop",
                        }
                    ]
                )
                root.attrs["error.type"] = "ToolTimeout"
                return root

        # 5. Refunds go to a specialist sub-agent.
        if scenario.get("refund"):
            sub = Node(
                "invoke_agent refund-specialist",
                attrs={
                    "gen_ai.operation.name": "invoke_agent",
                    "gen_ai.agent.name": "refund-specialist",
                    "gen_ai.agent.id": "asst_northwind_refunds_v1",
                    "gen_ai.provider.name": "openai",
                    "gen_ai.request.model": "gpt-4o-mini",
                    "gen_ai.input.messages": messages_json(
                        [
                            {
                                "role": "user",
                                "parts": [text_part(f"Refund {fields['amount']} for {fields['order']}: {question}")],
                            }
                        ]
                    ),
                },
                work_ms=self.ms(1, 3),
                gap_ms=self.ms(1, 3),
            )
            call_id = f"call_{rng.getrandbits(48):012x}"
            sub_out = [
                {
                    "role": "assistant",
                    "parts": [
                        {
                            "type": "tool_call",
                            "id": call_id,
                            "name": "issue_refund",
                            "arguments": {"order_id": fields["order"], "amount": fields["amount"]},
                        }
                    ],
                    "finish_reason": "tool_call",
                }
            ]
            sub.children.append(
                self.chat(
                    "gpt-4o-mini",
                    [{"role": "system", "parts": [text_part("You approve and issue refunds.")]}],
                    sub_out,
                    "tool_calls",
                )
            )
            refund_tool, _ = self.tool("issue_refund", fields, flaky=False, fatal=False)
            refund_tool.attrs["gen_ai.tool.call.id"] = call_id
            sub.children.append(refund_tool)
            sub.attrs["gen_ai.output.messages"] = messages_json(
                [
                    {
                        "role": "assistant",
                        "parts": [text_part(f"Refund {fields['ref']} issued.")],
                        "finish_reason": "stop",
                    }
                ]
            )
            root.children.append(sub)

        # 6. Final answer.
        answer = scenario["answer"].format(**fields)
        final_output = [{"role": "assistant", "parts": [text_part(answer)], "finish_reason": "stop"}]
        final = self.chat(model, messages, final_output, "stop")
        root.children.append(final)
        root.attrs["gen_ai.output.messages"] = messages_json(final_output)

        # 7. Publish a ticket event; a worker (whose clock runs behind) handles it.
        publish = Node(
            "send ticket.events",
            SpanKind.PRODUCER,
            {
                "messaging.system": "kafka",
                "messaging.destination.name": "ticket.events",
                "messaging.operation.type": "send",
            },
            work_ms=self.ms(2, 6),
            gap_ms=self.ms(0.5, 3),
        )
        consumer = Node(
            "process ticket.events",
            SpanKind.CONSUMER,
            {
                "messaging.system": "kafka",
                "messaging.destination.name": "ticket.events",
                "messaging.operation.type": "process",
                "messaging.consumer.group.name": "ticket-notifier",
            },
            work_ms=self.ms(5, 30),
        )
        if rng.random() < 0.3:
            consumer.skew_ms = self.ms(15, 120)  # the worker's clock is behind: it seems to start before its parent
            consumer.attrs["host.clock_skew_suspected"] = True
        publish.children.append(consumer)
        root.children.append(publish)

        # 8. An LLM judge scores the answer (linked to the call it judged).
        judge = Node(
            "evaluate answer_quality",
            attrs={
                "tracelake.span_type": "eval",
                "eval.judge_model": "gpt-4o-mini",
                "tracelake.score.quality": round(rng.uniform(0.55, 1.0), 3),
                "tracelake.score.groundedness": round(rng.uniform(0.6, 1.0), 3),
            },
            work_ms=self.ms(300, 900),
        )
        judge.link_to = final
        root.children.append(judge)
        return root


# ---------------------------------------------------------------------------
# Turning a plan into spans
# ---------------------------------------------------------------------------


def emit(tracer, node: Node, parent_ctx, start_ns: int) -> int:
    """Start node's span at start_ns (minus its clock skew), emit its children, end it; return the true end."""
    skew = int(node.skew_ms * 1e6)
    links = [Link(node.link_to.span_context)] if node.link_to is not None and node.link_to.span_context else []
    span = tracer.start_span(
        node.name, context=parent_ctx, kind=node.kind, attributes=node.attrs, links=links, start_time=start_ns - skew
    )
    node.span_context = span.get_span_context()
    ctx = trace.set_span_in_context(span)
    t = start_ns + int(node.work_ms * 1e6)
    for index, child in enumerate(node.children):
        if index:
            t += int(node.gap_ms * 1e6)
        t = emit(tracer, child, ctx, t)
    for name, attrs in node.events:
        span.add_event(name, attrs, timestamp=t - skew)
    if node.exception is not None:
        span.record_exception(node.exception, timestamp=t - skew, escaped=True)
    if node.error is not None:
        span.set_status(Status(StatusCode.ERROR, node.error or None))
    end = t + int(node.tail_ms * 1e6)
    span.end(end_time=end - skew)
    return end


def parse_start(value: str) -> int:
    if value == "now":
        return int(dt.datetime.now(dt.timezone.utc).timestamp()) * 1_000_000_000
    moment = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=dt.timezone.utc)
    return int(moment.timestamp()) * 1_000_000_000 + moment.microsecond * 1000


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--format", choices=["protobuf", "json"], default="protobuf", help="OTLP encoding [protobuf]")
    parser.add_argument("--spans", type=int, default=1000, help="number of spans to export [1000]")
    parser.add_argument(
        "--endpoint", default="http://127.0.0.1:8080/otlp/v1/traces", help="OTLP/HTTP traces URL [%(default)s]"
    )
    parser.add_argument("--token", help="bearer token for a server with TRACELAKE_API_TOKEN or TRACELAKE_TENANT_TOKENS")
    parser.add_argument("--gzip", action="store_true", help="gzip the request bodies")
    parser.add_argument("--seed", type=int, default=1, help="random seed: same seed, same spans [1]")
    parser.add_argument("--tenant", default="demo", help="resource attribute tracelake.tenant [demo]")
    parser.add_argument(
        "--namespace", default="support-agent", help="resource attribute tracelake.namespace [support-agent]"
    )
    parser.add_argument(
        "--start-time", default=DEFAULT_START, help="when the first run starts, RFC 3339 or 'now' [%(default)s]"
    )
    parser.add_argument("--batch-size", type=int, default=512, help="BatchSpanProcessor max_export_batch_size [512]")
    parser.add_argument(
        "--dump-dir", type=Path, help="keep every accepted request body here, as sent, and a summary.json"
    )
    args = parser.parse_args(argv)
    if args.spans < 1:
        parser.error("--spans must be at least 1")

    rng = random.Random(args.seed)
    resource = Resource.create(
        {
            "service.name": "support-agent",
            "service.version": "3.2.0",
            "service.namespace": "northwind",
            "service.instance.id": f"support-agent-{args.seed}",
            "deployment.environment.name": "staging",
            "tracelake.tenant": args.tenant,
            "tracelake.namespace": args.namespace,
        }
    )
    provider = TracerProvider(resource=resource, id_generator=SeededIdGenerator(random.Random(args.seed * 7919 + 1)))

    if args.dump_dir:
        args.dump_dir.mkdir(parents=True, exist_ok=True)
        for old in args.dump_dir.glob("request-*"):  # a dump holds one run
            old.unlink()
    headers = {"Authorization": f"Bearer {args.token}"} if args.token else None
    # The standard exporters: opentelemetry-exporter-otlp-proto-http and opentelemetry-exporter-otlp-json-http.
    exporter_class = OTLPJSONSpanExporter if args.format == "json" else OTLPSpanExporter
    exporter = exporter_class(
        endpoint=args.endpoint,
        headers=headers,
        compression=Compression.GZIP if args.gzip else Compression.NONE,
        timeout=30,
    )
    ledger = ExportLedger(exporter._client._transport, args.format == "json", args.dump_dir)
    exporter._client._transport = ledger
    results = {"ok": 0, "failed": 0}

    original_export = exporter.export

    def counted_export(spans):
        result = original_export(spans)
        results["ok" if result is SpanExportResult.SUCCESS else "failed"] += len(spans)
        return result

    exporter.export = counted_export
    provider.add_span_processor(
        BatchSpanProcessor(
            exporter, max_export_batch_size=args.batch_size, max_queue_size=max(2048, args.batch_size * 4)
        )
    )
    tracer = provider.get_tracer("northwind.support_agent", "3.2.0")

    start_ns = parse_start(args.start_time)
    remaining = args.spans
    runs = []
    run_index = 0
    while remaining > 0:
        plan = RunBuilder(rng, run_index).build()
        trim(plan, remaining)
        remaining -= plan.size()
        run_start = start_ns + run_index * 90_000_000_000 + int(rng.uniform(0, 30_000) * 1e6)
        emit(tracer, plan, None, run_start)
        runs.append((format(plan.span_context.trace_id, "032x"), plan.name, plan.size(), plan.error is not None))
        run_index += 1

    provider.force_flush(timeout_millis=120_000)
    provider.shutdown()

    failed_runs = sum(1 for run in runs if run[3])
    print(
        f"agent: {len(runs)} runs, {args.spans} spans ({failed_runs} runs failed on purpose), format {args.format}{' + gzip' if args.gzip else ''}"
    )
    print(
        f"export: {results['ok']} spans accepted in {ledger.accepted_requests} requests, {results['failed']} spans failed to export, server rejected {ledger.rejected_spans}"
    )
    for message in ledger.messages:
        print(f"  partial_success: {message}")
    print(f"first trace: {runs[0][0]} ({runs[0][1]}, {runs[0][2]} spans)")
    if args.dump_dir:
        summary = {
            "format": args.format,
            "gzip": args.gzip,
            "seed": args.seed,
            "tenant": args.tenant,
            "namespace": args.namespace,
            "spans": args.spans,
            "exported_ok": results["ok"],
            "export_failed": results["failed"],
            "rejected": ledger.rejected_spans,
            "traces": [{"trace_id": t, "root": n, "spans": s, "failed": f} for t, n, s, f in runs],
        }
        (args.dump_dir / "summary.json").write_text(json.dumps(summary, indent=1))
    return 0 if results["failed"] == 0 and ledger.rejected_spans == 0 and results["ok"] == args.spans else 1


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Checks POST /v1/traces/search on 100,000 synthetic traces against spans.jsonl.

Usage:
  tracelake-gen/scripts/search-check.py --server PATH/tracelake-server --gen PATH/tracelake-gen \
      --work DIR [--traces 100000] [--port 18340] [--checks a,b,c,d] [--reuse-data]

What it does:
  1. Generates a corpus with tracelake-gen (mixed shapes, errors, timeouts, twins, scores,
     out-of-order batches, 2% late spans), a second corpus for the hot store, and a third one
     to ingest while scrolling. It also writes a few hundred hand-made traces ("extras")
     for what the generator never produces: custom and system span types, several roots,
     orphans, a parent cycle, unfinished spans, non-ASCII and over-512-byte previews,
     non-string payloads, error text on ok spans, attributes of several types (and ones that
     hold no data), extra tags, models and score names. A seeded 40% of the late spans are
     moved 1-5 hours away from their trace, so a trace straddles segments in time as well
     as in storage.
  2. Starts the server on a fresh data folder (DIR/data), posts the batches about 100,000
     spans at a time with a compaction after each (a dozen segments), posts changed copies
     of 100 spans, deletes 25 traces, posts half the late spans, compacts again (late spans
     below the old watermark), then posts the other half of the late spans, the hot corpus
     and more extras, which stay hot. It then stops the server, copies the loaded data to
     DIR/data-loaded (--reuse-data starts from that copy later), and starts it again.
  3. Builds an oracle from spans.jsonl plus everything posted (one streaming pass, three
     worker processes, cached in DIR/oracle.pickle): the derived trace values, filters, sort
     order and 10,000 total cap of the search contract. Text queries and custom filters come
     from fixed lists and are evaluated per span while streaming.
  4. Runs the checks, each printing PASS or FAIL with the first mismatches:
     a. 50 searches with differing filters, text and custom filters and sorts: every page
        through the cursor, every field of every row, total and total_capped, the same
        next_cursor for the same request; and 12 bad requests that must get 400.
     b. 200 seeded random searches: the full results (the first 1,000 rows when there are
        more than 10,000) and totals, so a wrongly pruned segment shows; counts how many
        searches pruned segments.
     c. Scrolls 10,000 results (date desc, 100 per page) while another thread posts new
        traces, late spans for scrolled traces (later than their trace's start, so their
        sort value cannot change) and compacts: every id the oracle had when scrolling began
        appears exactly once and in order, and no id repeats. Runs last: it adds data.
     d. First-page time (limit 50) of 120 varied searches, 3 rounds, with hot spans present:
        p50, p95, max; PASS when p95 < 300 ms. Waits for a quiet machine first (--max-load)
        and prints the load. Also timed: the first search, the first text search and the first
        custom-filter search right after the server started on the loaded data; an error
        answer there (503 while the hot store loads) fails d, and the search is retried every
        250 ms to report when the first one succeeds. Also reports the server's memory.
  Exits 1 when any check fails.

Runtime and memory at 100,000 traces: about 30 minutes (generating 2 min, oracle 1-2 min,
loading and compacting 8 min, checks 12 min); the checker needs about 0.8 GB, the work
folder about 5 GB. The server is stopped, and the run fails, if its memory passes
--max-server-rss-mb (default 3000).

Costs are compared with a relative tolerance of 1e-9 (sums of floats); times are
compared as instants, not as strings. For span attributes, "exists" and "ne" treat null,
[], [null] and {} as missing, as the server's path index does. Python 3 standard library only.
"""

import argparse
import bisect
import calendar
import http.client
import json
import math
import os
import pickle
import random
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import zlib
from pathlib import Path

TENANT = "acme"
NAMESPACE = "search-check"
NS_PER_MS = 1_000_000
NS_PER_SECOND = 1_000_000_000
NS_PER_HOUR = 3600 * NS_PER_SECOND
PREVIEW_BYTES = 512
TOTAL_CAP = 10_000
MAX_LIMIT = 1000
MAX_TOKEN_BYTES = 40
FLOAT_TOLERANCE = 1e-9
P95_TARGET_MS = 300.0
MAX_PAGES = 2000
SHOW_MISMATCHES = 5
ORACLE_VERSION = 1
STATUS_RANK = {"ok": 0, "timeout": 1, "error": 2}


# ---------------------------------------------------------------- small helpers

TIME_RE = re.compile(
    r"(\d{4})-(\d\d)-(\d\d)[Tt ](\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?([Zz]|[+-]\d\d:\d\d)$"
)


def parse_ns(text):
    """RFC 3339 text to nanoseconds since the epoch (exact, unlike float seconds)."""
    match = TIME_RE.match(text)
    if not match:
        raise ValueError(f"not an RFC 3339 time: {text!r}")
    parts = [int(match.group(i)) for i in range(1, 7)]
    seconds = calendar.timegm((parts[0], parts[1], parts[2], parts[3], parts[4], parts[5], 0, 0, 0))
    fraction = int((match.group(7) or "0").ljust(9, "0"))
    zone = match.group(8)
    offset = 0
    if zone not in ("Z", "z"):
        sign = 1 if zone[0] == "+" else -1
        offset = sign * (int(zone[1:3]) * 3600 + int(zone[4:6]) * 60)
    return (seconds - offset) * NS_PER_SECOND + fraction


def format_ns(ns):
    """Nanoseconds to RFC 3339 with as many fraction digits as needed."""
    seconds, fraction = divmod(ns, NS_PER_SECOND)
    text = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(seconds))
    if fraction:
        text += "." + f"{fraction:09d}".rstrip("0")
    return text + "Z"


def close(a, b):
    if a is None or b is None:
        return a is None and b is None
    return abs(a - b) <= FLOAT_TOLERANCE * max(1.0, abs(a), abs(b))


def crc(*parts):
    return zlib.crc32("\x1f".join(parts).encode())


def percentile(values, share):
    """Nearest-rank percentile."""
    ordered = sorted(values)
    if not ordered:
        return 0.0
    return ordered[max(0, math.ceil(share * len(ordered)) - 1)]


def own_memory():
    """Peak memory of this script (the oracle workers are smaller; the server is reported apart)."""
    import resource
    return f"checker peak RSS {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024:.0f} MB"


def log(message):
    print(message, flush=True)


# ---------------------------------------------------------------- HTTP and the server


class Client:
    """One keep-alive connection; each thread makes its own."""

    def __init__(self, port):
        self.port = port
        self.conn = None

    def call(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        headers = {"content-type": "application/json"} if data is not None else {}
        for attempt in range(2):
            if self.conn is None:
                self.conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=600)
            try:
                self.conn.request(method, path, body=data, headers=headers)
                response = self.conn.getresponse()
                raw = response.read()
                break
            except (ConnectionError, http.client.HTTPException, OSError):
                self.conn.close()
                self.conn = None
                if attempt == 1:
                    raise
        try:
            parsed = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            parsed = raw.decode(errors="replace")
        return response.status, parsed

    def post_file(self, path, file):
        data = Path(file).read_bytes()
        if self.conn is None:
            self.conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=600)
        self.conn.request("POST", path, body=data, headers={"content-type": "application/json"})
        response = self.conn.getresponse()
        raw = response.read()
        if response.status != 200:
            raise RuntimeError(f"POST {path} {file}: {response.status} {raw[:300]!r}")

    def ok(self, method, path, body=None):
        status, parsed = self.call(method, path, body)
        if status != 200:
            raise RuntimeError(f"{method} {path}: {status} {str(parsed)[:500]}")
        return parsed


class Server:
    def __init__(self, binary, data_dir, port, log_file):
        self.binary, self.data_dir, self.port, self.log_file = binary, data_dir, port, log_file
        self.process = None

    def start(self, wipe=True):
        if wipe and self.data_dir.exists():
            shutil.rmtree(self.data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ)
        env.update({
            "TRACELAKE_ADDR": f"127.0.0.1:{self.port}",
            "TRACELAKE_DATA_DIR": str(self.data_dir),
            "TRACELAKE_COMPACT_INTERVAL_MS": "0",
        })
        probe = Client(self.port)
        try:
            probe.call("GET", "/")
            raise RuntimeError(f"port {self.port} is already in use; pass --port")
        except OSError:
            pass
        out = open(self.log_file, "a")
        started = time.time()
        self.process = subprocess.Popen([str(self.binary)], env=env, stdout=out, stderr=subprocess.STDOUT,
                                        start_new_session=True)
        for _ in range(300):
            if self.process.poll() is not None:
                raise RuntimeError(f"server exited early; see {self.log_file}")
            try:
                probe.call("GET", "/")
                self.start_seconds = time.time() - started
                self.ready_at = time.time()
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("server did not start listening")

    def watch_memory(self, limit_mb):
        """Stops the server if its resident memory passes limit_mb (a shared desktop)."""
        self.memory_limit = limit_mb
        def loop():
            while self.process and self.process.poll() is None:
                rss, _ = self.rss_mb()
                if limit_mb and rss > limit_mb:
                    self.killed_for_memory = rss
                    log(f"server RSS {rss:.0f} MB is over --max-server-rss-mb {limit_mb}; stopping it")
                    self.process.kill()
                    return
                time.sleep(0.5)
        self.killed_for_memory = None
        threading.Thread(target=loop, daemon=True).start()

    def rss_mb(self):
        """Current and peak resident memory of the server process, in MB."""
        values = {}
        try:
            for line in open(f"/proc/{self.process.pid}/status"):
                key, _, rest = line.partition(":")
                if key in ("VmRSS", "VmHWM"):
                    values[key] = int(rest.split()[0]) / 1024
        except OSError:
            pass
        return values.get("VmRSS", 0.0), values.get("VmHWM", 0.0)

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


# ---------------------------------------------------------------- hand-made "extras" traces

EXTRA_TAGS = ["vip", "beta", "regression"]
EXTRA_MODELS = ["extra-model-a", "gpt-4o", "claude-sonnet-4-5"]
EXTRA_TIERS = ["gold", "silver", "bronze"]
EXTRA_LABELS = ["red", "green", "blue"]
EXTRA_COSTS = [0.1, 0.2, 0.3, 0.05, 0.001, 1.5]
EXTRA_WORDS = ["zebracorn", "ZEBRACORN", "quantum leap", "Quantum-Leap", "orbit", "lattice",
               "naïve café", "Zürich", "数据 湖", "a" * 45]
UNICODE_PIECES = ["é", "日本", "😀", "ß", "naïve", "Zürich", "数据", "x", " "]
CUSTOM_TYPES = [{"custom": "workflow_step"}, {"custom": "guardrail"}, "system"]
PLAIN_TYPES = ["llm", "tool", "retriever", "agent", "chain", "eval"]
EXTRA_TEMPLATES = 16
EXTRA_TRACES = 400
EXTRA_HOT_TRACES = 100
EXTRA_TOUCHED = 60


def make_span(trace_id, span_id, parent, kind, name, start_ns, end_ns, status="ok", **fields):
    span = {
        "tenant_id": TENANT, "namespace": NAMESPACE, "trace_id": trace_id, "span_id": span_id,
        "parent_span_id": parent, "span_type": kind, "name": name,
        "start_time": format_ns(start_ns),
        "end_time": None if end_ns is None else format_ns(end_ns),
        "status": status, "input": None, "output": None, "tokens": None, "cost_usd": None,
        "model": None, "provider": None, "error": None,
    }
    span.update(fields)
    return span


def unicode_text(rng, size):
    out = []
    total = 0
    while total < size:
        piece = rng.choice(UNICODE_PIECES)
        out.append(piece)
        total += len(piece.encode())
    return "".join(out)


def decorate(rng, span, template):
    """Random optional fields, so filters and sorts see every kind of value."""
    if rng.random() < 0.5:
        extra = {"tier": rng.choice(EXTRA_TIERS), "retries": rng.randrange(6),
                 "budget": rng.choice([0.25, 0.5, 0.75, 1, 2]), "beta": rng.random() < 0.5,
                 "labels": rng.sample(EXTRA_LABELS, rng.randrange(1, 3)),
                 "nested": {"depth": rng.randrange(5)}}
        span["attributes"] = {"extra": extra}
    if template == 15:
        span["attributes"] = {"extra": {"tier": "gold", "retries": 1, "budget": 0.5, "beta": True,
                                        "labels": ["red"], "nested": {"depth": 1}}}
    if rng.random() < 0.4:
        span["cost_usd"] = rng.choice(EXTRA_COSTS)
    if rng.random() < 0.4:
        prompt, completion = rng.randrange(1, 500), rng.randrange(1, 500)
        span["tokens"] = {"prompt": prompt, "completion": completion, "total": prompt + completion}
    if rng.random() < 0.3:
        span["model"] = rng.choice(EXTRA_MODELS)
    if rng.random() < 0.3 or template == 14:
        span["tags"] = sorted(rng.sample(EXTRA_TAGS, rng.randrange(1, 3)))
    if rng.random() < 0.2 or template == 12:
        span["scores"] = [{"name": rng.choice(["quality", "toxicity"]), "value": rng.choice([0.1, 0.5, 0.9, 1.0, 0.0])}
                          for _ in range(rng.randrange(1, 3))]
    if rng.random() < 0.3:
        span["input"] = {"prompt": " ".join(rng.sample(EXTRA_WORDS, 2)), "n": rng.randrange(9)}


def extra_tree(rng, trace_id, start_ns, template):
    """A root and 1..7 children nested inside it, in whole milliseconds."""
    count = rng.randrange(2, 9)
    duration = rng.randrange(10, 20_000) * NS_PER_MS
    root = make_span(trace_id, "s-00", None, rng.choice(PLAIN_TYPES), rng.choice(["extra-agent", "extra-pipeline", "Extra-Job"]),
                     start_ns, start_ns + duration)
    spans = [root]
    for index in range(1, count):
        offset = rng.randrange(0, duration // NS_PER_MS) * NS_PER_MS
        length = rng.randrange(0, max(1, (duration - offset) // NS_PER_MS)) * NS_PER_MS
        parent = spans[rng.randrange(len(spans))]["span_id"]
        kind = rng.choice(CUSTOM_TYPES) if template == 9 else rng.choice(PLAIN_TYPES)
        spans.append(make_span(trace_id, f"s-{index:02d}", parent, kind, f"step-{rng.choice(EXTRA_WORDS)[:12]}",
                               start_ns + offset, start_ns + offset + length))
    return spans


def apply_template(rng, spans, template):
    root = spans[0]
    if template == 0:  # two null-parent spans with the same start: smallest span id is the root
        spans.append(dict(root, span_id=rng.choice(["s-0", "s-000"]), name="second-root", input="a second null-parent span"))
    elif template == 1:  # no null parent: the root is the earliest orphan
        root["parent_span_id"] = "ghost"
        spans[-1]["parent_span_id"] = "ghost-2"
        if rng.random() < 0.5:
            spans[-1]["start_time"] = format_ns(parse_ns(root["start_time"]) - NS_PER_SECOND)
    elif template == 2:  # a parent cycle: the root is the earliest span
        root["parent_span_id"] = spans[-1]["span_id"]
        spans[-1]["parent_span_id"] = root["span_id"]
        for span in spans[1:-1]:
            span["parent_span_id"] = root["span_id"]
    elif template == 3:
        root["end_time"] = None
    elif template == 4:
        for span in spans:
            span["end_time"] = None
    elif template == 5:
        root["input"] = unicode_text(rng, rng.randrange(500, 530))
        root["output"] = {"zeta": unicode_text(rng, 300), "alpha": [1, "two", {"b": 2, "a": 1}], "mid": None}
    elif template == 6:
        root["input"] = "x" * PREVIEW_BYTES
        root["output"] = "y" * (PREVIEW_BYTES + 1)
    elif template == 7:  # no payloads; attributes that hold no data count as missing
        root["input"] = None
        root.pop("output")
        root["attributes"] = {"extra": rng.choice([{"labels": [], "tier": None}, {"labels": [None], "tier": None}])}
    elif template == 8:
        root["input"] = rng.choice([42, True, [1, "a", {"b": 2, "a": 1}], {"z": 1, "a": [0.5, "x"]}, "plain"])
        root["output"] = rng.choice([0, False, [], {}, "done"])
    elif template == 10:
        spans[-1]["error"] = "soft failure: cache miss"
    elif template == 11:
        spans[-1]["status"] = "error"
    elif template == 13:  # identical values on purpose: sorts must fall back to trace_id
        for span in spans:
            span["cost_usd"], span["tokens"] = 0.1, {"prompt": 1, "completion": 2, "total": 3}
    if template not in (5, 6, 7, 8) and rng.random() < 0.5:
        root["input"] = {"question": rng.choice(EXTRA_WORDS) + " " + unicode_text(rng, rng.randrange(10, 900))}
        root["output"] = unicode_text(rng, rng.randrange(10, 700))
    if rng.random() < 0.1:
        spans[rng.randrange(len(spans))]["status"] = rng.choice(["error", "timeout"])


def make_extras(seed, start_ns, window_ns):
    """Part A goes into segments; part B is posted last and stays hot."""
    rng = random.Random(seed * 7919 + 1)
    shared_start = start_ns + window_ns // 2
    part_a = []
    for index in range(EXTRA_TRACES):
        template = index % EXTRA_TEMPLATES
        start = shared_start if index % 40 == 0 else start_ns + rng.randrange(window_ns // NS_PER_MS) * NS_PER_MS
        trace_id = f"xtr-{index:05d}"
        spans = extra_tree(rng, trace_id, start, template)
        for span in spans:
            decorate(rng, span, template)
        apply_template(rng, spans, template)
        part_a.append(spans)
    part_b = []
    for index in range(EXTRA_HOT_TRACES):
        template = index % EXTRA_TEMPLATES
        trace_id = f"xtr-hot-{index:05d}"
        spans = extra_tree(rng, trace_id, start_ns + rng.randrange(window_ns // NS_PER_MS) * NS_PER_MS, template)
        for span in spans:
            decorate(rng, span, template)
        apply_template(rng, spans, template)
        part_b.extend(spans)
    for index in range(EXTRA_TOUCHED):  # later spans for part A traces: they straddle hot and segments
        spans = part_a[rng.randrange(len(part_a))]
        root = spans[0]
        start = parse_ns(root["start_time"])
        if index % 3 == 0:  # an earlier null-parent span: new root and new start time
            new = make_span(root["trace_id"], "s-early", None, "agent", "late-early-root", start - 2 * NS_PER_HOUR,
                            start - 2 * NS_PER_HOUR + 5 * NS_PER_MS, input="arrived late, starts early")
        elif index % 3 == 1:  # replaces an existing span: the newest copy wins
            new = dict(spans[-1], status="error", error="replaced in the hot store", name="replaced-span")
        else:
            new = make_span(root["trace_id"], f"s-hot-{index}", root["span_id"], "tool", "late-tool",
                            start + NS_PER_MS, start + 3 * NS_PER_MS, model="extra-model-a", tags=["beta"], cost_usd=0.2)
        part_b.append(new)
    return [span for spans in part_a for span in spans], part_b


# ---------------------------------------------------------------- text queries (evaluated like the server's Tantivy index)

# Each entry: the text_query sent to the server, and the same query as a tree the oracle
# evaluates per span: ("term", word) | ("phrase", [words]) | ("and", [...]) | ("or", [...]) |
# ("not", x) (only inside "and"). A trace matches when one of its spans matches.
TEXT_QUERIES = [
    ("refund", ("term", "refund")),
    ("refund invoice", ("or", [("term", "refund"), ("term", "invoice")])),
    ("refund AND invoice", ("and", [("term", "refund"), ("term", "invoice")])),
    ('"upstream returned"', ("phrase", ["upstream", "returned"])),
    ("injected", ("term", "injected")),
    ("zebracorn", ("term", "zebracorn")),
    ('"quantum leap"', ("phrase", ["quantum", "leap"])),
    ("(parser OR lifetime) AND borrow", ("and", [("or", [("term", "parser"), ("term", "lifetime")]), ("term", "borrow")])),
    ("warranty AND carrier AND label", ("and", [("term", "warranty"), ("term", "carrier"), ("term", "label")])),
    ('"tests failed"', ("phrase", ["tests", "failed"])),
    ("kb search", ("or", [("term", "kb"), ("term", "search")])),
    ('"kb search"', ("phrase", ["kb", "search"])),
    ("refund -invoice", ("and", [("term", "refund"), ("not", ("term", "invoice"))])),
    ("zürich OR 数据", ("or", [("term", "zürich"), ("term", "数据")])),
    ("naïve AND café", ("and", [("term", "naïve"), ("term", "café")])),
    ("lattice orbit", ("or", [("term", "lattice"), ("term", "orbit")])),
    ('"cache miss" OR timeout', ("or", [("phrase", ["cache", "miss"]), ("term", "timeout")])),
    ("grep AND codebase", ("and", [("term", "grep"), ("term", "codebase")])),
    ("nosuchwordanywhere", ("term", "nosuchwordanywhere")),
    ("a" * 45, ("term", "a" * 45)),
    ("refund AND NOT invoice", ("and", [("term", "refund"), ("not", ("term", "invoice"))])),
]
TEXT_INDEX = {query: index for index, (query, _) in enumerate(TEXT_QUERIES)}
_TERM_RES = {}


def term_re(words):
    key = tuple(words)
    if key not in _TERM_RES:
        body = r"[\W_]+".join(re.escape(word) for word in words)
        _TERM_RES[key] = re.compile(r"(?<![^\W_])" + body + r"(?![^\W_])")
    return _TERM_RES[key]


def flatten_text(value, out):
    """Every string in a JSON value, in serde_json's (sorted-key) order, like the indexer."""
    if isinstance(value, str):
        out.append(value)
    elif isinstance(value, list):
        for item in value:
            flatten_text(item, out)
    elif isinstance(value, dict):
        for key in sorted(value):
            flatten_text(value[key], out)


def span_fields(span):
    fields = [span.get("name") or ""]
    for key in ("input", "output"):
        parts = []
        if span.get(key) is not None:
            flatten_text(span[key], parts)
        fields.append(" ".join(parts))
    fields.append(span.get("error") or "")
    return [field.lower() for field in fields]


def text_node(node, fields):
    kind = node[0]
    if kind in ("term", "phrase"):
        words = [node[1]] if kind == "term" else node[1]
        if len(words[0].encode()) >= MAX_TOKEN_BYTES or any(len(w.encode()) >= MAX_TOKEN_BYTES for w in words):
            return False
        pattern = term_re(words)
        return any(words[0] in field and pattern.search(field) for field in fields)
    if kind == "or":
        return any(text_node(child, fields) for child in node[1])
    if kind == "and":
        positive = [child for child in node[1] if child[0] != "not"]
        negative = [child[1] for child in node[1] if child[0] == "not"]
        return (all(text_node(child, fields) for child in positive)
                and not any(text_node(child, fields) for child in negative))
    raise ValueError(f"unknown text node {kind}")


def text_mask(spans):
    mask = 0
    all_fields = [span_fields(span) for span in spans]
    for index, (_, tree) in enumerate(TEXT_QUERIES):
        if any(text_node(tree, fields) for fields in all_fields):
            mask |= 1 << index
    return mask


# ---------------------------------------------------------------- custom filters (PathFilter, plus "contains")


def pred(scope, path, op, value=None):
    predicate = {"scope": scope, "path": path, "op": op}
    if value is not None or op not in ("exists",):
        predicate["value"] = value
    return {"predicate": predicate}


CUSTOM_FILTERS = [
    pred("root", "attributes.region", "eq", "eu-west-1"),
    pred("any", "attributes.customer.tier", "in", ["enterprise", "platinum"]),
    pred("all", "attributes.extra.tier", "exists"),
    pred("span", "attributes.attempt", "gt", 2),
    pred("trace", "trace.span_count", "ge", 30),
    pred("trace", "trace.error_count", "ge", 2),
    pred("trace", "trace.status", "eq", "timeout"),
    pred("any", "attributes.extra.labels", "contains", "red"),
    pred("root", "attributes.branch", "contains", "cache"),
    {"not": pred("root", "attributes.language", "eq", "rust")},
    {"or": [pred("root", "attributes.app_version", "eq", "2.0.0-beta"),
            {"and": [pred("any", "attributes.extra.beta", "eq", True), pred("any", "attributes.extra.retries", "ge", 4)]}]},
    pred("root", "attributes.region", "ne", "us-east-1"),
    pred("any", "attributes.extra.budget", "lt", 0.5),
    pred("trace", "trace.attributes.experiment.variant", "eq", "treatment"),
    pred("any", "attributes.extra.nested.depth", "ge", 3),
    pred("any", "attributes.extra.labels", "contains_all", ["red", "blue"]),
    pred("root", "attributes.user_id", "contains", "user-001"),
    pred("any", "attributes.operation", "exists"),
    {"and": [pred("root", "attributes.channel", "eq", "email"), pred("trace", "trace.span_count", "lt", 12)]},
    pred("root", "attributes.index_version", "le", "v2"),
    pred("root", "attributes.extra.labels", "exists"),
    pred("any", "attributes.extra.tier", "ne", "gold"),
]
FILTER_INDEX = {json.dumps(f, sort_keys=True): index for index, f in enumerate(CUSTOM_FILTERS)}
_PATHS = {}
PATH_RE = re.compile(r"([^.\[\]]+)|\[(\d+|\*)\]")


def parse_path(path):
    segments = []
    for key, bracket in PATH_RE.findall(path):
        if key:
            segments.append(key)
        elif bracket == "*":
            segments.append("*")
        else:
            segments.append(int(bracket))
    return segments


def resolve(value, segments):
    if not segments:
        return [value]
    head, rest = segments[0], segments[1:]
    if isinstance(head, str) and head != "*":
        return resolve(value[head], rest) if isinstance(value, dict) and head in value else []
    if not isinstance(value, list):
        return []
    if head == "*":
        return [found for item in value for found in resolve(item, rest)]
    return resolve(value[head], rest) if head < len(value) else []


def scalar(value):
    if isinstance(value, bool):
        return ("b", value)
    if isinstance(value, (int, float)):
        return ("n", value)
    if isinstance(value, str):
        return ("s", value)
    return None


def compare(left, right):
    """-1/0/1, or None when the kinds differ (a string never equals a number)."""
    if left is None or right is None or left[0] != right[0]:
        return None
    return (left[1] > right[1]) - (left[1] < right[1])


def holds_data(value):
    """A span attribute exists only when it holds data: null, [], [null] and {} count as missing."""
    if value is None:
        return False
    if isinstance(value, list):
        return any(holds_data(item) for item in value)
    if isinstance(value, dict):
        return bool(value)
    return True


def values_match(predicate, values, span=True):
    values = [value for value in values if value is not None]
    op, target = predicate["op"], predicate.get("value")
    if span and op in ("exists", "ne"):
        values = [value for value in values if holds_data(value)]
    if op == "exists":
        return bool(values)
    if op in ("eq", "ne", "gt", "ge", "lt", "le"):
        results = [compare(scalar(value), scalar(target)) for value in values]
        if op == "ne":
            return bool(values) and not any(result == 0 for result in results)
        wanted = {"eq": (0,), "gt": (1,), "ge": (0, 1), "lt": (-1,), "le": (-1, 0)}[op]
        return any(result in wanted for result in results if result is not None)
    if op == "in":
        return any(compare(scalar(value), scalar(item)) == 0 for value in values for item in target)
    if op in ("contains_any", "contains_all"):
        elements = [item for value in values for item in (value if isinstance(value, list) else [value])]
        elements = [scalar(item) for item in elements if scalar(item) is not None]
        if not elements:
            return False
        hits = [any(compare(element, scalar(item)) == 0 for element in elements) for item in target]
        return any(hits) if op == "contains_any" else all(hits)
    if op == "contains":
        for value in values:
            if isinstance(value, str) and isinstance(target, str) and target in value:
                return True
            if isinstance(value, list) and any(compare(scalar(item), scalar(target)) == 0 for item in value):
                return True
        return False
    raise ValueError(f"operator {op} is not modelled by the oracle")


def filter_matches(node, spans, root, view):
    if "and" in node:
        return all(filter_matches(child, spans, root, view) for child in node["and"])
    if "or" in node:
        return any(filter_matches(child, spans, root, view) for child in node["or"])
    if "not" in node:
        return not filter_matches(node["not"], spans, root, view)
    predicate = node["predicate"]
    segments = _PATHS.get(predicate["path"]) or _PATHS.setdefault(predicate["path"], parse_path(predicate["path"]))
    scope = predicate.get("scope", "any")
    if scope == "trace":
        return values_match(predicate, resolve(view, segments[1:]), span=False)
    def on_span(span):
        source = span.get(segments[0])
        return values_match(predicate, resolve(source, segments[1:]) if source is not None else [])
    if scope in ("span", "any"):
        return any(on_span(span) for span in spans)
    if scope == "all":
        return all(on_span(span) for span in spans)
    if scope == "root":
        return on_span(root)
    raise ValueError(f"scope {scope}")


# ---------------------------------------------------------------- derived trace values (contract section 1)


def type_name(kind):
    if isinstance(kind, dict):
        return "custom:" + kind["custom"]
    return kind


def preview(payload):
    """(text, truncated) for a root payload: strings as themselves, the rest as compact JSON,
    cut to at most 512 bytes at a UTF-8 character boundary."""
    if payload is None:
        return None, False
    text = payload if isinstance(payload, str) else json.dumps(
        payload, separators=(",", ":"), ensure_ascii=False, sort_keys=True)
    raw = text.encode()
    if len(raw) <= PREVIEW_BYTES:
        return text, False
    cut = PREVIEW_BYTES
    while cut > 0 and (raw[cut] & 0xC0) == 0x80:
        cut -= 1
    return raw[:cut].decode(), True


def pick_root(ordered, ids):
    """ordered: spans sorted by (start, span_id). Contract root rule."""
    for candidates in (
        [s for s in ordered if s[2].get("parent_span_id") is None],
        [s for s in ordered if s[2].get("parent_span_id") not in ids],
        ordered,
    ):
        if candidates:
            return candidates[0]
    return None


class TraceInfo:
    __slots__ = ("trace_id", "start", "end", "duration", "status", "span_count", "error_count",
                 "tokens", "cost", "models", "tags", "span_types", "scores", "score_all", "first_error",
                 "root", "root_name", "span_durations", "span_costs", "span_scores", "text_mask",
                 "filter_mask")


def summarize(trace_id, spans):
    ordered = sorted(((parse_ns(s["start_time"]), s["span_id"], s, parse_ns(s["end_time"]) if s.get("end_time") else None)
                      for s in spans), key=lambda t: (t[0], t[1]))
    ids = {s["span_id"] for s in spans}
    root_start, _, root, root_end = pick_root(ordered, ids)
    info = TraceInfo()
    info.trace_id = trace_id
    info.start = ordered[0][0]
    ends = [t[3] for t in ordered if t[3] is not None]
    info.end = max(ends) if ends else None
    info.duration = None if info.end is None else (info.end - info.start) / NS_PER_MS
    info.status = max((s["status"] for s in spans), key=STATUS_RANK.__getitem__)
    info.span_count = len(spans)
    info.error_count = sum(1 for s in spans if s["status"] == "error")
    tokens = [s["tokens"]["total"] for s in spans if s.get("tokens")]
    info.tokens = sum(tokens) if tokens else None
    costs = [t[2]["cost_usd"] for t in ordered if t[2].get("cost_usd") is not None]
    total = 0.0
    for cost in costs:
        total += cost
    info.cost = total if costs else None
    info.models = sorted({s["model"] for s in spans if s.get("model") is not None})
    info.tags = sorted({tag for s in spans for tag in s.get("tags") or []})
    info.span_types = sorted({type_name(s["span_type"]) for s in spans})
    scores = {}
    for s in spans:
        for score in s.get("scores") or []:
            scores.setdefault(score["name"], []).append(score["value"])
    info.span_scores = {name: tuple(values) for name, values in scores.items()}
    info.scores = [{"name": name, "min": min(v), "max": max(v), "count": len(v)} for name, v in sorted(scores.items())]
    info.score_all = max((max(v) for v in scores.values()), default=None)
    info.first_error = None
    for _, _, s, _ in ordered:
        if s["status"] == "error" or s.get("error"):
            info.first_error = {"span_id": s["span_id"], "name": s["name"], "message": s.get("error")}
            break
    info.root_name = root["name"]
    input_preview, input_truncated = preview(root.get("input"))
    output_preview, output_truncated = preview(root.get("output"))
    info.root = {
        "span_id": root["span_id"], "name": root["name"], "span_type": type_name(root["span_type"]),
        "status": root["status"], "start_time": root_start, "end_time": root_end,
        "duration_ms": None if root_end is None else (root_end - root_start) / NS_PER_MS,
        "input_preview": input_preview, "input_truncated": input_truncated,
        "output_preview": output_preview, "output_truncated": output_truncated,
    }
    info.span_durations = tuple((end - start) / NS_PER_MS for start, _, _, end in ordered if end is not None)
    info.span_costs = tuple(costs)
    info.text_mask = text_mask(spans)
    view = {"span_count": info.span_count, "error_count": info.error_count, "status": info.status,
            "attributes": root.get("attributes")}
    mask = 0
    plain = [t[2] for t in ordered]
    for index, node in enumerate(CUSTOM_FILTERS):
        if filter_matches(node, plain, root, view):
            mask |= 1 << index
    info.filter_mask = mask
    return info


# ---------------------------------------------------------------- the request semantics (filters, sort, cap)


def as_list(value):
    if value is None:
        return None
    return value if isinstance(value, list) else [value]


def in_range(value, bounds):
    if value is None:
        return False
    low, high = bounds.get("min"), bounds.get("max")
    return (low is None or value >= low) and (high is None or value <= high)


def matches(info, request):
    if "time_start" in request and info.start < parse_ns(request["time_start"]):
        return False
    if "time_end" in request and info.start > parse_ns(request["time_end"]):
        return False
    statuses = as_list(request.get("status"))
    if statuses is not None and info.status not in statuses:
        return False
    for single, plural, have in (("model", "models", info.models), ("span_type", "span_types", info.span_types),
                                 ("tag", "tags", info.tags)):
        wanted = as_list(request.get(plural, request.get(single)))
        if wanted is not None and not set(wanted) & set(have):
            return False
    prefixes = as_list(request.get("root_name_prefix"))
    if prefixes is not None and not any(info.root_name.startswith(p) for p in prefixes):
        return False
    if "span_latency_ms" in request and not any(in_range(d, request["span_latency_ms"]) for d in info.span_durations):
        return False
    if "trace_latency_ms" in request and not in_range(info.duration, request["trace_latency_ms"]):
        return False
    if "span_cost_usd" in request and not any(in_range(c, request["span_cost_usd"]) for c in info.span_costs):
        return False
    if "trace_cost_usd" in request and not in_range(info.cost, request["trace_cost_usd"]):
        return False
    for entry in request.get("scores", []):
        values = info.span_scores.get(entry["name"], ())
        if entry.get("scope", "span") == "trace":
            if not in_range(max(values) if values else None, entry):
                return False
        elif not any(in_range(v, entry) for v in values):
            return False
    if "text_query" in request and not info.text_mask >> TEXT_INDEX[request["text_query"]] & 1:
        return False
    if "filter" in request and not info.filter_mask >> FILTER_INDEX[json.dumps(request["filter"], sort_keys=True)] & 1:
        return False
    return True


def sort_value(info, sort):
    by = sort.get("by", "date")
    if by == "date":
        return info.start
    if by == "duration":
        return info.duration
    if by == "cost":
        return info.cost
    if by == "tokens":
        return info.tokens
    if by == "errors":
        return info.error_count
    if by == "score":
        name = sort.get("score_name")
        if name is None:
            return info.score_all
        values = info.span_scores.get(name)
        return max(values) if values else None
    raise ValueError(f"sort by {by}")


_BY_START = []


def time_candidates(infos, request):
    """The traces inside the request's time range, found by bisection on start time."""
    if "time_start" not in request and "time_end" not in request:
        return infos
    if not _BY_START or _BY_START[0] is not infos:
        ordered = sorted(infos, key=lambda info: info.start)
        _BY_START[:] = [infos, ordered, [info.start for info in ordered]]
    _, ordered, starts = _BY_START
    low = bisect.bisect_left(starts, parse_ns(request["time_start"])) if "time_start" in request else 0
    high = bisect.bisect_right(starts, parse_ns(request["time_end"])) if "time_end" in request else len(starts)
    return ordered[low:high]


def oracle_search(infos, request):
    """The full ordered result list for a request (no paging)."""
    sort = request.get("sort", {"by": "date", "order": "desc"})
    descending = sort.get("order", "desc") == "desc"
    valued, nulls = [], []
    for info in time_candidates(infos, request):
        if matches(info, request):
            value = sort_value(info, sort)
            if value is None:
                nulls.append(info)
            else:
                valued.append((-value if descending else value, info.trace_id, info))
    valued.sort(key=lambda t: (t[0], t[1]))
    nulls.sort(key=lambda info: info.trace_id)
    return [t[2] for t in valued] + nulls


# ---------------------------------------------------------------- comparing a response row with the oracle


def time_field(got, want):
    if want is None:
        return got is None
    try:
        return got is not None and parse_ns(got) == want
    except (TypeError, ValueError):
        return False


def compare_row(row, info):
    """Mismatch descriptions for one result row (empty when it is right)."""
    problems = []
    def check(name, ok, got, want):
        if not ok:
            problems.append(f"{name}: got {got!r}, want {want!r}")
    check("start_time", time_field(row.get("start_time"), info.start), row.get("start_time"), format_ns(info.start))
    check("end_time", time_field(row.get("end_time"), info.end), row.get("end_time"),
          None if info.end is None else format_ns(info.end))
    check("duration_ms", close(row.get("duration_ms"), info.duration), row.get("duration_ms"), info.duration)
    for name in ("status", "span_count", "error_count", "tokens", "models", "tags", "span_types", "first_error"):
        check(name, row.get(name) == getattr(info, name), row.get(name), getattr(info, name))
    check("cost_usd", close(row.get("cost_usd"), info.cost), row.get("cost_usd"), info.cost)
    got_scores = row.get("scores")
    scores_ok = isinstance(got_scores, list) and len(got_scores) == len(info.scores) and all(
        g.get("name") == w["name"] and g.get("count") == w["count"] and close(g.get("min"), w["min"])
        and close(g.get("max"), w["max"]) for g, w in zip(got_scores, info.scores))
    check("scores", scores_ok, got_scores, info.scores)
    got_root, want_root = row.get("root") or {}, info.root
    for name in ("span_id", "name", "span_type", "status", "input_preview", "input_truncated",
                 "output_preview", "output_truncated"):
        check("root." + name, got_root.get(name) == want_root[name], got_root.get(name), want_root[name])
    for name in ("start_time", "end_time"):
        want = want_root[name]
        check("root." + name, time_field(got_root.get(name), want), got_root.get(name),
              None if want is None else format_ns(want))
    check("root.duration_ms", close(got_root.get("duration_ms"), want_root["duration_ms"]),
          got_root.get("duration_ms"), want_root["duration_ms"])
    return problems


# ---------------------------------------------------------------- corpus, prepared files, ingest

LATE_RATE = 0.02
LATE_SHIFT_SHARE = 40  # percent of late spans moved 1..5 hours away from their trace
DELETED_TRACES = 25
UPDATED_TRACES = 100
BATCH_SPANS = 2000
COMPACT_EVERY_SPANS = 98_000
POST_THREADS = 4
TRACE_ID_RE = re.compile(r'"trace_id":"([^"]*)"')


def run_generator(gen, out, seed, traces, extra):
    command = [str(gen), "--out", str(out), "--force", "--seed", str(seed), "--traces", str(traces),
               "--namespace", NAMESPACE, "--tenant", TENANT, "--batch-spans", str(BATCH_SPANS)] + extra
    subprocess.run(command, check=True, stdout=subprocess.DEVNULL)


def stamp_matches(path, stamp):
    try:
        return json.loads(Path(path).read_text()) == stamp
    except (OSError, json.JSONDecodeError):
        return False


def generate(args, work):
    stamp = {"seed": args.seed, "traces": args.traces, "version": ORACLE_VERSION}  # --fresh after changing the generator
    stamp_file = work / "corpus.stamp.json"
    if not args.fresh and stamp_matches(stamp_file, stamp):
        log("corpus: reusing " + str(work / "corpus"))
        return
    twins = max(10, args.traces // 2000)
    run_generator(args.gen, work / "corpus" / "main", args.seed, args.traces,
                  ["--twins", str(twins), "--out-of-order", "--late-rate", str(LATE_RATE)])
    run_generator(args.gen, work / "corpus" / "hot", args.seed + 1, max(200, args.traces // 50), [])
    run_generator(args.gen, work / "corpus" / "scroll", args.seed + 2, max(300, args.traces // 30), [])
    stamp_file.write_text(json.dumps(stamp))


def read_spans(file):
    return json.loads(Path(file).read_text())["spans"]


def write_spans(file, spans):
    Path(file).write_text(json.dumps({"spans": spans}))


def shift_late(span):
    """A seeded share of late spans moves 1..5 hours earlier or later."""
    value = crc(span["trace_id"], span["span_id"])
    if value % 100 >= LATE_SHIFT_SHARE:
        return span
    hours = (value >> 8) % 5 + 1
    shift = hours * NS_PER_HOUR * (-1 if (value >> 16) & 1 else 1)
    moved = dict(span, start_time=format_ns(parse_ns(span["start_time"]) + shift))
    if span.get("end_time"):
        moved["end_time"] = format_ns(parse_ns(span["end_time"]) + shift)
    return moved


def prepare(args, work):
    """Shifted late files, updates, deletions and extras. Returns what the oracle needs."""
    main = work / "corpus" / "main"
    prepared = work / "prepared"
    manifest = json.loads((main / "manifest.json").read_text())
    cached = prepared / "prepared.pickle"
    stamp = {"corpus": json.loads((work / "corpus.stamp.json").read_text()), "script": script_hash()}
    if not args.fresh and stamp_matches(prepared / "stamp.json", stamp):
        with open(cached, "rb") as handle:
            return pickle.load(handle)
    if prepared.exists():
        shutil.rmtree(prepared)
    prepared.mkdir(parents=True)
    overrides, late_traces = {}, set()
    late_files = sorted(main.glob("late-*.json"))
    for number, file in enumerate(late_files):
        spans = [shift_late(span) for span in read_spans(file)]
        for span in spans:
            overrides[(span["trace_id"], span["span_id"])] = span
            late_traces.add(span["trace_id"])
        part = "a" if number < len(late_files) // 2 else "b"
        write_spans(prepared / f"late-{part}-{number:06d}.json", spans)
    rng = random.Random(args.seed)
    candidates = [f"gen{args.seed}-{n:07d}" for n in range(args.traces)]
    candidates = [trace_id for trace_id in candidates if trace_id not in late_traces]
    chosen = rng.sample(candidates, DELETED_TRACES + UPDATED_TRACES)
    deleted, updated = set(chosen[:DELETED_TRACES]), set(chosen[DELETED_TRACES:])
    updates = {}
    with open(main / "spans.jsonl") as handle:
        for line in handle:
            trace_id = TRACE_ID_RE.search(line).group(1)
            if trace_id in updated and trace_id not in updates:
                span = json.loads(line)
                if span["parent_span_id"] is not None:
                    updates[trace_id] = dict(span, status="error", error="updated after compaction",
                                             name=span["name"] + "-updated", cost_usd=0.5)
    for span in updates.values():
        overrides[(span["trace_id"], span["span_id"])] = span
    write_spans(prepared / "updates.json", list(updates.values()))
    (prepared / "deleted.json").write_text(json.dumps(sorted(deleted)))
    start_ns = parse_ns(manifest["config"]["start"])
    window_ns = manifest["config"]["window_minutes"] * 60 * NS_PER_SECOND
    extras_a, extras_b = make_extras(args.seed, start_ns, window_ns)
    write_spans(prepared / "extras-a.json", extras_a)
    write_spans(prepared / "extras-b.json", extras_b)
    result = {"overrides": overrides, "deleted": deleted, "extras": extras_a + extras_b,
              "window": (start_ns, start_ns + window_ns)}
    with open(cached, "wb") as handle:
        pickle.dump(result, handle)
    (prepared / "stamp.json").write_text(json.dumps(stamp))
    return result


ORACLE_CODE = ("parse_ns", "format_ns", "crc", "make_span", "unicode_text", "decorate", "extra_tree",
               "apply_template", "make_extras", "term_re", "flatten_text", "span_fields", "text_node",
               "text_mask", "pred", "parse_path", "resolve", "scalar", "compare", "values_match",
               "filter_matches", "type_name", "preview", "pick_root", "summarize", "shift_late", "prepare",
               "summarize_chunk", "trace_chunks", "holds_data")


def script_hash():
    """Hash of the code and constants the prepared files and the oracle depend on, so editing
    the checks does not rebuild the oracle but editing the oracle does."""
    import inspect
    module = sys.modules[__name__]
    parts = [inspect.getsource(getattr(module, name)) for name in ORACLE_CODE]
    parts += [repr(value) for value in (TEXT_QUERIES, CUSTOM_FILTERS, TENANT, NAMESPACE, PREVIEW_BYTES,
                                        MAX_TOKEN_BYTES, STATUS_RANK, LATE_SHIFT_SHARE, DELETED_TRACES,
                                        UPDATED_TRACES, EXTRA_TRACES, EXTRA_HOT_TRACES, EXTRA_TOUCHED)]
    return zlib.crc32("\n".join(parts).encode())


def post_files(port, files):
    """Posts batch files with a few connections at once; returns the number of spans."""
    files = list(files)
    errors = []
    def worker(part):
        client = Client(port)
        try:
            for file in part:
                client.post_file("/v1/spans", file)
        except Exception as error:  # reported below, after the other threads finish
            errors.append(error)
    threads = [threading.Thread(target=worker, args=(files[i::POST_THREADS],)) for i in range(POST_THREADS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    if errors:
        raise errors[0]


def compact_all(client):
    """Compacts until a pass writes no segment; returns the number of segments written."""
    written = 0
    for _ in range(200):
        segments = client.ok("POST", "/v1/compact", {}).get("segments", [])
        if not segments:
            return written
        written += len(segments)
    raise RuntimeError("compaction did not finish in 200 passes")


def count_spans(files):
    return sum(len(read_spans(file)) for file in files)


def post_and_compact(port, client, files, progress):
    """Posts about COMPACT_EVERY_SPANS spans, compacts, and repeats, as background compaction
    would; compacting a million hot spans in one pass needs several GB. Returns segments written."""
    written, group = 0, []
    for number, file in enumerate(files):
        group.append(file)
        if len(group) * BATCH_SPANS >= COMPACT_EVERY_SPANS:
            post_files(port, group)
            written += compact_all(client)
            group = []
            progress(f"posted {number + 1} of {len(files)} files, {written} segments")
    post_files(port, group)
    return written + compact_all(client)


def ingest(port, work, timings, progress):
    """The load sequence described in the header. Returns facts for the summary."""
    client = Client(port)
    main, prepared, hot = work / "corpus" / "main", work / "prepared", work / "corpus" / "hot"
    started = time.time()
    first = post_and_compact(port, client, [prepared / "extras-a.json"] + sorted(main.glob("batch-*.json")), progress)
    timings["post on-time batches and compact"] = time.time() - started
    post_files(port, [prepared / "updates.json"])
    for trace_id in json.loads((prepared / "deleted.json").read_text()):
        status, body = client.call("DELETE", f"/v1/traces/{TENANT}/{NAMESPACE}/{trace_id}")
        if status not in (200, 204):
            raise RuntimeError(f"DELETE {trace_id}: {status} {body}")
    post_files(port, sorted(prepared.glob("late-a-*.json")))
    started = time.time()
    second = compact_all(client)
    timings["compact (second, late spans)"] = time.time() - started
    hot_files = sorted(prepared.glob("late-b-*.json")) + sorted(hot.glob("batch-*.json")) + [prepared / "extras-b.json"]
    post_files(port, hot_files)
    return {"segments_first": first, "segments_second": second, "hot_spans_posted": count_spans(hot_files)}


# ---------------------------------------------------------------- the oracle

CHUNK_TRACES = 500
ORACLE_WORKERS = 3
_OVERRIDES = {}


def summarize_chunk(chunk):
    out = []
    for trace_id, lines in chunk:
        spans = {}
        for line in lines:
            span = json.loads(line) if isinstance(line, str) else line
            span = _OVERRIDES.get((trace_id, span["span_id"]), span)
            spans[span["span_id"]] = span
        out.append(summarize(trace_id, list(spans.values())))
    return out


def trace_chunks(files, deleted, extra_spans):
    """Groups spans.jsonl lines by trace (each file lists a trace's spans together)."""
    seen = set()
    chunk, current, lines = [], None, []
    for file in files:
        with open(file) as handle:
            for line in handle:
                trace_id = TRACE_ID_RE.search(line).group(1)
                if trace_id != current:
                    if current is not None and current not in deleted:
                        chunk.append((current, lines))
                        if len(chunk) >= CHUNK_TRACES:
                            yield chunk
                            chunk = []
                    if trace_id in seen:
                        raise RuntimeError(f"{file}: spans of {trace_id} are not together")
                    seen.add(trace_id)
                    current, lines = trace_id, []
                lines.append(line)
    if current is not None and current not in deleted:
        chunk.append((current, lines))
    grouped = {}
    for span in extra_spans:
        grouped.setdefault(span["trace_id"], []).append(span)
    for trace_id, spans in grouped.items():
        if trace_id in seen:
            raise RuntimeError(f"extra trace id {trace_id} collides with the corpus")
        chunk.append((trace_id, spans))
    yield chunk


def oracle_stamp(work):
    return {"corpus": json.loads((work / "corpus.stamp.json").read_text()), "script": script_hash()}


def build_oracle(args, work, prepared, pool):
    cached = work / "oracle.pickle"
    stamp = oracle_stamp(work)
    if not args.fresh and stamp_matches(work / "oracle.stamp.json", stamp):
        with open(cached, "rb") as handle:
            return pickle.load(handle)
    files = [work / "corpus" / "main" / "spans.jsonl", work / "corpus" / "hot" / "spans.jsonl"]
    infos = []
    for part in pool.imap(summarize_chunk, trace_chunks(files, prepared["deleted"], prepared["extras"])):
        infos.extend(part)
    with open(cached, "wb") as handle:
        pickle.dump(infos, handle, protocol=pickle.HIGHEST_PROTOCOL)
    (work / "oracle.stamp.json").write_text(json.dumps(stamp))
    return infos


# ---------------------------------------------------------------- queries


def gather_facts(infos, window):
    durations = sorted(i.duration for i in infos if i.duration is not None)
    costs = sorted(i.cost for i in infos if i.cost is not None)
    span_durations = sorted(d for i in infos[::50] for d in i.span_durations)
    span_costs = sorted(c for i in infos[::50] for c in i.span_costs)
    def pick(values, share):
        return values[min(len(values) - 1, int(share * len(values)))] if values else 0
    counts = {"models": {}, "tags": {}, "span_types": {}, "score_names": {}}
    for info in infos:
        for key, values in (("models", info.models), ("tags", info.tags), ("span_types", info.span_types),
                            ("score_names", [score["name"] for score in info.scores])):
            for value in values:
                counts[key][value] = counts[key].get(value, 0) + 1
    return {
        "window": window,
        "counts": counts,
        "models": sorted({m for i in infos for m in i.models}),
        "tags": sorted({t for i in infos for t in i.tags}),
        "span_types": sorted({t for i in infos for t in i.span_types}),
        "score_names": sorted({s["name"] for i in infos for s in i.scores}),
        "root_names": sorted({i.root_name for i in infos}),
        "duration_q": [pick(durations, q / 20) for q in range(21)],
        "cost_q": [pick(costs, q / 20) for q in range(21)],
        "span_duration_q": [pick(span_durations, q / 20) for q in range(21)],
        "span_cost_q": [pick(span_costs, q / 20) for q in range(21)],
    }


def window_at(facts, share, minutes):
    start, end = facts["window"]
    begin = start + int((end - start) * share) // NS_PER_MS * NS_PER_MS
    return {"time_start": format_ns(begin), "time_end": format_ns(begin + minutes * 60 * NS_PER_SECOND)}


def fixed_queries(facts):
    """The 50 hand-picked searches of check a."""
    dq, cq, sdq, scq = facts["duration_q"], facts["cost_q"], facts["span_duration_q"], facts["span_cost_q"]
    T = lambda i: TEXT_QUERIES[i][0]
    F = lambda i: CUSTOM_FILTERS[i]
    sort = lambda by, order, name=None: {"sort": dict({"by": by, "order": order}, **({"score_name": name} if name else {}))}
    queries = [
        {},
        sort("date", "asc"),
        {"status": "error"},
        dict({"status": ["error", "timeout"]}, **window_at(facts, 0.3, 120)),
        dict({"status": "timeout"}, **sort("duration", "desc")),
        {"model": "llama-3.1-70b", **window_at(facts, 0.5, 60)},
        {"models": ["extra-model-a", "rerank-v3.5"], **sort("cost", "asc")},
        {"span_type": "custom:workflow_step"},
        {"span_types": ["system", "custom:guardrail"], **sort("tokens", "desc")},
        {"tag": "vip"},
        {"tags": ["beta", "regression"], **sort("score", "desc")},
        {"root_name_prefix": "extra"},
        {"root_name_prefix": ["Extra", "rag"], **window_at(facts, 0.7, 90)},
        window_at(facts, 0.1, 60),
        {"status": "error", **window_at(facts, 0.9, 240), **sort("duration", "asc")},
        {"span_latency_ms": {"min": sdq[20] * 0.8}},
        {"trace_latency_ms": {"min": dq[18], "max": dq[19]}, **sort("duration", "desc")},
        {"span_cost_usd": {"min": 1.0}},
        {"trace_cost_usd": {"max": cq[1]}, **sort("cost", "desc")},
        {"trace_cost_usd": {"min": 0.3, "max": 0.3}},
        {"scores": [{"name": "quality", "scope": "span", "min": 0.9}]},
        {"scores": [{"name": "user_feedback", "scope": "trace", "max": 0}, {"name": "helpfulness", "scope": "span"}],
         **window_at(facts, 0.2, 180)},
        {"scores": [{"name": "groundedness", "scope": "trace", "min": 0.9},
                    {"name": "relevance", "scope": "span", "max": 0.95}], **sort("score", "asc", "relevance")},
        {"text_query": T(0), **window_at(facts, 0.4, 60)},
        {"text_query": T(2), **sort("cost", "desc")},
        {"text_query": T(3), **sort("errors", "asc")},
        {"text_query": T(4), **sort("date", "asc")},
        {"text_query": T(6)},
        {"text_query": T(7), **window_at(facts, 0.6, 120)},
        {"text_query": T(11), "status": "error"},
        {"text_query": T(12), **window_at(facts, 0.05, 60), **sort("tokens", "asc")},
        {"text_query": T(13)},
        {"text_query": T(16), "model": "gpt-4o", **window_at(facts, 0.8, 30)},
        {"filter": F(0), **window_at(facts, 0.15, 60)},
        {"filter": F(2), **sort("errors", "desc")},
        {"filter": F(4), **sort("duration", "desc")},
        {"filter": F(5), **sort("score", "desc")},
        {"filter": F(6)},
        {"filter": F(7), **sort("cost", "asc")},
        {"filter": F(9), **window_at(facts, 0.35, 30)},
        {"filter": F(10), **window_at(facts, 0.55, 45), **sort("tokens", "desc")},
        {"filter": F(13), "status": "timeout"},
        {"filter": F(16), **sort("date", "asc")},
        {"filter": F(18), "tag": "support", **window_at(facts, 0.25, 120)},
        {"text_query": T(5), "filter": F(12), "models": ["extra-model-a", "gpt-4o"]},
        {"text_query": T(1), "filter": F(1), "status": "error", "span_types": ["tool"], **sort("duration", "asc")},
        {"trace_latency_ms": {"min": dq[5]}, "trace_cost_usd": {"min": cq[10]}, "span_cost_usd": {"max": scq[2]},
         **window_at(facts, 0.45, 60), **sort("score", "desc", "user_feedback")},
        {"text_query": T(18)},
        {"time_start": "2001-01-01T00:00:00Z", "time_end": "2001-01-02T00:00:00Z"},
        {"status": "error", "span_latency_ms": {"max": sdq[0]}, "root_name_prefix": "coding", **sort("cost", "desc")},
    ]
    return queries


def weighted(rng, counts):
    """One or two values, picked in proportion to how many traces have them."""
    names = sorted(counts)
    return sorted(set(rng.choices(names, weights=[counts[name] for name in names], k=rng.randrange(1, 3))))


def random_query(rng, facts):
    """One seeded random search for check b."""
    request = {}
    if rng.random() < 0.7:
        request.update(window_at(facts, rng.uniform(-0.05, 1.0), rng.choice([5, 30, 120, 120, 360, 1440])))
    if rng.random() < 0.25:
        request["models"] = weighted(rng, facts["counts"]["models"])
    if rng.random() < 0.25:
        request["status"] = rng.sample(["ok", "error", "timeout"], rng.randrange(1, 3))
    if rng.random() < 0.2:
        request["span_types"] = weighted(rng, facts["counts"]["span_types"])
    if rng.random() < 0.2:
        request["tags"] = weighted(rng, facts["counts"]["tags"])
    if rng.random() < 0.1:
        request["root_name_prefix"] = rng.choice(facts["root_names"])[:rng.randrange(1, 6)]
    for key, quantiles in (("span_latency_ms", "span_duration_q"), ("trace_latency_ms", "duration_q"),
                           ("span_cost_usd", "span_cost_q"), ("trace_cost_usd", "cost_q")):
        if rng.random() < 0.1:
            low, high = sorted(rng.sample(range(21), 2))
            bounds = {"min": facts[quantiles][low], "max": facts[quantiles][high]}
            if rng.random() < 0.3:
                bounds.pop(rng.choice(["min", "max"]))
            request[key] = bounds
    if rng.random() < 0.1:
        entry = {"name": weighted(rng, facts["counts"]["score_names"])[0], "scope": rng.choice(["span", "trace"])}
        entry[rng.choice(["min", "max"])] = rng.choice([0, 0.5, 0.8, 0.9, 1])
        request["scores"] = [entry]
    if rng.random() < 0.12:
        request["text_query"] = rng.choice(TEXT_QUERIES)[0]
    if rng.random() < 0.12:
        request["filter"] = rng.choice(CUSTOM_FILTERS)
    by = rng.choice(["date", "duration", "cost", "tokens", "score"])
    sort = {"by": by, "order": rng.choice(["asc", "desc"])}
    if by == "score" and rng.random() < 0.5:
        sort["score_name"] = rng.choice(facts["score_names"])
    request["sort"] = sort
    return request


def latency_queries(facts, rng):
    """At least 100 first-page searches: none, each filter kind, text, custom, each sort."""
    queries = [{}]
    for by in ("date", "duration", "cost", "tokens", "errors", "score"):
        for order in ("desc", "asc"):
            queries.append({"sort": {"by": by, "order": order}})
    for status in ("error", "timeout", ["ok", "error"]):
        queries.append({"status": status})
    for model in facts["models"]:
        queries.append({"model": model})
    for kind in facts["span_types"]:
        queries.append({"span_type": kind})
    for tag in facts["tags"]:
        queries.append({"tag": tag})
    for share in (0.0, 0.2, 0.5, 0.8, 0.99):
        queries.append(window_at(facts, share, 60))
        queries.append(dict(window_at(facts, share, 600), sort={"by": "cost", "order": "desc"}))
    for name in facts["root_names"][:6]:
        queries.append({"root_name_prefix": name[:4]})
    dq, cq = facts["duration_q"], facts["cost_q"]
    queries += [{"trace_latency_ms": {"min": dq[19]}}, {"trace_latency_ms": {"max": dq[1]}},
                {"span_latency_ms": {"min": facts["span_duration_q"][19]}}, {"span_cost_usd": {"min": facts["span_cost_q"][19]}},
                {"trace_cost_usd": {"min": cq[18]}}, {"trace_cost_usd": {"max": cq[2]}, "sort": {"by": "tokens", "order": "asc"}}]
    for name in facts["score_names"]:
        queries.append({"scores": [{"name": name, "scope": "trace", "min": 0.9}], "sort": {"by": "score", "order": "desc", "score_name": name}})
    for text, _ in TEXT_QUERIES:
        queries.append({"text_query": text})
    for node in CUSTOM_FILTERS:
        queries.append({"filter": node})
    while len(queries) < 120:
        queries.append(random_query(rng, facts))
    return queries


# ---------------------------------------------------------------- searching and comparing

SEARCH = "/v1/traces/search"


def search_pages(client, request, limit, max_rows=None):
    """Pages through the results with the cursor. Returns (rows, responses, error)."""
    body = dict(request, tenant_id=TENANT, namespace=NAMESPACE, limit=limit)
    rows, responses = [], []
    for _ in range(MAX_PAGES):
        status, response = client.call("POST", SEARCH, body)
        if status != 200 or not isinstance(response, dict):
            return rows, responses, f"HTTP {status}: {str(response)[:300]}"
        responses.append(response)
        rows.extend(response.get("traces", []))
        cursor = response.get("next_cursor")
        if cursor is None or (max_rows is not None and len(rows) >= max_rows):
            return rows, responses, None
        body["cursor"] = cursor
    return rows, responses, f"more than {MAX_PAGES} pages"


def page_limit(count):
    if count <= 100:
        return 7
    if count <= 2000:
        return 50
    return MAX_LIMIT


def compare_search(client, infos, request, limit=None, fields=True, rows_when_capped=2 * MAX_LIMIT):
    """Runs one search through every page (or the first rows_when_capped rows when the oracle
    has more than 10,000) and returns (problems, stats)."""
    expected = oracle_search(infos, request)
    count = len(expected)
    capped = count > TOTAL_CAP
    limit = limit or page_limit(count)
    rows, responses, error = search_pages(client, request, limit, rows_when_capped if capped else None)
    problems = [error] if error else []
    stats = {"count": count, "pages": len(responses), "pruned": None}
    if not responses:
        return problems, stats
    first = responses[0]
    stats.update(pruned=first.get("segments_pruned"), examined=first.get("segments_examined"),
                 segments=first.get("segments_total"), hot=first.get("hot_traces"))
    want_total = min(count, TOTAL_CAP)
    for number, response in enumerate(responses):
        if response.get("total") != want_total or response.get("total_capped") != capped:
            problems.append(f"page {number + 1}: total {response.get('total')} capped {response.get('total_capped')}, "
                            f"want {want_total} capped {capped} (oracle count {count})")
            break
    got_ids = [row.get("trace_id") for row in rows]
    want = expected if not capped else expected[:len(rows)]
    if capped and len(rows) < min(rows_when_capped, count):
        problems.append(f"only {len(rows)} rows came back before the cursor ended; want at least {rows_when_capped}")
    if len(set(got_ids)) != len(got_ids):
        problems.append("a trace id repeats across pages")
    if got_ids != [info.trace_id for info in want]:
        problems.append(describe_order(got_ids, [info.trace_id for info in want]))
    if not capped and not error and responses[-1].get("next_cursor") is not None:
        problems.append("the last page has a next_cursor")
    for number, response in enumerate(responses[:-1]):
        if not response.get("traces"):
            problems.append(f"page {number + 1} is empty but has a next_cursor")
            break
    if fields:
        by_id = {info.trace_id: info for info in want}
        bad = 0
        for row in rows:
            info = by_id.get(row.get("trace_id"))
            if info is None:
                continue
            row_problems = compare_row(row, info)
            if row_problems:
                bad += 1
                if bad <= 2:
                    problems.append(f"row {row.get('trace_id')}: " + "; ".join(row_problems[:4]))
        if bad:
            problems.append(f"{bad} of {len(rows)} rows have wrong fields")
    return problems, stats


def describe_order(got, want):
    got_set, want_set = set(got), set(want)
    missing = [t for t in want if t not in got_set]
    extra = [t for t in got if t not in want_set]
    first = next((i for i, (a, b) in enumerate(zip(got, want)) if a != b), min(len(got), len(want)))
    return (f"ids differ: got {len(got)}, want {len(want)}; missing {len(missing)} {missing[:3]}, "
            f"unexpected {len(extra)} {extra[:3]}; first difference at row {first}: "
            f"got {got[first:first + 2]}, want {want[first:first + 2]}")


def report(name, failures, total, extra=""):
    status = "PASS" if not failures else "FAIL"
    log(f"{status} {name}: {total - len(failures)} of {total} correct{extra}")
    for label, problems in failures[:SHOW_MISMATCHES]:
        log(f"  - {label}")
        for problem in problems[:4]:
            log(f"      {problem}")
    return not failures


# ---------------------------------------------------------------- the checks


MUST_REFUSE = [
    ("limit 0", {"limit": 0}),
    ("limit 1001", {"limit": 1001}),
    ("an unknown field", {"no_such_field": 1}),
    ("a payload path in the filter", {"filter": pred("any", "input.messages", "exists")}),
    ("an unbalanced text query", {"text_query": "(refund"}),
    ("an unknown sort", {"sort": {"by": "colour", "order": "desc"}}),
    ("a cursor that is not one", {"cursor": "not-a-cursor"}),
    ("a range with min above max", {"trace_latency_ms": {"min": 10, "max": 1}}),
    ("an empty list", {"models": []}),
    ("time_start after time_end", {"time_start": "2026-11-02T00:00:00Z", "time_end": "2026-11-01T00:00:00Z"}),
]


def check_refusals(client):
    """Requests the contract says must get 400, including a cursor reused with other filters."""
    failures = []
    cases = list(MUST_REFUSE)
    status, page = client.call("POST", SEARCH, {"tenant_id": TENANT, "namespace": NAMESPACE, "status": "error", "limit": 5})
    if status == 200 and isinstance(page, dict) and page.get("next_cursor"):
        cases.append(("a cursor with different filters", {"status": "timeout", "cursor": page["next_cursor"]}))
        cases.append(("a cursor with a different sort", {"status": "error", "cursor": page["next_cursor"],
                                                          "sort": {"by": "cost", "order": "asc"}}))
    else:
        failures.append(("cursor refusal", [f"could not get a cursor: HTTP {status}"]))
    for label, request in cases:
        body = dict({"tenant_id": TENANT, "namespace": NAMESPACE, "limit": 10}, **request)
        status, response = client.call("POST", SEARCH, body)
        if status != 400:
            failures.append((f"{label}: {json.dumps(request)[:200]}", [f"HTTP {status}, want 400: {str(response)[:200]}"]))
    return failures, len(cases)


def check_fixed(client, infos, facts, summary):
    queries = fixed_queries(facts)
    failures = []
    empty = 0
    for number, request in enumerate(queries):
        problems, stats = compare_search(client, infos, request)
        empty += stats["count"] == 0
        body = dict(request, tenant_id=TENANT, namespace=NAMESPACE, limit=page_limit(stats["count"]))
        replies = [client.call("POST", SEARCH, body)[1] for _ in range(2)]
        if all(isinstance(r, dict) for r in replies) and replies[0].get("next_cursor") != replies[1].get("next_cursor"):
            problems.append("the same request gave two different next_cursor values")
        if problems:
            failures.append((f"query {number + 1} {json.dumps(request)[:300]} (oracle count {stats['count']})", problems))
    refused, refusal_cases = check_refusals(client)
    summary["a. fixed searches"] = (f"{len(queries)} queries, {len(queries) - len(failures)} correct, {empty} with no "
                                    f"results; {refusal_cases - len(refused)} of {refusal_cases} bad requests refused with 400")
    searches_ok = report("a. 50 searches, every page and every field", failures, len(queries))
    return report("a. bad requests refused with 400", refused, refusal_cases) and searches_ok


def check_random(client, infos, facts, summary, count):
    rng = random.Random(20261123)
    failures, pruned_queries, pruned_total, capped = [], 0, 0, 0
    for number in range(count):
        request = random_query(rng, facts)
        problems, stats = compare_search(client, infos, request, limit=MAX_LIMIT, rows_when_capped=MAX_LIMIT)
        if stats.get("pruned"):
            pruned_queries += 1
            pruned_total += stats["pruned"]
        capped += stats["count"] > TOTAL_CAP
        if problems:
            failures.append((f"random query {number + 1} {json.dumps(request)[:300]} (oracle count {stats['count']})", problems))
    extra = (f"; {pruned_queries} queries pruned at least one segment ({pruned_total} segments pruned in all); "
             f"{capped} had more than 10,000 results (first 1,000 rows compared)")
    summary["b. random searches"] = f"{count} queries, {count - len(failures)} correct" + extra
    return report(f"b. {count} random searches (no wrong pruning)", failures, count, extra)


SCROLL_ROWS = 10_000
SCROLL_LIMIT = 100
OLD_TRACE_SPANS = 200
COMPACT_EVERY = 8
INGEST_PAUSE_SECONDS = 0.2
LATENCY_ROUNDS = 3
FIRST_PAGE = 50
FIRST_SEARCH_PATIENCE_SECONDS = 600


def check_scroll(client, port, infos, work, summary):
    request = {"sort": {"by": "date", "order": "desc"}}
    expected = [info.trace_id for info in oracle_search(infos, request)[:SCROLL_ROWS]]
    expected_set = set(expected)
    by_id = {info.trace_id: info for info in infos if info.trace_id in expected_set}
    rng = random.Random(7)
    old = []
    for trace_id in rng.sample(expected, min(OLD_TRACE_SPANS, len(expected))):
        info = by_id[trace_id]
        start = info.start + NS_PER_SECOND  # after the trace's start, so its date cannot move
        old.append(make_span(trace_id, "scroll-late", info.root["span_id"], "tool", "scroll-late-tool", start,
                             start + 5 * NS_PER_MS, status="error", error="arrived during the scroll"))
    old_file = work / "prepared" / "scroll-old-traces.json"
    write_spans(old_file, old)
    # Newest traces first, so that new traces land inside the range being scrolled (behind and
    # ahead of the cursor) while the scroll runs.
    files = sorted((work / "corpus" / "scroll").glob("batch-*.json"), reverse=True)
    files.insert(1, old_file)
    state = {"posted": 0, "compactions": 0, "running": True, "error": None}

    def ingest_loop():
        writer = Client(port)
        try:
            for number, file in enumerate(files):
                writer.post_file("/v1/spans", file)
                state["posted"] += 1
                if number % COMPACT_EVERY == COMPACT_EVERY - 1:
                    writer.ok("POST", "/v1/compact", {})
                    state["compactions"] += 1
                time.sleep(INGEST_PAUSE_SECONDS)
        except Exception as error:  # reported as a failure below
            state["error"] = error
        state["running"] = False

    thread = threading.Thread(target=ingest_loop)
    thread.start()
    while state["posted"] == 0 and state["running"]:
        time.sleep(0.01)
    body = dict(request, tenant_id=TENANT, namespace=NAMESPACE, limit=SCROLL_LIMIT)
    seen, pages, overlapped, problems = [], 0, 0, []
    posted_at_start = state["posted"]
    started = time.time()
    while pages < 3 * SCROLL_ROWS // SCROLL_LIMIT:
        status, response = client.call("POST", SEARCH, body)
        pages += 1
        overlapped += state["running"]
        if status != 200 or not isinstance(response, dict):
            problems.append(f"page {pages}: HTTP {status} {str(response)[:300]}")
            break
        seen.extend(row["trace_id"] for row in response["traces"])
        if sum(1 for t in seen if t in expected_set) >= len(expected) or response.get("next_cursor") is None:
            break
        body["cursor"] = response["next_cursor"]
    elapsed = time.time() - started
    posted_during = state["posted"] - posted_at_start
    thread.join()
    if state["error"]:
        problems.append(f"ingest during the scroll failed: {state['error']}")
    repeats = len(seen) - len(set(seen))
    if repeats:
        problems.append(f"{repeats} trace ids repeated")
    kept = [t for t in seen if t in expected_set]
    if kept != expected:
        problems.append(describe_order(kept, expected))
    new = len(seen) - len(kept)
    extra = (f"; {pages} pages in {elapsed:.1f} s, {overlapped} of them while ingesting; {posted_during} batch files "
             f"posted during the scroll ({len(files)} in all, incl. {len(old)} late spans for scrolled traces that "
             f"start after their trace so cannot move it), {state['compactions']} compactions; "
             f"{new} traces not in the oracle's snapshot appeared (allowed)")
    summary["c. scroll while ingesting"] = f"{len(kept)} of {len(expected)} ids in order, {repeats} repeats" + extra
    failures = [("scroll", problems)] if problems else []
    return report("c. scroll 10,000 results while ingesting", failures, 1, extra)


def wait_for_quiet(max_load, max_minutes=30):
    """Waits until the 1-minute load average is under max_load, so timings are not other work's."""
    deadline = time.time() + max_minutes * 60
    while max_load and os.getloadavg()[0] >= max_load and time.time() < deadline:
        log(f"  waiting for the machine to be quieter: load {os.getloadavg()[0]:.1f}")
        time.sleep(30)


def first_searches(client, server):
    """Times the first search, the first text search and the first custom-filter search after
    the server started: they build the caches the later searches use. A search answered with
    an error (503 while the hot store is still loading) is reported as such and retried every
    250 ms; then the time until the first successful answer is reported too."""
    parts, problems = [], []
    for label, request in (("first search", {}), ("first text search", {"text_query": TEXT_QUERIES[0][0]}),
                           ("first custom-filter search", {"filter": CUSTOM_FILTERS[7]})):
        body = dict(request, tenant_id=TENANT, namespace=NAMESPACE, limit=FIRST_PAGE)
        sent = time.perf_counter()
        status, _ = client.call("POST", SEARCH, body)
        elapsed = (time.perf_counter() - sent) * 1000
        if status == 200:
            parts.append(f"{label} {elapsed:.0f} ms")
            continue
        first_status = status
        while status != 200 and time.perf_counter() - sent < FIRST_SEARCH_PATIENCE_SECONDS:
            time.sleep(0.25)
            tried = time.perf_counter()
            status, _ = client.call("POST", SEARCH, body)
        last = (time.perf_counter() - tried) * 1000
        outcome = (f"first success {time.time() - server.ready_at:.1f} s after the server listened (that try took "
                   f"{last:.0f} ms)" if status == 200 else f"still HTTP {status} after {FIRST_SEARCH_PATIENCE_SECONDS} s")
        parts.append(f"{label} got HTTP {first_status} after {elapsed:.0f} ms, retried every 250 ms: {outcome}")
        problems.append(f"{label} after a start got HTTP {first_status}")
    text = f"after a start on the loaded data (listening after {server.start_seconds:.1f} s): " + "; ".join(parts)
    return text, problems


def check_latency(client, server, infos, facts, summary, ingest_facts, first):
    first, first_problems = first
    queries = latency_queries(facts, random.Random(99))
    load_before = os.getloadavg()[0]
    status, probe = client.call("POST", SEARCH, {"tenant_id": TENANT, "namespace": NAMESPACE, "limit": FIRST_PAGE})
    hot_traces = probe.get("hot_traces") if isinstance(probe, dict) else None
    timings, errors, slowest = [], [], []
    for _ in range(LATENCY_ROUNDS):
        for request in queries:
            body = dict(request, tenant_id=TENANT, namespace=NAMESPACE, limit=FIRST_PAGE)
            started = time.perf_counter()
            status, response = client.call("POST", SEARCH, body)
            elapsed = (time.perf_counter() - started) * 1000
            timings.append(elapsed)
            slowest.append((elapsed, json.dumps(request)[:160]))
            if status != 200:
                errors.append(f"HTTP {status} for {json.dumps(request)[:200]}: {str(response)[:200]}")
    p50, p95, worst = percentile(timings, 0.5), percentile(timings, 0.95), max(timings)
    rss, peak = server.rss_mb()
    slowest.sort(reverse=True)
    load = f"load average {load_before:.1f} before, {os.getloadavg()[0]:.1f} after"
    extra = (f"; {len(queries)} queries x {LATENCY_ROUNDS} rounds, p50 {p50:.1f} ms, p95 {p95:.1f} ms, max {worst:.1f} ms "
             f"({load}); {first}; "
             f"hot traces {hot_traces}, hot spans posted after the last compaction {ingest_facts.get('hot_spans_posted')}; "
             f"server RSS {rss:.0f} MB (peak {peak:.0f} MB)")
    summary["d. first-page latency"] = extra[2:]
    for elapsed, text in slowest[:3]:
        log(f"  slow: {elapsed:.0f} ms {text}")
    problems = errors[:5]
    if p95 >= P95_TARGET_MS:
        problems.append(f"p95 {p95:.1f} ms is not under {P95_TARGET_MS:.0f} ms")
    if not hot_traces:
        problems.append("no hot traces were present (hot_traces is 0 or missing)")
    failures = [("latency", problems)] if problems else []
    starts_ok = report("d. first searches after a start answer 200", [("first searches", first_problems)] if first_problems else [], 1)
    return report("d. first page p95 under 300 ms with hot spans", failures, 1, extra) and starts_ok


# ---------------------------------------------------------------- hand-checked cases for the oracle itself


def self_test():
    """Checks the oracle's rules on small cases worked out by hand; no server needed."""
    t0 = parse_ns("2026-11-01T00:00:00Z")
    assert parse_ns("2026-11-01T01:00:00.5+01:00") == t0 + NS_PER_SECOND // 2
    assert parse_ns(format_ns(t0 + 123456789)) == t0 + 123456789
    assert preview("é" * 300) == ("é" * 256, True)
    assert preview("x" + "é" * 300) == ("x" + "é" * 255, True)
    assert preview("x" * 512) == ("x" * 512, False)
    assert preview({"b": 1, "a": [1, "é", None]}) == ('{"a":[1,"é",null],"b":1}', False)
    assert preview(None) == (None, False)
    assert preview(42) == ("42", False)

    def s(span_id, parent, start_ms, end_ms=None, **fields):
        return make_span("t", span_id, parent, fields.pop("kind", "llm"), fields.pop("name", span_id),
                         t0 + start_ms * NS_PER_MS, None if end_ms is None else t0 + end_ms * NS_PER_MS, **fields)

    info = summarize("t", [s("b", None, 5, 10), s("a", None, 5, 7), s("c", "a", 1, 20, status="timeout")])
    assert info.root["span_id"] == "a" and info.start == t0 + NS_PER_MS and info.duration == 19.0
    assert info.status == "timeout" and info.tokens is None and info.cost is None and info.first_error is None
    info = summarize("t", [s("x", "ghost", 9, None), s("y", "x", 1, 4), s("z", "ghost2", 3, 5, status="error")])
    assert info.root["span_id"] == "z" and info.root["status"] == "error" and info.root["duration_ms"] == 2.0
    assert info.first_error == {"span_id": "z", "name": "z", "message": None}
    info = summarize("t", [s("p", "q", 2, None), s("q", "p", 2, None, error="soft", kind={"custom": "gate"})])
    assert info.root["span_id"] == "p" and info.end is None and info.duration is None
    assert info.first_error == {"span_id": "q", "name": "q", "message": "soft"} and info.error_count == 0
    assert info.span_types == ["custom:gate", "llm"]
    info = summarize("t", [s("a", None, 0, 1, cost_usd=0.1, tokens={"prompt": 1, "completion": 1, "total": 2},
                             scores=[{"name": "q", "value": 0.2}, {"name": "q", "value": 0.7}]),
                           s("b", "a", 0, 1, cost_usd=0.2, scores=[{"name": "r", "value": 0.1}])])
    assert info.cost == 0.1 + 0.2 and info.tokens == 2 and info.score_all == 0.7
    assert info.scores == [{"name": "q", "min": 0.2, "max": 0.7, "count": 2}, {"name": "r", "min": 0.1, "max": 0.1, "count": 1}]

    fields = span_fields({"name": "Quantum-Leap", "input": {"b": "日本数据", "a": "x " + "a" * 45 + " kb"},
                          "output": None, "error": "Cache miss"})
    assert text_node(("phrase", ["quantum", "leap"]), fields)
    assert not text_node(("term", "数据"), fields)
    assert text_node(("phrase", ["cache", "miss"]), fields)
    assert not text_node(("phrase", ["leap", "x"]), fields)  # different fields
    assert text_node(("and", [("term", "kb"), ("not", ("term", "refund"))]), fields)
    assert not text_node(("term", "a" * 45), fields)

    span = {"attributes": {"r": "eu-west-1", "n": 3, "f": 0.5, "b": True, "l": ["red", "blue"]}}
    check = lambda op, path, value=None: filter_matches(pred("any", path, op, value), [span], span, {})
    assert check("eq", "attributes.n", 3.0) and not check("eq", "attributes.b", 1) and check("eq", "attributes.b", True)
    assert check("ne", "attributes.r", "us") and not check("ne", "attributes.missing", "us")
    assert check("lt", "attributes.f", 1) and not check("gt", "attributes.r", 1)
    assert check("contains", "attributes.r", "west") and not check("contains", "attributes.r", "West")
    assert check("contains", "attributes.l", "red") and not check("contains", "attributes.l", "re")
    assert check("contains_all", "attributes.l", ["red", "blue"]) and not check("contains_all", "attributes.l", ["red", "x"])
    assert check("exists", "attributes.l") and check("in", "attributes.r", ["x", "eu-west-1"])
    assert filter_matches({"not": pred("any", "attributes.r", "eq", "x")}, [span], span, {})
    empty = {"attributes": {"a": [], "b": [None], "c": {}, "d": None, "e": [None, 1]}}
    on_empty = lambda op, path, value=None: filter_matches(pred("any", path, op, value), [empty], empty, {})
    assert not any(on_empty("exists", "attributes." + key) for key in "abcd") and on_empty("exists", "attributes.e")
    assert not on_empty("ne", "attributes.a", "x") and not on_empty("ne", "attributes.d", "x")

    a, b, c = TraceInfo(), TraceInfo(), TraceInfo()
    for info, trace_id, cost in ((a, "a", 1.0), (b, "b", None), (c, "c", 1.0)):
        info.trace_id, info.cost = trace_id, cost
        info.status, info.models, info.span_types, info.tags = "ok", [], [], []
    order = lambda direction: [i.trace_id for i in oracle_search([c, b, a], {"sort": {"by": "cost", "order": direction}})]
    assert order("desc") == ["a", "c", "b"] and order("asc") == ["a", "c", "b"]
    log("self-test: PASS")
    return True


def save_loaded(server, loaded):
    """Copies the data directory with the server stopped (a consistent copy), then restarts it."""
    server.stop()
    if loaded.exists():
        shutil.rmtree(loaded)
    shutil.copytree(server.data_dir, loaded)
    server.start(wipe=False)
    server.watch_memory(server.memory_limit)


# ---------------------------------------------------------------- main


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--server", type=Path, help="release tracelake-server binary")
    parser.add_argument("--gen", type=Path, help="release tracelake-gen binary")
    parser.add_argument("--work", type=Path, help="directory for the corpus, oracle and server data")
    parser.add_argument("--self-test", action="store_true", help="only check the oracle on hand-worked cases")
    parser.add_argument("--prepare-only", action="store_true", help="generate the corpus and build the oracle, then stop")
    parser.add_argument("--traces", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--port", type=int, default=18340)
    parser.add_argument("--random", type=int, default=200, help="number of random searches in check b")
    parser.add_argument("--checks", default="a,b,c,d", help="which checks to run, e.g. a,b")
    parser.add_argument("--fresh", action="store_true", help="regenerate the corpus and rebuild the oracle")
    parser.add_argument("--reuse-data", action="store_true",
                        help="skip loading: start from the copy of the loaded data saved by an earlier run")
    parser.add_argument("--max-load", type=float, default=4.0,
                        help="before check d, wait (up to 30 min) for the 1-minute load average to drop below this")
    parser.add_argument("--max-server-rss-mb", type=int, default=3000,
                        help="stop the server (and fail) if its RSS goes above this; 0 = no limit")
    return parser.parse_args()


def main():
    args = parse_args()
    if args.self_test:
        return 0 if self_test() else 1
    if not (args.server and args.gen and args.work):
        sys.exit("--server, --gen and --work are required")
    args.gen, args.server = args.gen.resolve(), args.server.resolve()
    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    import fcntl
    lock = open(work / ".search-check.lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        sys.exit(f"another search-check run is using {work}")
    checks = set(args.checks.split(","))
    timings, summary = {}, {}
    started = time.time()
    generate(args, work)
    timings["generate corpus"] = time.time() - started
    started = time.time()
    prepared = prepare(args, work)
    timings["prepare late/updates/extras"] = time.time() - started
    if args.prepare_only:
        global _OVERRIDES
        _OVERRIDES = prepared["overrides"]
        import multiprocessing
        with multiprocessing.get_context("fork").Pool(ORACLE_WORKERS) as pool:
            started = time.time()
            infos = build_oracle(args, work, prepared, pool)
        log(f"oracle: {len(infos)} traces, {sum(i.span_count for i in infos)} spans in {time.time() - started:.0f} s; "
            f"{own_memory()}")
        return 0
    server = Server(args.server, work / "data", args.port, work / "server.log")
    _OVERRIDES = prepared["overrides"]
    import multiprocessing
    pool = multiprocessing.get_context("fork").Pool(ORACLE_WORKERS)  # forked before any thread starts
    loaded, facts_file = work / "data-loaded", work / "data-loaded.json"
    if args.reuse_data:
        if not facts_file.exists():
            sys.exit(f"--reuse-data: no saved copy in {loaded}; run once without it")
        if server.data_dir.exists():
            shutil.rmtree(server.data_dir)
        shutil.copytree(loaded, server.data_dir)
    server.start(wipe=not args.reuse_data)
    server.watch_memory(args.max_server_rss_mb)
    ok = True
    try:
        ingest_facts, ingest_error = {}, []
        def load():
            try:
                ingest_facts.update(ingest(args.port, work, timings, lambda text: log(
                    f"  load: {text}; server RSS {server.rss_mb()[0]:.0f} MB")))
            except Exception as error:  # re-raised in the main thread
                ingest_error.append(error)
        loader = threading.Thread(target=load)
        load_started = time.time()
        if args.reuse_data:
            ingest_facts.update(json.loads(facts_file.read_text()))
        else:
            loader.start()
        infos = build_oracle(args, work, prepared, pool)
        pool.close()
        timings["oracle"] = time.time() - load_started
        if not args.reuse_data:
            loader.join()
            timings["load and compact"] = time.time() - load_started
        if ingest_error:
            raise ingest_error[0]
        ingest_rss = server.rss_mb()
        if not args.reuse_data:
            started = time.time()
            save_loaded(server, loaded)  # check c changes the data; later runs can start from this copy
            facts_file.write_text(json.dumps(ingest_facts))
            timings["save a copy of the loaded data"] = time.time() - started
        client = Client(args.port)
        first = first_searches(client, server)  # the server was just (re)started on the loaded data
        log("  " + first[0])
        facts = gather_facts(infos, prepared["window"])
        span_total = sum(info.span_count for info in infos)
        probe = client.ok("POST", SEARCH, {"tenant_id": TENANT, "namespace": NAMESPACE, "limit": 1})
        probe = probe if isinstance(probe, dict) else {}
        rss, peak = server.rss_mb()
        log(f"corpus: {len(infos)} traces, {span_total} spans in the oracle; segments {probe.get('segments_total')} "
            f"(first pass {ingest_facts['segments_first']}, second {ingest_facts['segments_second']}); "
            f"hot spans posted after the last compaction {ingest_facts['hot_spans_posted']}, hot traces "
            f"{probe.get('hot_traces')}; server RSS {rss:.0f} MB (peak {peak:.0f} MB)")
        for name, seconds in timings.items():
            log(f"  {name}: {seconds:.1f} s")
        steps = [("a", lambda: check_fixed(client, infos, facts, summary)),
                 ("b", lambda: check_random(client, infos, facts, summary, args.random)),
                 ("d", lambda: wait_for_quiet(args.max_load) or check_latency(client, server, infos, facts, summary, ingest_facts, first)),
                 ("c", lambda: check_scroll(client, args.port, infos, work, summary))]
        for name, step in steps:
            if name in checks:
                started = time.time()
                ok &= step()
                timings[f"check {name}"] = time.time() - started
        rss, peak = server.rss_mb()
        log("")
        log("SUMMARY")
        log(f"  corpus: {len(infos)} traces ({args.traces} generated + twins + extras + hot corpus, minus "
            f"{DELETED_TRACES} deleted), {span_total} spans; {probe.get('segments_total')} segments; "
            f"{ingest_facts['hot_spans_posted']} hot spans")
        for name, text in summary.items():
            log(f"  {name}: {text}")
        when = "after starting on the saved copy" if args.reuse_data else "after ingest and compaction"
        log(f"  server RSS {when} {ingest_rss[0]:.0f} MB (peak so far {ingest_rss[1]:.0f} MB); "
            f"at the end {rss:.0f} MB (peak since it was started for the checks {peak:.0f} MB); {own_memory()}")
        log("  timings: " + ", ".join(f"{name} {seconds:.0f} s" for name, seconds in timings.items()))
        log("PASS" if ok else "FAIL")
    finally:
        pool.terminate()
        server.stop()
        if server.killed_for_memory:
            log(f"FAIL: the server was stopped at {server.killed_for_memory:.0f} MB RSS")
            ok = False
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

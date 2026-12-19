#!/usr/bin/env python3
"""Load Evaris Inspect eval logs into TraceLake as eval rows and browseable traces.

For every extracted Evaris eval run (header.json + samples/*.json under
tests/integration/.logs/eval_extracts), `.eval` archive passed with `--eval`,
and the TraceLake inspect-ai example, this script creates one TraceLake
namespace per eval run, posts the log to POST /v1/evals (table
inspect_ai_samples), and derives one trace per sample from the Inspect events so
the viewer can browse, search, and compare the runs.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

TENANT = "evaris"
EVAL_TABLE = "inspect_ai_samples"
ZIP_ZSTD = 93
DEFAULT_EXTRACTS = (
    Path(__file__).resolve().parents[3]
    / "evaris"
    / "tests/integration/.logs/eval_extracts"
)
DEFAULT_EXAMPLE = Path(__file__).resolve().parents[1] / "inspect-ai-evals/evals.json"

SPAN_TYPES = {
    "init": "system",
    "solvers": "chain",
    "solver": "agent",
    "scorers": "chain",
    "scorer": "eval",
    "generate": "llm",
    "model": "llm",
    "tool": "tool",
    "retrieval": "retriever",
}


def post_json(
    server: str, path: str, body: dict[str, Any], token: str | None = None
) -> Any:
    data = json.dumps(body).encode()
    headers = {"content-type": "application/json"}
    if token:
        headers["authorization"] = f"Bearer {token}"
    request = urllib.request.Request(
        f"{server.rstrip('/')}{path}",
        data=data,
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return json.loads(response.read() or b"null")
    except urllib.error.HTTPError as error:
        detail = error.read().decode(errors="replace")
        raise RuntimeError(f"POST {path} failed: {error.code} {detail}") from error


def parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def format_time(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def slug(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "-", value).strip("-")
    return cleaned or "run"


def decompress_zstd(data: bytes, label: str) -> bytes:
    try:
        from compression import zstd as stdlib_zstd  # type: ignore
    except ImportError:
        stdlib_zstd = None
    if stdlib_zstd is not None:
        return stdlib_zstd.decompress(data)
    try:
        import zstandard  # type: ignore
    except ImportError:
        zstandard = None
    if zstandard is not None:
        return zstandard.ZstdDecompressor().decompress(data)
    executable = shutil.which("zstd")
    if not executable:
        raise RuntimeError(
            f"{label} is zstd compressed; install the `zstd` command or the "
            "Python `zstandard` package"
        )
    result = subprocess.run(
        [executable, "--decompress", "--stdout"],
        input=data,
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        detail = result.stderr.decode(errors="replace").strip()
        raise ValueError(f"{label}: zstd failed: {detail}") from None
    return result.stdout


def read_zip_entry(archive: Path, zf: zipfile.ZipFile, info: zipfile.ZipInfo) -> bytes:
    if info.compress_type != ZIP_ZSTD:
        return zf.read(info)
    with archive.open("rb") as handle:
        handle.seek(info.header_offset)
        local = handle.read(30)
        if len(local) != 30 or local[:4] != b"PK\x03\x04":
            raise ValueError(f"{archive}: invalid local header for {info.filename}")
        name_len, extra_len = struct.unpack_from("<HH", local, 26)
        handle.seek(info.header_offset + 30 + name_len + extra_len)
        compressed = handle.read(info.compress_size)
    if len(compressed) != info.compress_size:
        raise ValueError(f"{archive}: truncated entry {info.filename}")
    return decompress_zstd(compressed, f"{archive}:{info.filename}")


def load_eval_archive(path: Path) -> tuple[str, str, dict[str, Any], str | None]:
    with zipfile.ZipFile(path) as zf:
        header = json.loads(read_zip_entry(path, zf, zf.getinfo("header.json")))
        sample_infos = sorted(
            (
                info
                for info in zf.infolist()
                if info.filename.startswith("samples/")
                and info.filename.endswith(".json")
            ),
            key=lambda info: info.filename,
        )
        samples = []
        for info in sample_infos:
            sample = json.loads(read_zip_entry(path, zf, info))
            sample.setdefault("started_at", None)
            samples.append(sample)
    header["samples"] = samples
    spec = header.get("eval", {})
    created = spec.get("created") or (header.get("stats") or {}).get("started_at")
    return path.name, "evaris", header, created


def namespace_for(task: str, created: str | None, eval_id: str) -> str:
    created_time = parse_time(created)
    stamp = created_time.strftime("%m-%d-%H%M") if created_time else slug(eval_id)
    short_task = "-".join(slug(task.replace("_", "-")).split("-")[:2])
    return f"{short_task}-{stamp}"


def split_model(raw: str | None) -> tuple[str | None, str | None]:
    if not raw:
        return None, None
    parts = raw.split("/")
    return (parts[-2] if len(parts) >= 2 else None), parts[-1]


def score_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        mapping = {
            "C": 1.0,
            "correct": 1.0,
            "P": 0.5,
            "partial": 0.5,
            "I": 0.0,
            "incorrect": 0.0,
        }
        if value in mapping:
            return mapping[value]
        try:
            return float(value)
        except ValueError:
            return None
    return None


def error_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        message = value.get("message")
        if isinstance(message, str) and message:
            return message
        return json.dumps(value, sort_keys=True)
    return str(value)


def trace_id_for(sample: dict[str, Any], eval_id: str | None = None) -> str:
    metadata = sample.get("metadata")
    if isinstance(metadata, dict):
        existing = metadata.get("trace_id")
        if isinstance(existing, str) and existing and not any(c in existing for c in "/\\.\x00"):
            return existing
    sample_id = slug(str(sample.get("id", "sample")))
    epoch = sample.get("epoch", 1)
    run = slug(str(eval_id)) if eval_id else "run"
    return f"sample-{run}-{sample_id}-epoch-{epoch}"


def eval_log_body(
    log: dict[str, Any], source: str, created_fallback: str | None
) -> dict[str, Any]:
    spec = log.get("eval", {}) if isinstance(log.get("eval"), dict) else {}
    status = log.get("status") or spec.get("status")
    eval_spec = {
        key: spec.get(key)
        for key in ("eval_id", "task", "task_display_name", "model", "created")
        if spec.get(key) is not None
    }
    if status is not None:
        eval_spec["status"] = status
    if "created" not in eval_spec and created_fallback:
        eval_spec["created"] = created_fallback

    samples = []
    for sample in log.get("samples", []) or []:
        metadata = dict(sample.get("metadata") or {})
        metadata["trace_id"] = trace_id_for(sample, spec.get("eval_id"))
        if source:
            metadata.setdefault("evaris_source", source)
        scores = {}
        for name, score in (sample.get("scores") or {}).items():
            if not isinstance(score, dict):
                continue
            entry = {"value": score.get("value")}
            if score.get("answer") is not None:
                entry["answer"] = score.get("answer")
            if score.get("explanation") is not None:
                entry["explanation"] = score.get("explanation")
            scores[name] = entry
        usage = {}
        for model, counts in (sample.get("model_usage") or {}).items():
            if not isinstance(counts, dict):
                continue
            usage[model] = {
                "input_tokens": int(counts.get("input_tokens") or 0),
                "output_tokens": int(counts.get("output_tokens") or 0),
                "total_tokens": int(counts.get("total_tokens") or 0),
            }
        samples.append(
            {
                "id": sample.get("id"),
                "epoch": sample.get("epoch", 1),
                "input": sample.get("input"),
                "target": sample.get("target"),
                "output": sample.get("output"),
                "scores": scores,
                "metadata": metadata,
                "model_usage": usage,
                "total_time": sample.get("total_time"),
                "completed_at": sample.get("completed_at"),
                "error": error_text(sample.get("error")),
            }
        )
    return {"eval": eval_spec, "samples": samples}


def root_times(
    sample: dict[str, Any], log: dict[str, Any], created_fallback: str | None
) -> tuple[datetime, datetime]:
    start = parse_time(sample.get("started_at"))
    end = parse_time(sample.get("completed_at"))
    total_time = sample.get("total_time")
    if start is None:
        start = parse_time(log.get("eval", {}).get("created")) or parse_time(
            created_fallback
        )
    if start is None:
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    if end is None:
        if isinstance(total_time, (int, float)) and total_time >= 0:
            end = start + timedelta(seconds=float(total_time))
        else:
            end = start + timedelta(milliseconds=1)
    if end < start:
        end = start
    return start, end


def tokens_from_usage(usage: Any) -> dict[str, int] | None:
    if not isinstance(usage, dict):
        return None
    prompt = int(usage.get("input_tokens") or 0)
    completion = int(usage.get("output_tokens") or 0)
    total = int(usage.get("total_tokens") or prompt + completion)
    if total <= 0 and prompt <= 0 and completion <= 0:
        return None
    return {
        "prompt": min(prompt, 2**32 - 1),
        "completion": min(completion, 2**32 - 1),
        "total": min(max(total, prompt + completion), 2**32 - 1),
    }


def span(
    *,
    tenant: str,
    namespace: str,
    trace_id: str,
    span_id: str,
    parent_span_id: str | None,
    span_type: str,
    name: str,
    start: datetime,
    end: datetime | None,
    status: str = "ok",
    attributes: dict[str, Any] | None = None,
    input_value: Any = None,
    output_value: Any = None,
    tokens: dict[str, int] | None = None,
    model: str | None = None,
    provider: str | None = None,
    error: str | None = None,
    tags: list[str] | None = None,
    scores: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "tenant_id": tenant,
        "namespace": namespace,
        "trace_id": trace_id,
        "span_id": span_id,
        "parent_span_id": parent_span_id,
        "span_type": span_type,
        "name": name,
        "start_time": format_time(start),
        "end_time": format_time(end) if end else None,
        "status": status,
        "attributes": attributes or None,
        "input": input_value,
        "output": output_value,
        "tokens": tokens,
        "cost_usd": None,
        "model": model,
        "provider": provider,
        "error": error,
        "tags": tags or [],
        "scores": scores or [],
    }


def sample_spans(
    sample: dict[str, Any],
    log: dict[str, Any],
    tenant: str,
    namespace: str,
    source: str,
    created_fallback: str | None,
) -> list[dict[str, Any]]:
    spec = log.get("eval", {}) if isinstance(log.get("eval"), dict) else {}
    eval_status = log.get("status") or spec.get("status") or "unknown"
    task = spec.get("task") or "eval"
    trace_id = trace_id_for(sample, spec.get("eval_id"))
    start, end = root_times(sample, log, created_fallback)
    error = error_text(sample.get("error"))
    status = "error" if error else "ok"
    model_provider, model_name = split_model(spec.get("model"))
    if isinstance(sample.get("output"), dict):
        output_model = sample["output"].get("model")
        if isinstance(output_model, str) and "/" in output_model:
            model_provider, model_name = split_model(output_model)

    scores = []
    for name, score in (sample.get("scores") or {}).items():
        if not isinstance(score, dict):
            continue
        number = score_number(score.get("value"))
        if number is not None:
            scores.append({"name": str(name), "value": number})

    total_prompt = 0
    total_completion = 0
    total_tokens = 0
    for counts in (sample.get("model_usage") or {}).values():
        if not isinstance(counts, dict):
            continue
        total_prompt += int(counts.get("input_tokens") or 0)
        total_completion += int(counts.get("output_tokens") or 0)
        total_tokens += int(counts.get("total_tokens") or 0)
    root_tokens = None
    if total_tokens or total_prompt or total_completion:
        root_tokens = {
            "prompt": min(total_prompt, 2**32 - 1),
            "completion": min(total_completion, 2**32 - 1),
            "total": min(max(total_tokens, total_prompt + total_completion), 2**32 - 1),
        }

    tags = ["inspect-ai", slug(task), slug(str(eval_status))]
    if isinstance(log.get("tags"), list):
        tags.extend(str(item) for item in log["tags"] if isinstance(item, str))

    attributes: dict[str, Any] = {
        "inspect.eval_id": spec.get("eval_id"),
        "inspect.task": task,
        "inspect.model": spec.get("model"),
        "inspect.eval_status": eval_status,
        "inspect.sample_id": str(sample.get("id")),
        "inspect.epoch": sample.get("epoch", 1),
        "inspect.source": source,
    }
    for key in ("target", "uuid", "total_time", "working_time", "turn_count"):
        if sample.get(key) is not None:
            attributes[f"inspect.{key}"] = sample.get(key)
    if sample.get("metadata"):
        attributes["inspect.metadata"] = sample.get("metadata")
    if sample.get("scores"):
        attributes["inspect.scores"] = sample.get("scores")

    spans = [
        span(
            tenant=tenant,
            namespace=namespace,
            trace_id=trace_id,
            span_id="sample-root",
            parent_span_id=None,
            span_type="eval",
            name=task,
            start=start,
            end=end,
            status=status,
            attributes={k: v for k, v in attributes.items() if v is not None},
            input_value=sample.get("input"),
            output_value=sample.get("output"),
            tokens=root_tokens,
            model=model_name,
            provider=model_provider,
            error=error,
            tags=tags,
            scores=scores,
        )
    ]

    events = sample.get("events") or []
    event_spans: dict[str, dict[str, Any]] = {}
    stack: list[str] = []
    root_id = "sample-root"

    for event in events:
        if not isinstance(event, dict):
            continue
        kind = event.get("event")
        if kind == "span_begin":
            inspect_id = str(event.get("id") or f"event-{len(event_spans)}")
            parent_event = event.get("parent_id")
            parent_span_id = (
                f"inspect-{parent_event}"
                if parent_event is not None and str(parent_event) in event_spans
                else root_id
            )
            event_start = parse_time(event.get("timestamp")) or start
            name = str(event.get("name") or event.get("type") or "inspect-span")
            kind_type = str(event.get("type") or "")
            info = {
                "inspect_id": inspect_id,
                "parent_event": parent_event,
                "span_id": f"inspect-{inspect_id}",
                "parent_span_id": parent_span_id,
                "name": name,
                "kind_type": kind_type,
                "start": event_start,
                "end": None,
                "working_start": event.get("working_start"),
            }
            event_spans[inspect_id] = info
            stack.append(inspect_id)
        elif kind == "span_end":
            inspect_id = str(event.get("id") or "")
            info = event_spans.get(inspect_id)
            if info is not None:
                info["end"] = parse_time(event.get("timestamp")) or end
            if inspect_id in stack:
                while stack and stack[-1] != inspect_id:
                    stack.pop()
                if stack:
                    stack.pop()
        elif kind == "model":
            output = event.get("output") if isinstance(event.get("output"), dict) else {}
            raw_model = output.get("model") or event.get("model")
            provider, model = split_model(
                event.get("model") if "/" in str(event.get("model") or "") else raw_model
            )
            event_start = parse_time(event.get("timestamp")) or start
            seconds = output.get("time")
            if isinstance(seconds, (int, float)) and seconds > 0:
                event_end = min(event_start + timedelta(seconds=float(seconds)), end)
                if event_end < event_start:
                    event_end = event_start
            else:
                event_end = end
            parent_span_id = (
                f"inspect-{stack[-1]}" if stack else root_id
            )
            model_name_text = str(model or raw_model or "model")
            spans.append(
                span(
                    tenant=tenant,
                    namespace=namespace,
                    trace_id=trace_id,
                    span_id=f"model-{slug(str(event.get('uuid') or len(spans)))}",
                    parent_span_id=parent_span_id,
                    span_type="llm",
                    name=f"model: {model_name_text}",
                    start=event_start,
                    end=event_end,
                    status="error" if error else "ok",
                    attributes={
                        "inspect.source": source,
                        "inspect.model": event.get("model"),
                        "inspect.event": "model",
                        "inspect.working_start": event.get("working_start"),
                    },
                    input_value=event.get("input"),
                    output_value=event.get("output"),
                    tokens=tokens_from_usage(output.get("usage")),
                    model=model,
                    provider=provider,
                    error=error,
                )
            )

    for info in event_spans.values():
        event_end = info["end"] or end
        event_status = "ok"
        if error and info["kind_type"] in ("solver", "solvers"):
            event_status = "error"
        event_input = None
        event_output = None
        if info["kind_type"] == "solver":
            event_input = sample.get("input")
            event_output = sample.get("output")
        if info["kind_type"] == "scorer":
            scorer = sample.get("scores", {}).get(info["name"])
            if scorer is not None:
                event_output = scorer
        attributes = {
            "inspect.source": source,
            "inspect.span_id": info["inspect_id"],
            "inspect.type": info["kind_type"],
            "inspect.working_start": info["working_start"],
        }
        if info["parent_event"] is not None:
            attributes["inspect.parent_id"] = str(info["parent_event"])
        spans.append(
            span(
                tenant=tenant,
                namespace=namespace,
                trace_id=trace_id,
                span_id=info["span_id"],
                parent_span_id=info["parent_span_id"],
                span_type=SPAN_TYPES.get(info["kind_type"], "chain"),
                name=info["name"],
                start=info["start"],
                end=event_end,
                status=event_status,
                attributes={k: v for k, v in attributes.items() if v is not None},
                input_value=event_input,
                output_value=event_output,
                error=error if event_status == "error" else None,
            )
        )

    return spans


def run_spans_for_empty_eval(
    log: dict[str, Any], tenant: str, namespace: str, source: str
) -> list[dict[str, Any]]:
    spec = log.get("eval", {}) if isinstance(log.get("eval"), dict) else {}
    task = spec.get("task") or "eval"
    eval_status = log.get("status") or spec.get("status") or "error"
    start = parse_time(spec.get("created")) or datetime(2026, 1, 1, tzinfo=timezone.utc)
    end = parse_time((log.get("stats") or {}).get("completed_at")) or start
    provider, model = split_model(spec.get("model"))
    error = error_text(log.get("error")) or (
        "Eval run cancelled before any sample completed"
        if eval_status == "cancelled"
        else f"Eval run ended with status {eval_status}"
    )
    return [
        span(
            tenant=tenant,
            namespace=namespace,
            trace_id="eval-run",
            span_id="eval-run-root",
            parent_span_id=None,
            span_type="eval",
            name=task,
            start=start,
            end=end,
            status="error",
            attributes={
                "inspect.eval_id": spec.get("eval_id"),
                "inspect.task": task,
                "inspect.model": spec.get("model"),
                "inspect.eval_status": eval_status,
                "inspect.source": source,
            },
            model=model,
            provider=provider,
            error=error,
            tags=["inspect-ai", slug(task), slug(str(eval_status)), "no-samples"],
        )
    ]


def load_sources(
    extracts_dir: Path,
    example_log: Path,
    eval_paths: list[Path],
) -> list[tuple[str, str, dict[str, Any], str | None]]:
    sources: list[tuple[str, str, dict[str, Any], str | None]] = []
    if extracts_dir.exists():
        for directory in sorted(extracts_dir.iterdir()):
            if not directory.is_dir():
                continue
            header_path = directory / "header.json"
            if not header_path.exists():
                continue
            header = json.loads(header_path.read_text())
            samples = []
            samples_dir = directory / "samples"
            if samples_dir.exists():
                for path in sorted(samples_dir.glob("*.json")):
                    sample = json.loads(path.read_text())
                    sample.setdefault("started_at", None)
                    samples.append(sample)
            header["samples"] = samples
            spec = header.get("eval", {})
            created = spec.get("created") or (header.get("stats") or {}).get("started_at")
            sources.append((directory.name, "evaris", header, created))
    for path in eval_paths:
        archives = sorted(path.glob("*.eval")) if path.is_dir() else [path]
        for archive in archives:
            sources.append(load_eval_archive(archive))
    if example_log.exists():
        log = json.loads(example_log.read_text())
        spec = log.get("eval", {})
        created = spec.get("created")
        sources.append((example_log.name, "tracelake-example", log, created))
    return sources


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", default="http://127.0.0.1:8080")
    parser.add_argument("--extracts-dir", type=Path, default=DEFAULT_EXTRACTS)
    parser.add_argument("--example-log", type=Path, default=DEFAULT_EXAMPLE)
    parser.add_argument(
        "--eval",
        dest="evals",
        action="append",
        type=Path,
        default=[],
        help="An inspect-ai .eval archive, or a directory of .eval archives, to load",
    )
    parser.add_argument("--tenant", default=TENANT)
    parser.add_argument(
        "--api-token",
        default=os.environ.get("TRACELAKE_API_TOKEN"),
        help="Bearer token for a secured TraceLake server (default: TRACELAKE_API_TOKEN)",
    )
    args = parser.parse_args()

    sources = load_sources(args.extracts_dir, args.example_log, args.evals)
    if not sources:
        print("No eval logs found", file=sys.stderr)
        return 1

    total_records = 0
    total_traces = 0
    total_spans = 0
    for source_name, source_kind, log, created in sources:
        spec = log.get("eval", {})
        task = spec.get("task") or "eval"
        namespace = namespace_for(task, created, spec.get("eval_id") or source_name)
        status = log.get("status") or spec.get("status") or "unknown"
        body = eval_log_body(log, source_name, created)
        result = post_json(
            args.server,
            "/v1/evals",
            {"tenant_id": args.tenant, "namespace": namespace, "log": body},
            args.api_token,
        )
        records = int(result.get("written", 0))
        spans: list[dict[str, Any]] = []
        for sample in log.get("samples", []) or []:
            spans.extend(
                sample_spans(sample, log, args.tenant, namespace, source_name, created)
            )
        if not spans:
            spans = run_spans_for_empty_eval(log, args.tenant, namespace, source_name)
        if spans:
            written = post_json(
                args.server,
                "/v1/spans",
                {"spans": spans},
                args.api_token,
            )
            total_spans += int(written.get("written", len(spans)))
            total_traces += len({item["trace_id"] for item in spans})
        total_records += records
        print(
            f"{namespace}: {status}, {len(log.get('samples', []) or [])} samples, "
            f"{records} eval rows, {len({item['trace_id'] for item in spans})} traces, "
            f"{len(spans)} spans"
        )

    print(
        f"loaded {total_records} {EVAL_TABLE} rows, {total_traces} traces, "
        f"{total_spans} spans into tenant {args.tenant!r}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Builds the static documentation site from the repository Markdown.

Run from anywhere:

    python3 site/build.py
    python3 -m http.server -d site 8080

Only the Python standard library is used, so the site rebuilds without a
package manager or network access.
"""

from __future__ import annotations

import html
import pathlib
import posixpath
import re

ROOT = pathlib.Path(__file__).resolve().parent.parent
SITE = ROOT / "site"

PAGES = [
    ("README.md", "overview.html", "Project overview", "Guides"),
    ("AGENTS.md", "development.html", "Development guide", "Guides"),
    ("examples/inspect-ai-evals/README.md", "evals.html", "inspect-ai evals", "Guides"),
    ("examples/evaris-evals/README.md", "evaris-evals.html", "Evaris evals", "Guides"),
    ("examples/schema-tour/README.md", "schema-tour.html", "Schema tour", "Guides"),
    ("tracelake-gen/README.md", "tracelake-gen.html", "Synthetic traces", "Guides"),
    ("docs/api.md", "api.html", "HTTP API", "Reference"),
    ("docs/otlp.md", "otlp.html", "OTLP ingest", "Reference"),
    ("docs/schemas.md", "schemas.html", "Schemas", "Reference"),
    ("docs/storage.md", "storage.html", "Storage layer", "Reference"),
    ("docs/durability.md", "durability.html", "Durability", "Architecture"),
    ("docs/architecture.md", "architecture.html", "Architecture", "Architecture"),
    ("docs/internals.md", "internals.html", "Internals", "Architecture"),
    ("docs/benchmarks.md", "benchmarks.html", "Benchmarks", "Operations"),
    ("docs/chaos.md", "chaos.html", "Chaos tests", "Operations"),
    ("docs/deploy.md", "deploy.html", "Deploy", "Operations"),
    ("docs/goal.md", "goal.html", "Goal", "Operations"),
    ("docs/release.md", "release.html", "Release", "Operations"),
    ("docs/verification.md", "verification.html", "Verification", "Operations"),
    ("docs/verification-run-2026-12-19.md", "verification-run-2026-12-19.html", "Verification run 2026-12-19", "Operations"),
    ("docs/research/README.md", "research.html", "Research notes", "Research"),
    ("docs/research/gap-analysis.md", "gap-analysis.html", "Gap analysis", "Research"),
    ("docs/research/adr-custom-schemas.md", "adr.html", "Custom schemas decision", "Research"),
    ("docs/research/adr-custom-schemas-grounding.md", "grounding.html", "Custom schemas grounding", "Research"),
    ("docs/research/adr-path-schema.md", "adr-path-schema.html", "Path schema decision", "Research"),
    ("docs/research/formal-verification-brief.md", "fv-brief.html", "Formal verification brief", "Research"),
    ("docs/research/rocq-of-rust-assessment.md", "rocq.html", "Rocq of Rust assessment", "Research"),
    ("docs/research/fv-implementation-report.md", "fv-report.html", "FV implementation report", "Research"),
]

PAGE_BY_SOURCE = {pathlib.PurePosixPath(source): output for source, output, _, _ in PAGES}
SECTION_ORDER = ["Guides", "Reference", "Architecture", "Operations", "Research"]


def page_link(url: str, source: str) -> str:
    target, separator, fragment = url.partition("#")
    suffix = f"#{fragment}" if separator else ""

    if target.rstrip("/") == "examples/inspect-ai-evals":
        return f"evals.html{suffix}"
    if target.rstrip("/") == "examples/evaris-evals":
        return f"evaris-evals.html{suffix}"
    if not target.endswith(".md"):
        return url

    candidates = [target]
    source_dir = pathlib.PurePosixPath(source).parent
    candidates.append(str(source_dir / target))

    for candidate in candidates:
        normalized = pathlib.PurePosixPath(posixpath.normpath(candidate))
        if normalized in PAGE_BY_SOURCE:
            return f"{PAGE_BY_SOURCE[normalized]}{suffix}"
    return url


def slug(text: str) -> str:
    slugged = re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
    return slugged or "section"


def inline(text: str, source: str) -> str:
    codes: list[str] = []

    def stash(match: re.Match[str]) -> str:
        codes.append(html.escape(match.group(1), quote=False))
        return f"\x00{len(codes) - 1}\x00"

    text = html.escape(text, quote=False)
    text = re.sub(r"`([^`]+)`", stash, text)
    text = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", text)
    text = re.sub(
        r"\[([^\]]+)\]\(([^)]+)\)",
        lambda match: (
            f'<a href="{html.escape(page_link(match.group(2), source), quote=True)}">'
            f"{match.group(1)}</a>"
        ),
        text,
    )
    return re.sub(
        r"\x00(\d+)\x00",
        lambda match: f"<code>{codes[int(match.group(1))]}</code>",
        text,
    )


def is_table_start(lines: list[str], index: int) -> bool:
    return (
        index + 1 < len(lines)
        and lines[index].strip().startswith("|")
        and re.fullmatch(r"\|[-: |]+\|", lines[index + 1].strip()) is not None
    )


def parse_table(lines: list[str], index: int, source: str) -> tuple[str, int]:
    header = [cell.strip() for cell in lines[index].strip().strip("|").split("|")]
    index += 2
    rows: list[list[str]] = []

    while index < len(lines) and lines[index].strip().startswith("|"):
        rows.append([cell.strip() for cell in lines[index].strip().strip("|").split("|")])
        index += 1

    head = "".join(f"<th>{inline(cell, source)}</th>" for cell in header)
    body = "".join(
        "<tr>" + "".join(f"<td>{inline(cell, source)}</td>" for cell in row) + "</tr>" for row in rows
    )
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>", index


def is_block_start(line: str) -> bool:
    stripped = line.strip()
    return (
        not stripped
        or stripped.startswith("```")
        or stripped.startswith("#")
        or stripped == "---"
        or stripped.startswith(">")
        or re.match(r"^[-*] ", stripped) is not None
        or re.match(r"^\d+\. ", stripped) is not None
    )


def parse_list(lines: list[str], index: int, source: str) -> tuple[str, int]:
    ordered = re.match(r"^\d+\. ", lines[index].strip()) is not None
    items: list[list[str]] = []

    while index < len(lines):
        stripped = lines[index].strip()
        marker = re.match(r"^(?:[-*]|\d+\.) ", stripped)

        if marker:
            items.append([stripped[marker.end() :]])
            index += 1
            continue

        if not stripped:
            break

        if not lines[index].startswith("  ") and is_block_start(stripped):
            break

        if items:
            items[-1].append(stripped)
            index += 1
            continue

        break

    tag = "ol" if ordered else "ul"
    body = "".join(f"<li>{inline(' '.join(item), source)}</li>" for item in items)
    return f"<{tag}>{body}</{tag}>", index


def convert(markdown: str, source: str) -> str:
    lines = markdown.splitlines()
    output: list[str] = []
    index = 0

    while index < len(lines):
        line = lines[index]
        stripped = line.strip()

        if stripped.startswith("```"):
            language = stripped[3:].strip()
            index += 1
            code: list[str] = []
            while index < len(lines) and not lines[index].strip().startswith("```"):
                code.append(lines[index])
                index += 1
            index += 1
            code_html = html.escape("\n".join(code), quote=False)
            class_name = f' class="language-{language}"' if language else ""
            output.append(f"<pre><code{class_name}>{code_html}</code></pre>")
            continue

        heading = re.match(r"^(#{1,6}) (.*)$", stripped)
        if heading:
            level = len(heading.group(1))
            text = heading.group(2).strip()
            output.append(f'<h{level} id="{slug(text)}">{inline(text, source)}</h{level}>')
            index += 1
            continue

        if stripped == "---":
            output.append("<hr>")
            index += 1
            continue

        if not stripped:
            index += 1
            continue

        if is_table_start(lines, index):
            table, index = parse_table(lines, index, source)
            output.append(table)
            continue

        if re.match(r"^[-*] ", stripped) or re.match(r"^\d+\. ", stripped):
            listing, index = parse_list(lines, index, source)
            output.append(listing)
            continue

        if stripped.startswith(">"):
            output.append(f"<blockquote><p>{inline(stripped[1:].strip(), source)}</p></blockquote>")
            index += 1
            continue

        paragraph: list[str] = [stripped]
        index += 1
        while index < len(lines) and not is_block_start(lines[index]) and not is_table_start(
            lines, index
        ):
            paragraph.append(lines[index].strip())
            index += 1
        output.append(f"<p>{inline(' '.join(paragraph), source)}</p>")

    return "\n".join(output)


def nav(current: str) -> str:
    groups: dict[str, list[tuple[str, str]]] = {section: [] for section in SECTION_ORDER}
    for _, output, title, section in PAGES:
        groups[section].append((output, title))

    parts = ['<a class="brand" href="index.html">TraceLake</a>']
    for section in SECTION_ORDER:
        if not groups[section]:
            continue
        parts.append(f'<p class="nav-section">{section}</p><ul>')
        for output, title in groups[section]:
            class_name = ' class="active"' if output == current else ""
            parts.append(f'<li><a{class_name} href="{output}">{title}</a></li>')
        parts.append("</ul>")

    return "\n".join(parts)


TEMPLATE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} - TraceLake</title>
<link rel="stylesheet" href="assets/style.css">
</head>
<body>
<div class="layout">
<aside class="sidebar">
{nav}
</aside>
<main>
<article>
{content}
</article>
<footer>
<p>TraceLake documentation. Built from the repository Markdown by <code>site/build.py</code>.</p>
</footer>
</main>
</div>
</body>
</html>
"""

INDEX = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>TraceLake - trace database for LLM agents</title>
<link rel="stylesheet" href="assets/style.css">
</head>
<body>
<div class="layout">
<aside class="sidebar">
{nav}
</aside>
<main>
<article class="hero">
<p class="tag">alpha</p>
<h1>TraceLake</h1>
<p>A trace database for LLM agents. The configured store is the source of truth,
SlateDB is the hot write buffer, and compaction writes trace packs, typed record
packs, Parquet columns, bloom filters, and Tantivy indexes. Full traces, typed
tables, eval logs, search, and aggregation come from one engine.</p>
<h2>Start here</h2>
<div class="cards">
<a class="card" href="architecture.html"><strong>Architecture</strong><span>Components, write and read paths, and the decisions behind them.</span></a>
<a class="card" href="storage.html"><strong>Storage layer</strong><span>Keys, segment files, formats, manifests, and compatibility.</span></a>
<a class="card" href="api.html"><strong>HTTP API</strong><span>Every endpoint, type, filter, limit, and status code.</span></a>
<a class="card" href="otlp.html"><strong>OTLP ingest</strong><span>OpenTelemetry export, mappings, and partial success.</span></a>
<a class="card" href="schemas.html"><strong>Schemas</strong><span>Span path inference, rollups, typed tables, and evals.</span></a>
<a class="card" href="internals.html"><strong>Internals</strong><span>Algorithms, invariants, verification tiers, and debugging.</span></a>
<a class="card" href="benchmarks.html"><strong>Benchmarks</strong><span>Harness, measured runs, and what is not measured.</span></a>
<a class="card" href="durability.html"><strong>Durability</strong><span>Publishing, locks, crash recovery, and orphan cleanup.</span></a>
<a class="card" href="chaos.html"><strong>Chaos tests</strong><span>Kill -9 harness, failpoints, invariants, and reports.</span></a>
<a class="card" href="release.html"><strong>Release</strong><span>Versioning, deployment, security posture, and the checklist.</span></a>
<a class="card" href="evals.html"><strong>inspect-ai evals</strong><span>A real eval run through ingest and query.</span></a>
</div>
<h2>Run it</h2>
<pre><code>cargo run --release -p tracelake-server
cargo test --workspace
cargo run --release -p tracelake-bench
cargo run -p tracelake-server --example inspect_ai_demo</code></pre>
<p>The server writes to <code>./tracelake-data</code> by default. Set
<code>TRACELAKE_STORE</code> to <code>s3</code> or <code>gcs</code> for object
storage. Build the viewer with <code>cd tracelake-ui &amp;&amp; npm install &amp;&amp; npm run build</code>
and open <code>/ui</code>; export OpenTelemetry traces to
<code>/otlp/v1/traces</code>. Authentication is optional: set
<code>TRACELAKE_API_TOKEN</code> or <code>TRACELAKE_TENANT_TOKENS</code> before
exposing the port beyond a trusted network.</p>
<h2>Where the project stands</h2>
<p>Version 0.1.0, alpha, no tagged release. Ingest, trace fetch, structural and
full-text search, path filters, Parquet aggregation, typed tables with
evolution, inspect-ai eval ingest, deletes, retention, background compaction,
fenced manifests, crash-safe publishing, OTLP ingest, the web viewer, optional
auth, and local or remote object storage are implemented. Known gaps and release
criteria are in <a href="release.html">Release</a>. The dated comparison with
SmithDB and Brainstore is in <a href="gap-analysis.html">Gap analysis</a>.</p>
</article>
<footer>
<p>TraceLake documentation. Built from the repository Markdown by <code>site/build.py</code>.</p>
</footer>
</main>
</div>
</body>
</html>
"""


def build() -> None:
    SITE.mkdir(exist_ok=True)
    (SITE / "assets").mkdir(exist_ok=True)

    for source, output, title, _ in PAGES:
        markdown = (ROOT / source).read_text(encoding="utf-8")
        document = TEMPLATE.format(
            title=html.escape(title),
            nav=nav(output),
            content=convert(markdown, source),
        )
        (SITE / output).write_text(document, encoding="utf-8")
        print(f"{source} -> site/{output}")

    (SITE / "index.html").write_text(
        INDEX.format(nav=nav("index.html")),
        encoding="utf-8",
    )
    print("site/index.html")

    (SITE / "LICENSE").write_text(
        (ROOT / "LICENSE").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    print("site/LICENSE")


if __name__ == "__main__":
    build()

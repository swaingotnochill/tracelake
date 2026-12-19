# TraceLake documentation

TraceLake is a database for LLM agent traces. It keeps recent spans in a hot
store and compacts older spans into immutable segments in the configured store.
A trace pack makes "give me this trace" a few range reads; separate column,
text, and path files serve search and aggregation.

The project is at version 0.1.0 and has no tagged release. Start with the
architecture if you are evaluating it, the API if you are integrating, and the
deploy guide if you are running it.

## Read in this order

| Document | Mode | What it answers |
|---|---|---|
| [Architecture](architecture.md) | Explanation | How the system is put together and why |
| [Storage layer](storage.md) | Reference | What is written, where, and in what format |
| [Internals](internals.md) | Explanation and how-to | Algorithms, invariants, and where to change code |
| [HTTP API](api.md) | Reference | Every endpoint, type, filter, and status code |
| [OTLP ingest](otlp.md) | Reference | OTLP/HTTP export, mappings, partial success, and limits |
| [Schemas](schemas.md) | Reference | Span path inference, declarations, rollups, and typed tables |
| [Durability](durability.md) | Explanation | Publishing, locks, and recovery after a crash |
| [Benchmarks](benchmarks.md) | Reference and explanation | The harness, measured runs, and what is not measured |
| [Deploy](deploy.md) | How-to | Docker Compose, a public HTTPS endpoint, health checks, and Evaris eval loading |
| [Release](release.md) | How-to and reference | Versioning, deployment, security posture, and the release checklist |
| [Goal](goal.md) | Plan | Current deployment, feature-gap, and performance goal with status and next steps |
| [Chaos tests](chaos.md) | Reference | Crash harness, failpoints, invariants, and reports |

## Evidence

| Document | What it records |
|---|---|
| [Verification](verification.md) | The PROVEN, PROPERTY, and INTEGRATION tiers, the coverage manifest, and the contributor protocol |
| [Gap analysis](research/gap-analysis.md) | Where the system stands against SmithDB and Brainstore, dated 2026-10-31 |
| [Path schema decision](research/adr-path-schema.md) | The decision trail for inferred span paths, dated 2026-11-15 |
| [Custom schemas decision](research/adr-custom-schemas.md) | The decision trail for typed tables and eval storage, dated 2026-10-31 |
| [Formal verification brief](research/formal-verification-brief.md) | Tool selection for the verification program |
| [FV implementation report](research/fv-implementation-report.md) | First results from the verification program |

The research documents are dated history. Where they disagree with the current
code, the current code and the documents above win. For example, the custom
schemas decision says a field type cannot change; the implementation now
migrates segments when a type changes.

## Run it

```bash
docker compose up --build -d
```

The server listens on `127.0.0.1:8080` and keeps data in the Compose volume.
For a source checkout, `cargo run --release -p tracelake-server` listens on the
same address and writes to `./tracelake-data`. Ingest a span with the example
in the [deploy guide](deploy.md#quick-start-with-docker-compose), then fetch it
back. The full deployment steps are in [deploy.md](deploy.md).

Build, test, and benchmark:

```bash
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run --release -p tracelake-bench -- --dataset smoke
cargo run --release -p schema-tour
cargo run -p tracelake-chaos -- --runs 100 --seed 42
```

## Documentation site

The static site in `site/` is generated from the repository Markdown:

```bash
python3 site/build.py
python3 -m http.server -d site 8080
```

Add a page by adding it to `PAGES` in `site/build.py`. Rebuild the site after a
docs change so the HTML matches the Markdown.

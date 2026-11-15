# Schema tour

A standalone TraceLake walkthrough with three different schemas in one process:

| Namespace / table | Shape | What it demonstrates |
|---|---|---|
| `acme/support` spans | `user_id`, `region`, `latency_ms`, `score`, `tool_output` | typed path filters, materialized aggregation columns, a declared full-text path, and a `trace.max_latency` max rollup |
| `acme/coding` spans | `repo`, `language`, `file_path`, `lines_changed`, `quality`, `tests_passed` | another span schema with a declared text path and a `trace.total_lines` sum rollup |
| `acme/support/rag_documents` | `doc_id` PK, `source`, `tokens`, `relevance`, `grounded`, `citation` | a typed record table with a range query and grouped aggregation |
| `acme/coding/code_reviews` | `review_id` PK, `repo`, `score`, `approved`, `comments` | a second record table with boolean equality |

The program:

1. Infers span path schemas, declares flags and rollups, then writes spans.
2. Registers both table schemas and writes records.
3. Checks hot-read oracles before compaction.
4. Compacts spans and records.
5. Repeats every query against compacted data and compares its count to an
   oracle computed from the generated corpus.
6. Benchmarks each workload (15 iterations) and writes
   `target/schema-tour-benchmark.json`.

Run it:

```bash
cargo run --release -p schema-tour
```

Expected shape of the output:

```text
| Scenario | Phase | p50 | p95 | Oracle |
|---|---|---|---|---|
| support-agent | span ingest | ... | ... | 1800 spans |
| support-agent | search status=error | ... | ... | 24 traces |
| support-agent | path filter + rollup projection | ... | ... | 15 traces |
| support-agent | attribute text filter | ... | ... | ... traces |
| support-agent | aggregate by region | ... | ... | 3 regions |
| coding-agent | repo filter + sum rollup | ... | ... | 50 traces |
| coding-agent | declared text path | ... | ... | 75 traces |
| coding-agent | aggregate lines by repo | ... | ... | 3 repositories |
| rag-documents | typed range query | ... | ... | 40 records |
| code-reviews | typed boolean query | ... | ... | 80 records |
| rag-documents | aggregate by source | ... | ... | 3 sources |
```

Absolute timings depend on the machine; the point is that each row names its
oracle and the scorecard records the schema that produced it.

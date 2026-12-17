# Research notes

These documents are dated decision records and assessments. They are kept for
the reasoning, not as current behavior. The current reference is
[../architecture.md](../architecture.md), [../storage.md](../storage.md), and
[../internals.md](../internals.md).

| Document | Date | Status |
|---|---|---|
| [adr-custom-schemas.md](adr-custom-schemas.md) | 2026-10-31 | Accepted. The type-change rule was later relaxed; the implementation migrates segments. |
| [adr-custom-schemas-grounding.md](adr-custom-schemas-grounding.md) | 2026-10-31 | Supporting grounding for the custom-schemas decision |
| [adr-path-schema.md](adr-path-schema.md) | 2026-11-15 | Accepted. Phases 1 through 7 landed; the `.traces` file named in the model was not built, and the trace view is computed at query time. |
| [gap-analysis.md](gap-analysis.md) | 2026-10-31 | Snapshot. Several gaps have since closed: auth, limits, deletes, background compaction, and fenced manifests. |
| [formal-verification-brief.md](formal-verification-brief.md) | 2026-10-31 | Tool selection |
| [rocq-of-rust-assessment.md](rocq-of-rust-assessment.md) | 2026-10-31 | Rejected alternative |
| [fv-implementation-report.md](fv-implementation-report.md) | 2026-10-31 | First results |

When a note disagrees with the code, the code and the current reference win.

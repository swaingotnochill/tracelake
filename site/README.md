# Documentation site

Static documentation generated from the repository Markdown. There are no
dependencies beyond Python 3.

```bash
python3 site/build.py
python3 -m http.server -d site 8080
```

Then open `http://localhost:8080`.

`build.py` converts the Markdown subset the repository uses: headings,
paragraphs, fenced code, tables, lists, blockquotes, inline code, bold, and
links. Links to Markdown pages are rewritten to the generated HTML pages. Add a
page by adding it to `PAGES` in `build.py`.

Generated pages (`PAGES` produces 28 content pages plus the index):

- `index.html`
- Guides: `overview.html`, `development.html`, `evals.html`,
  `evaris-evals.html`, `schema-tour.html`, `tracelake-gen.html`
- Reference: `api.html`, `otlp.html`, `schemas.html`, `storage.html`
- Architecture: `durability.html`, `architecture.html`, `internals.html`
- Operations: `benchmarks.html`, `chaos.html`, `deploy.html`, `goal.html`,
  `release.html`, `verification.html`, `verification-run-2026-12-19.html`
- Research: `research.html`, `gap-analysis.html`, `adr.html`, `grounding.html`,
  `adr-path-schema.html`, `fv-brief.html`, `rocq.html`, `fv-report.html`

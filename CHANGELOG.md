# Changelog

## [0.1.0] - 2026-12-24

### Fixed

- Authentication configuration now fails closed on blank, malformed, or
  duplicate token settings, and authentication errors use JSON error bodies.
- Read-only servers reject every mutation route, including schema changes,
  eval ingest, OTLP, retention, deletes, and compaction.
- Object-store compaction attempts use unique segment paths with
  generation-fenced manifest publication, preventing one attempt from
  overwriting another's published files.
- Schema updates use conditional publication and local manifest holds to
  serialize changes with table migrations and compaction.
- The Python client strips authorization headers when following a redirect to
  another origin.

### Documentation

- Aligned deployment guidance with S3 SSE-C, provider secret handling,
  credential mounts, UID ownership, Compose read-only forwarding, and the
  maintained Caddy self-host stack.
- Documented HTTP search restrictions and defaults, namespace and identity
  endpoints, unreadable hot spans, layered summary search, filtered
  aggregation coverage, and legacy library differences.
- Added the `.summary` storage format and corrected storage compatibility,
  compaction watermark, verification coverage, SDK, and release-status claims.
- Refreshed the development guide and froze research comparisons as dated
  snapshots. Regenerated the static documentation site.

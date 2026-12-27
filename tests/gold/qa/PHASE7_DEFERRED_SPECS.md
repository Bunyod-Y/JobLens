# Phase 7 Deferred Test Specifications (Export, CDN & Pointer Swap)

Per Driver instructions for Phase 6E, **no exporter is implemented** in this
round and all Phase 7 export/CDN/pointer-swap tests remain **DEFERRED**.

| Test ID | Scope | Acceptance Specification | Status |
| --- | --- | --- | --- |
| `SNAP-01` | Contract | Exported `current.json`, `manifest.json`, `jobs.json`, `facets.json` pass strict draft-07 validation against `contracts/public-snapshot-v1.schema.json` (`additionalProperties: false`). | DEFERRED (Phase 7) |
| `SNAP-02` | Licensing | `adzuna` and `remotive` (any case) rejected by exporter allowlist, JSON schema, and `web/src/lib/snapshot.ts`. | DEFERRED (Phase 7) |
| `SNAP-03` | Allowlist | Zero forbidden fields (`description`, `salary_*`, `seniority_level`, `business_hash`, `run_id`, aggregates) in any exported JSON file. | DEFERRED (Phase 7) |
| `SNAP-04` | Determinism | `row_id` ordered `published_at DESC, posting_key ASC` (0..N-1) yields byte-identical `jobs.json`/`facets.json`, `bytes`, and `sha256` across identical rebuilds. | DEFERRED (Phase 7) |
| `SNAP-05` | URL Security | `source_url` rejects `http://`, userinfo, unapproved `link_origins`, and private query/hash params (`api_key`, `token`, `secret`, `password`, `signature`, `credential`, `authorization`, `app_id`). Preserves approved tracking params. | DEFERRED (Phase 7) |
| `SNAP-06` | Timestamps | Exported `published_at` is non-null UTC ISO-8601 (seconds or `.sssZ`, never microseconds or offsets) and satisfies `published_at <= snapshot.published_at`. | DEFERRED (Phase 7) |
| `SNAP-07` | Web E2E | Generated snapshot bundle loaded by `createSnapshotReader()`, `searchJobs()`, and Playwright `JobsExplorer` (`skillMatch=all\|any`, facets, sort, pagination, stale/expired states). | DEFERRED (Phase 7) |
| `SNAP-08` | Atomicity / CDN | Write-once `/data/v/{snapshot_id}/` immutability; partial/failed write or corrupt checksum never swaps `/data/current.json`; retry restores valid prior or new complete snapshot. | DEFERRED (Phase 7) |
| `GL-31` | Export Gates | `PUBLIC_LISTINGS` + `PUBLIC_JSON_REDISTRIBUTION` + `CDN_DISTRIBUTION` + `ALLOW_PUBLICATION=True` all independently required before export. | DEFERRED (Phase 7) |
| `GL-32` | Metrics Gates | `PUBLIC_AGGREGATES` / `PUBLIC_SKILL_ANALYTICS` / `PUBLIC_SALARY_DATA` + `ALLOW_PUBLIC_METRICS=True` independently gate any future public metrics export. | DEFERRED (Phase 7) |

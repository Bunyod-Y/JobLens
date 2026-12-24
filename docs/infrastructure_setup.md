# JobLens Infrastructure Setup Runbook

Implemented 2026-12-24 by `bunyodyokubov3102@gmail.com` on Databricks Free Edition (serverless, AWS, metastore `aws_us_east_2`).

## What exists after Phase 2 (ACTUAL)

* Catalog `joblens` (managed catalog, metastore-managed storage root, owner: current user) with comment.
* Schemas `bronze`, `silver`, `gold`, `metadata`, `quarantine`, `test`, each with its responsibility comment. System-generated `default` and `information_schema` preserved untouched.
* No business tables, no metadata tables, no volumes, no external locations, no secret scopes, no jobs, no schedules.

## Reproduction

1. Run `data_platform/setup/01_create_catalog.sql`
2. Run `data_platform/setup/02_create_schemas.sql`
3. Run `data_platform/setup/03_validate_infrastructure.sql` (read-only)

All statements use `IF NOT EXISTS` and were re-run during validation to prove idempotency (INF-04). The SQL files are the exact DDL executed on 2026-12-24.

## Privilege assessment (as of Phase 2)

* Metastore grants verified via `SHOW GRANTS ON METASTORE`: the workspace admins group explicitly holds `CREATE CATALOG` (this is how catalog creation was authorized — not an assumption from membership).
* Catalog `joblens` and all six schemas: owner = `bunyodyokubov3102@gmail.com` (creator). No additional grants exist on them; nothing was granted to account users or workspace users.
* Single-user administrator: the current user retains effective write privileges on every schema, including production schemas. **Test isolation is therefore NOT enforced through Unity Catalog today.** It is enforced by application configuration (see below). This is documented, not hidden.

Recommended future model (Phase 8+, needs approval): create a service principal as job execution identity; grant it write only on `joblens.*` production schemas it needs; keep the human user as owner/admin without routine write; a separate test identity writes only to `joblens.test`. That converts logical isolation into security isolation.

## Test isolation: what is enforced now

1. LOGICAL (enforced): `data_platform/config/settings.py` — in test mode `resolve_table_name()` only ever returns `joblens.test.*` targets; rejects unsafe identifiers, unknown layers, and cross-catalog overrides.
2. PHYSICAL (enforced): fixtures are separate Delta objects under `joblens.test` — distinct from production tables.
3. SECURITY (not yet enforced): no separate execution identity exists yet; see privilege assessment above. Remaining limitation, deliberately recorded.

## Application-level safeguards in place

* Fail-closed config validation at import time (missing/malformed mandatory settings raise before any pipeline code runs).
* `ALLOW_EXTERNAL_CALLS = False`, `ALLOW_PUBLICATION = False`, `ALLOW_PUBLIC_METRICS = False`, `APPROVED_TEST_CALLS_REMAINING = 0` — hard floors; run-time metadata may tighten but never loosen them.
* Identifier allowlist regex `^[a-z][a-z0-9_]{0,63}$` on every resolved name — no arbitrary SQL identifiers can reach a query string.

## Secret management (PLANNED — nothing created)
* Scope name reserved: `joblens`. To be created only when the source integration phase requires it (approved deferral).
* Planned keys: `adzuna_app_id`, `adzuna_app_key`.
* The `skillsignal` scope is never read or reused. Secret values are never retrieved, displayed, logged or copied. Credential-bearing URLs never enter request context or manifests.

## Storage

Free Edition provides metastore-managed storage only. The `joblens` catalog received a managed sub-path; all future managed Delta tables store there. External object storage / CDN selection is deferred to Phase 7 per approved decision.

## Environment configuration

See `data_platform/config/settings.py` and the two-layer configuration model described in `docs/data_architecture.md` §8. Static safe defaults live in code; business configuration (permissions, budgets, scopes, dictionaries) arrives as `joblens.metadata` tables in Phase 3 and is read at run time. No duplication between the layers by design.

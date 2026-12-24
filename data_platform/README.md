# data_platform

Databricks data platform for **JobLens** — an independent data engineering platform for job discovery, employment data processing and authorized labor-market analytics.

This folder is the backend counterpart to the Next.js frontend in `web/`. The public snapshot contract in `contracts/` is authoritative for everything this platform exports; the platform never invents fields the contract does not define.

## Layout

```
data_platform/
  config/    Boot-time application configuration (settings.py). Static, versioned, safe defaults.
  setup/     Infrastructure DDL. These files ARE the executed catalog/schema DDL (2026-12-24) and are idempotent.
  shared/    Reusable Python helpers (canonical hashing, run context, logging) — grows in later phases.
```

## Unity Catalog namespace

Catalog `joblens` with schemas `bronze`, `silver`, `gold`, `metadata`, `quarantine`, `test`. Managed Delta tables only; data physically resides in the metastore-managed storage bucket under the catalog root. No external locations, volumes, or additional catalogs are used.

## Conventions

* All persisted timestamps are UTC. Scheduling is Asia/Tashkent.
* Test-mode writes resolve exclusively to `joblens.test.*` via `config.settings.resolve_table_name()`.
* Application configuration (this folder) holds safe static defaults only. Business configuration (source scopes, permissions, budgets) will live in `joblens.metadata.*` tables from Phase 3 and is read at run time — never duplicated here.
* External API calls, publication and public metrics are **disabled by default** (`ALLOW_EXTERNAL_CALLS = False`, `ALLOW_PUBLICATION = False`, `ALLOW_PUBLIC_METRICS = False`).

## Reproducing the infrastructure

Run `setup/01_create_catalog.sql`, then `setup/02_create_schemas.sql`, then verify with `setup/03_validate_infrastructure.sql`. All statements are `IF NOT EXISTS` and safe to rerun. See `docs/infrastructure_setup.md`.

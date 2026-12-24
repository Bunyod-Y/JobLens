# data_platform

Databricks data platform for **JobLens** — an independent data engineering platform for job discovery, employment data processing and authorized labor-market analytics.

This folder is the backend counterpart to the Next.js frontend in `web/`. The public snapshot contract in `contracts/` is authoritative for everything this platform exports; the platform never invents fields the contract does not define.

## Layout

```
data_platform/
  config/    Boot-time application configuration (settings.py) and version-controlled seed data
             (role_aliases.json, skill_dictionary.json). Static, versioned, safe defaults.
  setup/     Infrastructure DDL and drivers. 01/02/03 are the executed catalog/schema DDL
             (2026-12-24). 04_create_metadata_tables.sql is the SINGLE SOURCE OF TRUTH for the
             twelve metadata table schemas (production AND test - test tables are generated from
             it by prefix substitution). 05_seed_metadata.py provisions/tables and seeds (mode A);
             06_validate_metadata.sql is the read-only spot check.
  shared/    Reusable runtime modules (mode B): metadata_reader.py (bounded metadata access +
             idempotent run/attempt/observation writers), permissions.py (fail-closed permission
             and budget evaluation), run_manager.py (pipeline run lifecycle: state machine,
              scope-conflict guard, terminal immutability), checkpoint_manager.py (monotonic
              watermark advancement with precondition gates), sql_utils.py (comment-aware SQL
              script runner). All access resolves through config.settings - in test mode
              it can only reach joblens.test.*.
  bronze/    Bronze persistence (Phase 4): payload_hash.py (canonical JSON + SHA-256),
              change_detection.py (posting key, dedup with deterministic tie-breaking, NEW/
              CHANGED/UNCHANGED classification), bronze_writer.py (idempotent insert-only
              MERGE writers for adzuna_jobs / latest_payload_hash / posting_observations),
              hash_reconciliation.py (drift verification, full rebuild, targeted recovery).
  ingestion/  Adapter architecture and orchestration (Phase 4): base_adapter.py (ABC, external
              flag), mock_adapter.py (deterministic network-free simulator), request_budget.py
              (reserve-before-call accounting with CAS-guarded updates), request_audit.py
              (query_manifests attempt ledger with secret scrubbing), ingestion_service.py
              (the full run flow; refuses external adapters while ALLOW_EXTERNAL_CALLS=False).
  quality/   Bronze data quality (Phase 4): bronze_checks.py BR-DQ-01..10, critical failures
              block checkpoint advancement.
```

`tests/` (sibling of `data_platform/`) holds `metadata/test_metadata_phase3.py` (META-01..26)
and `bronze/test_bronze_ingestion.py` (BR-01..35) + `bronze/test_bronze_recovery.py`
(REC-01/02) + `bronze/fixtures.py` (per-execution isolation: budget identities and posting-id
blocks, so the suite runs repeatedly without manual test-table reset).

## Unity Catalog namespace

Catalog `joblens` with schemas `bronze`, `silver`, `gold`, `metadata`, `quarantine`, `test`. Managed Delta tables only; data physically resides in the metastore-managed storage bucket under the catalog root. No external locations, volumes, or additional catalogs are used.

## Conventions

* All persisted timestamps are UTC. Scheduling is Asia/Tashkent.
* Test-mode writes resolve exclusively to `joblens.test.*` via `config.settings.resolve_table_name()`.
* Application configuration (this folder) holds safe static defaults only. Business configuration (source scopes, permissions, budgets, dictionaries) lives in `joblens.metadata.*` tables (created and seeded 2026-12-24, Phase 3) and is read at run time via `shared/metadata_reader.py` — never duplicated here.
* External API calls, publication and public metrics are **disabled by default** (`ALLOW_EXTERNAL_CALLS = False`, `ALLOW_PUBLICATION = False`, `ALLOW_PUBLIC_METRICS = False`). The Adzuna source is seeded disabled with 11 PENDING permissions and an UNKNOWN-limit budget: every ingestion gate fails closed until explicitly opened.
* Constraint note: this runtime rejects CHECK constraints inline in CREATE TABLE (ONLY_PRIMARY_KEY_AND_FOREIGN_KEY_CONSTRAINTS_SUPPORTED); they are applied via the ALTER section in `setup/04_create_metadata_tables.sql` and `setup/07_create_bronze_tables.sql`, and the drivers treat DELTA_CONSTRAINT_ALREADY_EXISTS as a safe no-op.
* Metadata design and engineering rationale: see `docs/metadata_framework.md`. Automated metadata validation: `tests/metadata/test_metadata_phase3.py` (META-01..26).
* Bronze ingestion design and engineering rationale: see `docs/bronze_ingestion.md` (framework) and `docs/ingestion_recovery.md` (failure boundaries F01..F08, recovery guarantees and their honest limits). Table reference: `docs/table_dictionary.md`.

## Reproducing the infrastructure

Run `setup/01_create_catalog.sql`, then `setup/02_create_schemas.sql`, then verify with `setup/03_validate_infrastructure.sql`. All statements are `IF NOT EXISTS` and safe to rerun. See `docs/infrastructure_setup.md`.

## Reproducing the metadata control plane (Phase 3)

From a Spark-enabled context (repo root on the path):

1. Provision tables (production and isolated test copies): execute `setup/05_seed_metadata.py` functions `run_ddl('production')` and `run_ddl('test')` (or `python 05_seed_metadata.py --ddl production --ddl test`). Idempotent - reruns are no-ops.
2. Seed approved configuration: `seed_all('production')`, `seed_all('test')`. Insert-only MERGE; reruns never duplicate, never reset counters, never override manual state.
3. Validate: run `setup/06_validate_metadata.sql` (read-only spot checks) and `tests/metadata/test_metadata_phase3.py` (full META-01..26 suite).

## Reproducing the Bronze layer (Phase 4)

1. Provision the four Bronze tables (production AND test twins, empty): execute
   `setup/07_create_bronze_tables.sql` (idempotent); validate with
   `setup/08_validate_bronze.sql` (read-only).
2. Run the mock-driven suite from a Spark-enabled context with the repo root on
   sys.path: `tests/bronze/test_bronze_ingestion.py` (BR-01..35) then
   `tests/bronze/test_bronze_recovery.py` (REC-01/02). The suite seeds its own
   isolated mock sources/budgets per execution and never touches production
   tables, credentials or the network (the only accepted adapter is
   `MockAdapter`, `external=False`).

No Silver/Gold business processing exists yet - Phase 5+.

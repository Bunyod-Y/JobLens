# JobLens Data Architecture

Status: infrastructure implemented 2026-12-24 (catalog + schemas only). All tables below are PLANNED. Baseline: JobLens Blueprint v1.0.

## 1. Why a separate Unity Catalog catalog

A catalog is Unity Catalog's top-level namespace and governance boundary. A dedicated `joblens` catalog:

* gives the project a single auditable root — one owner, one comment, one storage root, one place to attach future grants;
* makes teardown or full export of the project a one-object operation;
* cleanly separates JobLens from `skillsignal` (the previous MVP, deliberately untouched) and from `main`/`samples`.

A schema inside a shared catalog would have saved nothing (UC storage is per-catalog, not per-schema) but would have blurred ownership and made accidental cross-project reads possible by default.

## 2. Why Bronze, Silver, Gold are schemas, not catalogs

Medallion layers are refinements of the same business domain with the same owners and the same lifecycle: they change together, release together and are governed together. Schemas inside one catalog give exactly that coupling with cheap, intra-catalog queries. Separate catalogs per layer would imply separate owners and separate storage roots — meaningful only if layers were independently owned or shared across projects, which they are not.

## 3. Why metadata is separated from business data

Operational tables (run state, permissions, budgets, checkpoints) have a different audience (the pipeline and the engineer), different write cadence (every task, every attempt), different sensitivity (never public) and different retention logic than business data. Keeping them in `joblens.metadata` prevents any serving export from ever sweeping operational rows into a public snapshot, and lets operational tables churn without touching Delta history of business tables.

## 4. Why quarantine is separated from Bronze

Bronze preserves what the source sent; quarantine records what the platform REJECTED and why. Mixing them forces every Bronze consumer to filter out bad rows, and makes "raw as ingested" no longer true. A separate schema gives rejected records their own lifecycle (reprocess, purge) and makes rejection rates a first-class, queryable signal.

## 5. Why test data needs isolation

Fixture rows must never reach a public snapshot — synthetic jobs on a live site would break the product's core promise (no invented jobs). `joblens.test` is a distinct schema, and application configuration (see below) forces test-mode resolution into it.

Three isolation levels, honestly distinguished:

1. LOGICAL isolation (implemented now): `data_platform/config/settings.py` resolves every test-mode table name to `joblens.test.*` and rejects unsafe identifiers, unknown layers and cross-project targets. Enforced by the code we control.
2. PHYSICAL isolation (implemented now): separate schema paths under the same catalog — fixture tables are physically distinct objects from production tables.
3. SECURITY isolation (NOT yet enforced): a single-user workspace administrator still holds effective write privileges on every schema. Only a separate execution identity (service principal with grants only on test/production respectively) would make test-to-production access impossible rather than merely forbidden. Documented as a limitation in docs/infrastructure_setup.md.

## 6. Where managed Delta data will physically reside

Free Edition provides one metastore-managed storage root per account (an S3 bucket managed by Databricks). The `joblens` catalog received a managed sub-path under that root; every managed table created in its schemas will store Delta data, logs and checkpoints under the catalog's storage path. No customer keys, no external locations, no custom storage roots — those are not available on Free Edition.

## 7. How Unity Catalog governs that storage

With managed tables, UC owns the storage path: data files live in the catalog's managed location, names are catalog-anchored, and all reads/writes pass through UC privilege checks. There are no direct-storage access paths to accidentally bypass governance — a role with no UC grant cannot read the underlying files, because access is brokered entirely through the securable hierarchy (catalog → schema → table). Lineage, tags, comments and future row filters/column masks all attach at this same hierarchy.

## 8. Application configuration vs metadata-driven configuration

* Application configuration (`config/settings.py`): static, versioned with code, checked at import, fail-closed. Holds the namespace, environment switch and hard safety floors (external calls, publication, public metrics all off). Changes require a code release.
* Metadata-driven configuration (`joblens.metadata.*`, Phase 3): row-per-source permissions, scopes, budgets, dictionaries and run state, read at run time. Changes take effect on the next run without a release.

The rule that keeps them from duplicating: application config holds what must ALWAYS be true (safe defaults, namespace legality); metadata holds what can CHANGE per source, country or day. The pipeline reads both: it refuses to run if application config fails validation, and refuses to fetch/publish if metadata permissions or budgets deny the action. Unknown permission is denied — the safe default lives in application config; the actual grants live in metadata.

## 9. Evolution toward dev / staging / production

The same code can scale to three real environments without rewrites:

* Near-term (now): one workspace, one catalog, test-vs-production selected by `ENVIRONMENT` with logical isolation — proportionate for a single engineer on Free Edition.
* Mid-term: separate schemas are not needed; instead a `joblens_dev` catalog in the same workspace gives development its own catalog-level boundary while production stays `joblens`.
* Long-term: separate workspaces per environment (or catalogs with distinct service principals), one Git branch each, same `config/settings.py` shape with `ENVIRONMENT = "production"` — the resolver already produces environment-dependent targets, so code does not fork.

The one thing to keep stable across all stages: the table dictionary (docs/table_dictionary.md) — names, grains and keys never change silently between environments.

## 10. Interview framing

"We separated the data plane from the product plane: Databricks precomputes an immutable snapshot every morning at 05:30, and the site serves it from a CDN with zero runtime queries — so the site's availability and cost are completely decoupled from the warehouse. Inside the platform, a dedicated UC catalog gives the project one governance boundary; medallion layers are schemas because they share ownership and lifecycle; operational metadata is its own schema so serving exports can never leak audit rows; quarantine is separate so Bronze stays a faithful record of what the source sent. Managed tables mean UC brokers all storage access — no ungoverned paths. Test isolation is honestly three-layered: logical (a fail-closed resolver), physical (distinct schema objects), and security (still open until we introduce a separate execution identity — which we documented rather than pretended)."

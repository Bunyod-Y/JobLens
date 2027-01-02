# Phase 6D mock Gold contract

The integration entry points are data_platform.gold.gold_service.build_gold(run_id, spec=None)
and is_gold_ready(run_id). The first call requires a BuildSpec from gold.context.
Recovery takes the same run ID and restores the frozen spec without new parameters.
The snapshot ID is gold_ followed by the canonical UUID hex of the logical run.

## Independent test surface

Pure Spark transformations live in data_platform.gold.datasets. They accept synthetic
Spark DataFrames in the existing Silver and metadata shapes. They perform no I/O.
Only the service may select authorized inputs and write Delta tables.

- eligible(postings, spec) selects the active analytical population.
- job_explorer(population, skills, spec) returns cards.
- filter_options(cards, labels) takes a DataFrame of facet, value, label.
- homepage_metrics(population, spec) counts distinct current keys and companies.
- skill_demand(population, skills, skill_ids, spec) takes a skill_id DataFrame.
- salary_statistics(population, spec) returns segmented benchmarks.
- market_trends(history, observations, spec, complete) separates the two event clocks.
- source_coverage(spark, spec, evidence) returns a single operational row.
- spec is a gold.context.BuildSpec bound to a run via spec.bind(run_id).

## Schema contracts

See data_platform/setup/13_create_gold_tables.sql, 14_gold_build_inputs.sql and
15_gold_test_twins.sql for complete column lists, types and nullability. Each key
starts with snapshot_id. The remaining business key columns are as follows.

| Dataset | Additional key columns |
|---|---|
| job_explorer | posting_key, with a second unique key on row_id |
| filter_options | facet, value |
| homepage_metrics | scope_id |
| skill_demand | period_start, period_end, country_code, role_id, skill_id |
| market_trends | metric_date, country_code, role_id |
| salary_statistics | period_start, period_end, country_code, role_id, salary_currency, salary_period, salary_is_predicted |
| source_coverage | source_id, scope_id |
| gold_build_inputs | input_key |

All input evidence is internal. No Phase 7 export, public metrics or source calls.

## Driver and QA handoff

Use a fresh canonical UUID string for each logical run. Example parameters for a
synthetic test with matching upstream evidence follow. No live source is allowed.

```python
from data_platform.gold.context import BuildSpec
from data_platform.gold.gold_service import build_gold, is_gold_ready

spec = BuildSpec(
    bronze_run_id=bronze_id, silver_run_id=silver_id,
    as_of_at="2026-03-01T00:00:00Z",
    period_start="2026-02-23", period_end="2026-03-01",
    dictionary_version=1, source_id="mocksource",
    country_code="GB", role_id="data_engineer",
    planned_pages=1, source_reported_total=10, stable_total=True,
)
# Only in an authorized test session with corresponding synthetic evidence.
result = build_gold(gold_run_id, spec)
ready = is_gold_ready(gold_run_id)
# After capture, the same identity restores the saved context.
replay = build_gold(gold_run_id)
```

The initial plan fields must come from the authoritative synthetic adapter plan.
They are assertions supplied by a trusted test harness. Phase 5 does not persist
this entire plan. Omission yields UNKNOWN. Never infer a total from retrieved rows.
Only fully successful unique contiguous page numbers starting at 1, a matching
Bronze checkpoint spanning the whole requested UTC period and exact totals qualify.
Retries, offsets, gaps, unstable totals and mismatches are conservative failures.
Hourly window boundaries matter. A seven-day lookback ending during a day, such as 00:30 UTC, does
not cover seven complete calendar days ending at the preceding midnight.

## Input and permission boundary

Use the existing environment resolver in test mode and an active UTC Spark
session. Keep all three switches false and the approved request counter zero.
A snapshot covers one synthetic source, one country and one role. Permitted
fixture IDs are mocksource, mock and test_publisher. Do not mix populations.
The complete seven-table build requires INTERNAL_TRANSFORMATION, INTERNAL_ANALYTICS
and HISTORICAL_RETENTION. A missing operation right blocks the whole build.
The pilot scans full history, so finite retention requires a separately bounded
implementation. No source data can become public through this path.

The shared resolver evaluates the entire source and operation history. It
compares UTC epoch microseconds using inclusive starts and exclusive ends.
Naive caller times are interpreted as UTC. Only one active APPROVED record
with evidence and attributable identity grants. All other outcomes deny.
Gold independently filters the full history by source, operation and effective
instant, requires exactly one active row with evidence, and compares the grant
ID and version to the shared result. A second active row is sufficient to reject.
The check applies at the cutoff and again against current permissions. Never seed real-source permissions.

## Input inventory and recovery

A persistent, non-expiring writer guard serializes all mock Gold writes. Keep
scheduler concurrency at one as a secondary precaution. Input version sweeps
only detect changes during capture. They do not arbitrate writer ownership.
Use an isolated fixture namespace with no stale in-progress runs in its scope.

Before capturing versions, require successful Bronze and Silver runs in sequence,
matching scope and all expected upstream checks. Reject concurrent, stale or
unfinished competing runs. An empty scope has a narrowly bounded no-op case.
Silver can return SUCCESS before SL checks when it has no events. Allow zero SL
results only when both successful runs have zero records_received, all Bronze
checks passed, the authoritative mock plan and complete request/checkpoint
evidence prove a stable zero total, and the scope contains zero Silver rows,
skill relationships or observations. Partial SL evidence cannot qualify.
Without successful request evidence the service returns UNKNOWN coverage or
blocks the upstream barrier. An empty result alone proves nothing.
Do not use a Silver watermark as proof of completed input processing. A later
overlap replay may legitimately preserve that watermark.

Pin three Silver inputs and ten metadata inputs. Compare two version sweeps and
table IDs across the capture window, including the pipeline run ledger. All
business reads use versionAsOf. Live grants are an additional veto. Exclusive
provisioning and coordinated upstream writers are prerequisites. Retain Delta
history through the recovery horizon. Never fall back to current inputs when
a pin is unavailable.

The inventory uses one insert-only MERGE for all 13 dependencies. context_json
contains canonical BuildSpec, policy, barrier times in microseconds, upstream
transformation version, grant IDs and versions, table identities and pins.
The digest covers the entire context. Exact expected keys, rows and cutoff are
checked on readback. Conflicting parameters or a missing inventory on a bound
run block recovery. A crash before the inventory transaction requires resubmitting
the initial spec. No business rows can have been written by that point.

A snapshot-scoped MERGE replaces only that running build's candidate rows.
The previous snapshot stays untouched. Verify the exact persisted multiset
against each deterministic candidate. Ten critical Gold records cover seven
outputs, inventory, upstream and authorization. INFO evidence counts excluded
cards and otherwise valid salary rows lacking prediction classification.
A proven critical failure is terminal. A failed evidence write or crash leaves
no readiness. Retry against the same pins after safe ownership recovery. Investigate unresolved
RUNNING rows before starting another build. Never bypass the guard.

Internal readers must call is_gold_ready and filter by the bound snapshot ID.
Success requires the successful Gold run, complete consistent input inventory,
matching BUILDING registry ownership, current grants and all critical records.
BUILDING is intentional until the separate export lifecycle. No public pointer,
export validation, VALIDATED or PUBLISHED state is produced here.

## Phase 6F-A writer contract

Script 16 proposes one additional operational table, exclusively in test.
The existing seven business schemas and gold_build_inputs are unchanged.
Provision joblens.test.metadata_gold_writer_guard once under exclusive
administration. The CTAS initializes the only row atomically. The row contains
resource STRING ('gold'), generation BIGINT, owner STRING (attempt token),
run_id STRING and acquired_at TIMESTAMP. The last three columns are nullable
together. Never replace the table or append rows. Restrict write access to
the cooperating Gold writer. Do not cache guard reads.

A fresh attempt compares and updates the free slot at the previous generation,
increments the generation and records a random token plus the logical run ID.
It verifies the same Delta table identity and the exact acquired row before
writing. Missing, duplicate, invalid or non-Serializable guard state blocks work.
Same-run replay of a successful build is read-only. Readiness requires the
writer of that run to have released ownership. A different run building a
new snapshot does not hide a previously completed snapshot.

The conditional update relies on serializable write conflicts on a pre-existing
Delta row. It is not a distributed transaction across the output tables.
Do not infer real Delta support from local SQL simulations. Test two independent
sessions, commit conflicts, stale readback, interrupted writes and terminal
replay before relying on the guard. No fallback to a process lock or scheduler
flag is supported.

### Interrupted ownership

**For the nightly job use `tools/ops_recover.py` and [operations.md](operations.md).** The
tool demands the proof of step 2. After the release the same job run must be repaired:
that continues the build with its original UUID. Never resume it by hand, because its
guard would then look like the guard of the night. The steps below are for a build
outside the nightly job.

1. Stop admission of new writers. Record table ID, token, generation, run and
   permanent state. A timeout alone never authorizes takeover.
2. Confirm the old executor and every outstanding command have terminated,
   including remote SQL statement execution. Leave the guard occupied if uncertain.
3. With Driver approval, release only that exact table ID, run, generation and
   token using the conditional Claim.release operation. Never reset the generation.
4. Check the free slot and restore admission. Resume an interrupted RUNNING
   build with its original UUID and pinned inputs. A successful terminal replay
   only verifies readiness. Use a new UUID for a terminal failed or blocked run.

No guard table has been provisioned during local development. The public
service refuses to mutate Gold without it.

## Antigravity local handoff

Use Python 3.12.10, standalone PySpark 4.1.1, Zulu Java 21.0.13 and an IANA
timezone database available to Python. Run from this Gold worktree in a fresh
PowerShell session without remote Spark or Databricks settings.

```powershell
$env:JAVA_HOME = "$env:TEMP\jl-review-79876083\runtime\zulu21.54.201-ca-jre21.0.13.1-win_x64"
$env:PYTHONUTF8 = "1"
& "$env:JAVA_HOME\bin\java.exe" -version
python -B -c "import pyspark,sys; print(sys.version, pyspark.__version__)"
python -B -W ignore::ResourceWarning -m unittest discover -s tests/gold_core -v
```

This Java path is machine-local temporary storage. Substitute an installed
Java 21 home if it disappears. The tests use local[1], loopback Spark, native
SQL expressions, in-memory views and temporary SQLite for competing updates.
They do not execute notebook workloads. For independent service simulations,
model the singleton guard as well as the existing registry and pinned inputs.
Use the public service for writes. Direct calls to writer helpers need active
ownership. The transformation functions are still independent of the guard.
Multi-source builds and cross-source denominators remain future work.

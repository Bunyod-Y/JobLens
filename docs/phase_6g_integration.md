# Phase 6G local handoff

The scope is a single mock source, country and role. The Gold API is documented in
[Gold architecture](gold_architecture.md) and [table definitions](gold_table_dictionary.md).
The original QA reproductions and pending-case IDs remain in commit
517e55b4be7a770b3bf1fc312753cb3771a4dda7. Inspect the integration changes with
`git diff ee576c9299314325984978ee54e71a2f6e13e804 HEAD`.

## Population contract

Use a pinned successful upstream inventory and UTC [start, end) reporting days.
Require matching live and pinned authorization before aggregating any source.
Count distinct source-scoped posting keys. Reject duplicate current rows.

| Dataset | Eligible rows and reconciliation |
| --- | --- |
| homepage_metrics | Full current analytical population through cutoff. Count distinct nonblank normalized companies excluding unknown. Compare posting count with current distinct keys. |
| job_explorer | Current displayable cards only. Validate required fields and links, deterministic millisecond timestamp order and zero-based row IDs. Record display exclusions. |
| filter_options | Expand only displayed card facets. Compare membership both ways by row ID, facet and value. |
| skill_demand | Restrict current keys to the publication window before joining pinned current skills. Include zero-skill keys. Check each denominator against distinct period keys. Match the pinned dictionary version. |
| salary_statistics | Same publication window, valid positive ordered salaries only. Compare distinct keys per currency, payment period and prediction flag. Record unknown prediction exclusions. Suppress all quantiles below ten. |
| market_trends | Historical day spine for the reporting window. Attribute to the earliest Silver state through cutoff if active in the role. Use pinned current publication time and minimum authoritative observation time as separate clocks. Current publication dates are not reconstructed historical facts. No historical skill inference. |
| source_coverage | Compare the retrieval plan, checkpoint window, manifest pages and source totals for the requested scope. Complete empty evidence permits zero. Missing evidence stays UNKNOWN and blocks readiness. |

Expect exact candidate versus readback equality within a snapshot. Never equate
retrieved records to card counts or all current keys to publication-period counts.

## Antigravity independent review

Use a fresh local PowerShell process on the integration checkout. Verify the HEAD
from the Driver handoff and a clean status. Do not use the old QA checkout as
PYTHONPATH. Use Python 3.12.10, PySpark 4.1.1 and the local Zulu Java 21 runtime.
No package installation, remote session, external requests or database access.
Run each group in its own Python process with an empty temporary working directory.

```powershell
Set-Location D:\JobLens-phase-6-gold-integration
git status --short --branch
git rev-parse HEAD
if ($env:SPARK_REMOTE -or $env:DATABRICKS_RUNTIME_VERSION -or $env:SPARK_CONNECT_MODE_ENABLED -or $env:PYSPARK_GATEWAY_PORT) { throw 'Standalone only' }
$root = (Get-Location).Path
$env:JAVA_HOME = "$env:TEMP\jl-review-79876083\runtime\zulu21.54.201-ca-jre21.0.13.1-win_x64"
& "$env:JAVA_HOME\bin\java.exe" -version
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYTHONUTF8 = '1'
$env:PYTHONPATH = "$root;$root\tests\review"
$scratch = New-Item -ItemType Directory -Path (Join-Path $env:TEMP ([guid]::NewGuid().ToString()))
Set-Location -LiteralPath $scratch.FullName
$groups = @(
  "discover -s $root\tests\gold_core",
  'tests.gold.qa.test_gold_core_pending_integration',
  'tests.gold.qa.test_gold_codex_interface_adapter tests.gold.qa.test_gold_qa_oracle tests.gold.qa.test_p0_reproductions',
  'tests.gold.qa.test_spark_runtime_checks',
  'tests.silver.test_silver_utc_timestamps tests.silver.test_skill_matcher_v2',
  'test_bronze_reliability',
  'test_phase_51_integration test_phase_51_unified',
  'tests.silver.test_dictionary_reproducibility'
)
foreach ($group in $groups) {
  $modules = $group.Split(' ')
  python -B -W ignore::ResourceWarning -m unittest @modules -v
  if ($LASTEXITCODE) { throw "Review failed in $group" }
}
Set-Location $root
git status --short
```

Review the output for skips even on exit zero. Independently recompute F1 for
test_publisher alone (4 current, 2 display, 3 in the June 9 UTC period, 1 SQL
posting in that period). F1 pub_beta maps to a separate mock scope. Compare F2
advertised annual GBP quartiles 51250 / 62500 / 73750 with the nine-row suppressed
predicted segment. Challenge revoked and ambiguous grants, guard token replacement,
duplicate current states, missing pins and exact effective boundaries. Return case
IDs, observed values, exceptions and evidence for discrepancies to the Driver.

## Evidence limits

The 46 GL cases and two adapter bindings now have executable local assertions.
Two additional tests check caller compatibility and cohort separation. Separate
the 15 oracle tests, three adapter reference tests and P0 characterization from
implementation results. P0-1, P0-2 and P0-4 preserve V1 limitations. The original
P0 SQL doubles rejected parameter binding. The original JVM date expression kept
the session-local date. The new check requires rejection of non-UTC sessions and
verifies the actual UTC bucket. Matcher V2 is experimental and disconnected.
No seed, parent rollup, constraint migration or reprocessing is authorized.

Runtime evidence remains outstanding. Do not run the following without separate approval.

- Replay a complete empty build and a quarantined posting through real test Delta. Verify first observation, manifest coverage, registry, DQ, guard and readiness.
- Check version-pinned reads after head drift, missing versions and replaced tables. Compare all seven readbacks and all 13 dependency records after a role change.
- Inject real interrupted writes and uncertain outcomes across the lifecycle. Confirm prior snapshots remain immutable and terminal replay makes zero writes. A retained guard requires confirmed writer shutdown and operator review before recovery.
- Race two independent writers on the same pre-existing Serializable Delta singleton. Verify token, table identity, generation and stale-writer rejection. SQLite contention and local mock SQL cannot prove distributed exclusion.
- Verify production counters independently under approved monitoring. Local routing checks do not measure production rows. Rerun BR01–35, REC01–02 and SL01–40 only in the authorized isolated environment.
- GL22 checks the absence of public output and local suppression. Cross-release differencing is a future review. No public output or exporter is included.

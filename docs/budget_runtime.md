# Budget validation on isolated Delta tables

## One campaign, after Driver authorization

Use a fresh PowerShell process, the approved feature commit and the existing
DEFAULT serverless Connect environment described in
[Databricks operations](databricks_agent_operations.md). Confirm the intended
workspace and permission to create, alter, write and drop owned test tables.

~~~powershell
Set-Location <checkout of the approved commit>
& "$HOME\.venvs\joblens\Scripts\python.exe" -B -m tests.runtime_campaign.budget --run-isolated
~~~

Plan for **3–8 minutes** of elapsed serverless session time. This is a
planning estimate for one startup, two tiny tables, roughly 80 remote
operations and cleanup. It includes allowance for multi-second reads and
writes based on the operations guide. Cold starts, contention and throttling
can extend it. No measured duration or DBU estimate is available.

The command prints a random suffix, creates only
`joblens.test.budget_probe_<suffix>` and `joblens.test.manifest_probe_<suffix>`
and drops confirmed creations on exit. No shared table migration, job launch,
warehouse, provider API or deployment is involved. A killed process or
uncertain DDL can leave fixtures. Check ownership against that invocation
before removing either exact name. Never clean by prefix.

Require exit code zero and the final campaign PASS after cleanup. Retain
the commit, case summaries and elapsed seconds. Stop on failure and inspect
the failing boundary before any repeat. Cases share one session and seed.

- Migrate populated legacy rows. Unowned holds block writes and recovery,
  preserve consumption and leave PENDING intact. Repeat migration with
  live evidence and verify every row is unchanged.
- Synchronize two callers after their reads across two windows. With one
  remaining daily slot only one distinct key may win. With room for both,
  the same key still wins once. Check both stored maps and both counters.
- Discard the acknowledgement after a real reservation MERGE completes.
  Verify one retained hold, no dispatch, no duplicate and no foreign release.
- Recover a separate F02 hold without touching the first. Interrupt after
  consumption before dispatch. Recovery must retain that charge, skip the
  old attempt and complete one freshly charged request.
- Use the nightly synthetic MockAdapter and Bronze config with a private
  identity and page size 50 to fit one page. Run lifecycle and eligibility
  are stubbed. Manifest and budget operations use Delta. Stop at F03 before
  Bronze persistence. This does not validate a complete scheduled night.

## Existing tables require a separate rollout decision

Drain all old writers and recovery processes. Under separate approval invoke
`data_platform.setup.budget_migration.migrate(spark, table)` with exactly
`joblens.test.metadata_api_request_budget` first. The production target
`joblens.metadata.api_request_budget` is outside this campaign. The function
adds the nullable map once, checks its type and returns False on a compatible
repeat. After an unknown DDL outcome inspect the schema with a fresh session
before proceeding. Setup 04 alone cannot upgrade an existing table.

No legacy evidence is synthesized. Keep historical consumption charged.
Compare each reserved total with the sum of its explicit held counts.
Any mismatch freezes transitions on that identity. Missing evidence for a
pending attempt stops recovery. Preserve counters and the manifest for
operator reconciliation. Even an apparently unsent legacy hold can hide a
sent request. Without independent proof keep the allowance unavailable.
Do not restart old writers alongside the new ones or replay legacy attempts.

## Growth and contention

Each distinct attempt adds one entry per window, including released attempts.
For a 36-character run ID and an 11-character page ID, a compact JSON sample
with one consumed entry is 77 bytes. At 10,000 attempts that is roughly
0.77 MB per window as JSON, excluding Delta storage, history and client
overhead. The map has no automatic expiry. Each transition reads, checks
and rewrites the map, so per-write work grows with retained attempts.
Writers sharing a window compete for the same Delta row. Keep a single
writer per identity for normal operation. Conflicts may deny capacity.

Keep all holds, unresolved outcomes and terminal keys while replay or delayed
retries remain possible. Never clear keys on a counter reset alone. No
automatic pruning is included. Before sustained use define a replay cutoff,
fence old writers and archive closed windows with durable duplicate protection.
Measure map size, MERGE latency and conflicts before increasing concurrency.
If growth or contention becomes material, evaluate a separate attempt ledger
with atomic quota enforcement.

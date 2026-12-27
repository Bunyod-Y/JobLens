# Phase 5.1 Databricks validation

Use this runbook after Driver approval for test execution. The targets for this
validation are the existing `joblens.test` tables. Keep the source adapter
synthetic and use a unique run tag, isolated scope, and fixture budget identity.
The production migration blocks are reserved for a separately approved rollout.

## Migration order

1. Pause writers to the test tables. Confirm the session can see the two test
   tables in `joblens.information_schema.columns` and can perform the approved
   schema changes. Confirm each target resolves under `joblens.test`.
2. Run the first complete `BEGIN … END` block in
   [migration 11](../data_platform/setup/11_observation_order_migration.sql).
   It adds nullable `observation_order INT` and fills only null positions with
   one matching Bronze version and a nonnegative integer position. Verify rows
   with missing, conflicting, or malformed evidence still have null positions.
3. Run the first complete block in
   [migration 12](../data_platform/setup/12_dictionary_reference_time_migration.sql).
   It adds nullable `dictionary_reference_time TIMESTAMP`. Verify existing run
   rows are unchanged. An old dictionary version or run start time alone cannot
   establish the chosen reference time.
4. Repeat both test blocks. Expect the schema guards to skip the DDL and the
   migration 11 backfill to update zero additional rows. Submit each block as
   a single SQL script. The repository setup splitter treats semicolons
   inside blocks as statement delimiters.
5. Start the unified writer on the synthetic scope after both columns and
   their types are verified. Record the fixture run IDs, starting counts,
   checkpoint, and migration history entries for comparison.

## P0 validation

| Scenario | Expected result |
|---|---|
| Bronze rejection persistence and replay | Same pre-Bronze IDs and row count after replay, null Bronze references, and preserved rejection evidence. A controlled evidence failure leaves the checkpoint unchanged. |
| Historical Bronze replay | A historically unchanged observation stays unchanged after a newer Bronze version. No extra Bronze version is written. A stored observation position conflict blocks replay. |
| Same-timestamp Bronze and Silver | Bronze retains all events and the helper, targeted reconciliation, and rebuild select the same winner. Silver emits positive, contiguous intervals from consolidated events. At zero overlap a late event equal to the watermark is included, and the checkpoint remains unchanged when the maximum is unchanged. Include a run with a Spark session timezone different from the client timezone. |
| Mixed quarantine | Pre-Bronze rows remain independent. Silver converges by persisted rejection ID and reconciles only linked rows. Duplicate rejection IDs cause the DQ check to fail. |
| Pinned dictionary crash and retry | Start with an explicit historical time, crash after pinning, and retry the same ID with omitted overrides. Durable reference time and versions remain identical. Role and skill output use the pinned dictionary context, including the convergence pass. Conflicting overrides fail before transformation writes. |
| Legacy in-flight run | A running row with an incomplete dictionary context fails before eligibility or transformation. Legacy observation ties without authoritative position evidence also fail closed. |

Use one short-lived test session, a handful of synthetic postings, and a
single tagged fixture set. Run the targeted paths above before broader suites.
Use scoped counts and DQ for the affected keys. Inspect the Spark plan if
a small fixture causes repeated joins or high driver memory use. Run the existing full
Bronze and Silver integration suites only after P0 passes or when a failure
requires wider diagnosis.

## Stop and recover

Stop if a resolved table is outside `joblens.test`, migration re-application
changes data, an unknown historical value is filled, DQ unexpectedly fails,
the watermark regresses or unexpectedly advances, or replay changes row counts
or dictionary context. Capture the last completed run step, migration history,
run ID, DQ evidence, and current checkpoint before restarting.

If a test migration stops partway, inspect the column and existing values, then
rerun that same test block after correcting the issue. For a failed write with
complete context, use the same logical run ID in recovery mode once the cause is
resolved. If legacy context is incomplete, retain the run and its evidence for
Driver review. Resume it only with independently verified original context, or
start an approved replacement run after checking partial output and checkpoint
state. Keep production rollout gated on Driver acceptance of the test evidence
and a separate cutover approval.

## R10 helper MERGE validation and recovery

Validate the patched writer against the existing Delta schemas in
`joblens.test` before resuming either interrupted run. Use a fresh synthetic
posting and confirm a normal ingestion run actually updates an existing helper
row with a changed payload. A recovery-only run exercises the targeted helper
path and cannot replace this check. Confirm same-hash newer lineage repairs,
older rows leave the helper unchanged, equal timestamps and positions resolve
by run ID, and exact replay retains the existing helper row and update time.
Check equal-position hash drift separately. Use a disposable test-only Delta
fixture for null target values if required because the normal helper DDL
declares those fields non-null. Verify both normal and targeted writes see the
same winner as the read-only rebuild comparison.

After Driver approval, identify both original logical run IDs in the two failed
test-job outputs. For each, record `pipeline_runs` status and `started_at`, the
original fixture and config, request outcomes and budget counters, and the
current Bronze, helper, observation, rejection, and checkpoint state. Treat the
failure as an F04-like interruption only after confirming any persisted effects.
A failed helper transaction can leave Bronze versions durable while the helper
remains stale. Confirm the failure did not advance the checkpoint.

For recoverable `RUNNING` rows with the original deterministic fixture intact,
process them one at a time in original start-time order. Use the same IDs,
adapter data, scope, and budget identity, with failure injection disabled.

```python
run_ingestion(original_adapter, original_config, run_id=original_run_id,
              run_mode="RECOVERY")
```

Before proceeding to the second run, confirm the first completed with no
critical Bronze DQ failure, no duplicate Bronze versions, observations, or
rejections, no additional charge for completed requests, and no checkpoint
regression. A newer checkpoint that already covers the window stays in place.
Save the post-recovery counts and the helper's winning hash, run ID, timestamp,
and position for the affected keys. Repeat the checks for the second run. Stop
for review if either run is terminal, its fixture cannot be reproduced, its
durable state differs from the execution evidence, or a retry fails. Existing
run rows and evidence stay in place.

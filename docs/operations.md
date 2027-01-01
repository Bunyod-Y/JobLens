# Nightly monitoring and response

Test environment only. The schedule is paused, see the
[Phase 9 closure](phase_9_closure.md). The closing task of the nightly job
records the health of each night. Setup script 20 is applied. Nothing here
configures alerts or authorizes a repair.

## Operator check without compute

From the repository root, use the [dedicated SDK environment](databricks_agent_operations.md)
and an explicitly approved profile. After approval to read the workspace, run

```powershell
& "$HOME\.venvs\joblens\Scripts\python.exe" tools/ops_status.py --profile <name> --expect-paused
```

Replace `<name>` with the profile name. Omit `--expect-paused` only when the
schedule should be active. This is an on-demand check. The operator should run
it after the expected finish even if no alert arrives. A missed start cannot
run its own health task. The checker reads Jobs and downloads one file through
Files. It cannot start a warehouse, submit work, repair a run or edit a guard.

* Exit 0 means OK. Exit 1 means WARN or UNKNOWN. Exit 2 means CRITICAL.
  Each finding is printed separately. Worst first in severity is CRITICAL,
  then WARN, UNKNOWN and OK. An unavailable check never clears another alarm.
* A schedule mismatch, active schedule without a start in 26 hours, active run
  over 6 hours, or unsuccessful last completed result is critical. A newer
  queued run can coexist with an older active run. The last result describes
  the last completed run, which can differ from the latest health report.
* A missing or blank failure alert address or report older than 26 hours warns. The
  operator escalates to the Driver. Deployment owners configure notification
  addresses only in private overrides as described in [deployment](orchestration.md#7-deployment).
  Never commit addresses.
* Missing or ambiguous job, missing file, timeout, access denied or invalid
  evidence means UNKNOWN. Verify the workspace, profile, permissions and task
  outcome. An empty successful run listing with an active schedule is a missed
  start. Snapshot time remaining is recomputed against the local UTC clock.
* **The snapshot line describes the last recorded night, not the present.** After
  a revocation or rollback the check can still report OK and a snapshot that
  expires later. Seen on 2027-01-01. Query the registry to learn what is live
  now, see [reading the state](durable_publication.md#reading-the-state).

## Nightly checks

| ID | Evidence and decision |
| --- | --- |
| H01 | The requested execution, scope and job run must match. COMPLETE passes. FAILED and INTERRUPTED are critical. Other outcomes lack final success evidence. |
| H02 | Admission owned by a different job run or held over 6 hours is critical. |
| H03 | A held Gold guard requires an open night with its Gold run still CREATED or RUNNING. A terminal owner or no matching open night is critical. |
| H04 | Any CREATED or RUNNING run over 6 hours in a configured source and country is critical. Age starts at start time, falling back to creation. |
| H05 | Failed CRITICAL checks of the recorded stage runs and unreviewed critical Bronze failures are critical. A failed WARNING warns. Required stage checks must be present once and pass. |
| H06 | Checkpoint window end older than 26 hours warns, over 50 hours is critical. |
| H07 | Incomplete Gold coverage for this scope, snapshot and input runs is critical. A missing coverage row is unknown. |
| H08 | No PUBLISHED test snapshot or an expired one is critical. Less than 6 hours remaining warns. Multiple live rows are ambiguous. |
| H09 | A held publisher guard without a matching publication is critical. A matching publish holder, open night and VALIDATING or VALIDATED test record indicate work in progress. |
| H10 | More than 30 minutes from execution creation to last update warns. Use observation time for OPEN. This includes time between repairs. |

Missing or unreadable evidence is UNKNOWN. A missing package A table is
reported as `not provisioned`. A successful registry read with no live row
is distinct from a missing table. H09 is a final-task consistency check.
Registry state alone cannot prove worker liveness. Maintenance operations
can also hold the publisher guard. Never use age or a health finding as
authority to release ownership.

H01 classifies known codes as INTERRUPTED, QUALITY, PERMISSION, SOURCE,
EVIDENCE, PUBLICATION or OPERATOR. A stage error refines a generic failure.
UNCLASSIFIED requires investigation. These labels guide triage and grant no
permission to retry.

## Response

The operator preserves the private evidence and alerts the Driver. The Driver
approves interventions. The stage owner diagnoses the cause and verifies
recovery. Follow the [orchestration operator runbook](orchestration.md#6-operator-runbook)
for repair parameters and review procedures.

1. **Failed night.** Inspect the first failed task and match the execution and
   stage IDs. Confirm the previous snapshot is still usable. Resolve quality
   or permission failures before any repair. A critical Bronze failure needs
   explicit review. See [Bronze recovery](ingestion_recovery.md) and
   [Silver recovery](silver_recovery.md).
2. **Held guard or interrupted night.** Stop competing starts. Preserve
   ownership and check the original job, repairs and outstanding statements.
   Prefer an authorized same-run repair. Follow [Gold interrupted ownership](gold_architecture.md#interrupted-ownership)
   or [publisher ownership](snapshot_publisher.md#7-ownership) as appropriate.
   Never clear guards manually.
3. **Refused takeover.** Wait for proof that the job and all statements ended.
   An API failure, missing evidence or elapsed time cannot prove termination.
   Follow [execution states and proof requirements](orchestration.md#4-execution-states)
   for the narrow cases allowing an operator statement.
4. **Quota exhausted.** Use the local checker only. Do not retry the same day.
   The next day check the guards first, then the unfinished runs, termination
   evidence and snapshot expiry before requesting recovery approval.
5. **Publication failure.** Preserve the last usable pointer. Check expiry,
   registry state and ownership with the publication owner. Do not promote an
   unverified snapshot or bypass authorization. Follow [publisher recovery and revocation](snapshot_publisher.md#6-rollback-revocation-and-enforcement).

## Integration and evidence

`close_night` in `data_platform/orchestration/stages.py` settles the night and
then calls `evaluate` and `record`. It is the end of the closing task and not a
task of its own: Databricks judges a job run by its last task, so a separate
health task that succeeds would hide a failed night.

* The failure of the night stays the reported failure. A health problem is
  attached to it as a note.
* That failure is printed before the health is recorded, and the health has at most
  ten minutes of the 30 minutes of this task. A statement or volume that does not
  answer therefore neither hides the failure nor prevents the retry of the task.
* A replay of a complete night by another job run records nothing: the existing
  report stays the one of the job run that owns the night. A refused second start
  of a night records the known outcome under the owner's job run ID.
* If only the health fails, the task fails with `HealthNotRecorded`. The night
  itself stays `COMPLETE`.
* After recording, the table row and `latest.json` are read back and compared.
  The message and the task output name the parts that were found.
* Monitoring reads after closure. It starts no recovery, releases no guard, and
  no decision of the orchestrator reads a health report. H09 describes the
  publisher guard and is not proof that a publisher ended.

Use the existing job session. Findings are data. Propagate evaluation and
recording failures and preserve the earlier task outcome. Evaluation issues at
most nine SELECT statements, one per source. It cannot see an atomic snapshot
across tables. The report carries schema version 1, UTC evaluation time,
scope, execution and job run IDs, overall status and checks.

Each record call appends one row to `joblens.test.metadata_operational_health`,
writes a UUID-named JSON archive and finally overwrites `latest.json` in
`/Volumes/joblens/test/operational_health/`. These three writes are separate.
If one fails, inspect the row and files before a retry. A retry creates a new
observation. Keep evidence private. Do not copy raw exceptions, permission
evidence, tokens, contact details or posting data into reports or Git.

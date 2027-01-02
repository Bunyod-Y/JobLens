# Operating the nightly job

Test environment only, synthetic data, no public output. **The schedule is active. A
pause that you do not know of is an alarm.** Sections 1 to 5 are for the operator, who is the project owner. They need no
knowledge of the code. Sections 6 and 7 are policy. The rest is reference.

* **Operator:** looks every morning, repairs and starts within the limits below.
* **Driver:** approves everything that section 4 marks with *Driver*.

Times are Tashkent time. A night starts at 05:30 and publishes at about 05:48. Its
snapshot expires 30 hours later, at about 11:48 the next day. **If a night fails,
at most about six hours remain before no snapshot is live.** That is a gap in a test
environment and never a reason to skip a check or an approval.

**Not proven on Databricks yet:** `ops_recover.py` has only been tested offline. With this
version, a repair of a job run, a start by the schedule, the success mail and the pause
command have not been seen there either. Durations of repairs and of `inspect` are estimates.

## 1. Every morning at 08:30, two minutes

1. **Did the success mail arrive?** Look in the spam folder too. No mail means that
   something needs attention, even if nothing else says so.
2. Run the check. It starts no compute. Open PowerShell 7 in the repository folder:

```powershell
& "$HOME\.venvs\joblens\Scripts\python.exe" -B tools/ops_status.py --profile DEFAULT
```

| It says | Do |
| --- | --- |
| `OK`, and the success mail arrived | Done |
| `OK`, but no success mail | Go to section 2. If `inspect` says `Nothing to do`, start nothing and tell the Driver the same day that the mail is missing |
| `UNKNOWN client unavailable` or `UNKNOWN Jobs unavailable` | Sign in with `databricks auth login --profile DEFAULT` and check again. UNKNOWN is not OK |
| `CRITICAL unexpected schedule PAUSED` or `WARN no failure alert address`, and you know of no planned pause | Go to section 2 first. **Then call the Driver with the result in any case.** `inspect` does not judge these, so its `Nothing to do` does not settle them. Run this check again after the answer |
| `WARN stale health` | Go to section 2, then run this check again. If the warning is gone after a repair or a new night, mention it in your report to the Driver. If it stays, call the Driver |
| Anything else | Go to section 2 |

Once a week, write down the result and the duration of the seven nights, and the number of
nights since the activation.

While the schedule is paused on purpose, add `--expect-paused`. If nobody can look for
more than three days, pause the schedule first, section 4.6.

## 2. When something is wrong

**Always start with `inspect`.** It finds the first cause, also when several later
nights failed only because of it. It reads and never writes. It needs one to two
minutes of compute.

```powershell
& "$HOME\.venvs\joblens\Scripts\python.exe" -B tools/ops_recover.py --profile DEFAULT inspect --start-compute
```

Look for `Next step:` near the end. **Find the text after it in section 3 and do only what
stands there.** Decide by that text alone, also if another row seems to fit. An error
message that names an *ownership runbook* means this page.

When you are done, run `inspect` again. The case is closed when it says `Nothing to do`.
That also holds when only an older night was repaired and the nights after it never ran.
**Do not start those.** Missed nights are not made up. The next scheduled night brings
current data.

These lines may stay until the next night although the case is closed:

* `scheduled start missing`, also in the output of `inspect` itself
* `last FAILED`, if the newest run was only refused because of an older night. If its
  first failed task is `close_execution`, call the Driver: the health was not recorded
* `H10 WARN` after a late repair, or after a night that only took longer than usual
* `H06 WARN` or `H06 CRITICAL` after the repair of an older night, because its data is old.
  If it is still there after the next scheduled night, call the Driver
* `snapshot expired`, if you wait for the next night because `inspect` says
  `Nothing blocks the next night`, or if an interrupted publication of the day before was
  repaired

They also keep the first word of the check at WARN or CRITICAL. Any other alarm that
stays: call the Driver.

## 3. What `inspect` says and what to do

*You* means that the operator may do it once a day without asking. *Driver* means: ask
first and wait for the answer. An error code can stand in front of the text, for example
`silver_blocked. Fix the cause first`. Skip it, except for `gold_not_ready`.

**Before you repair or start anything, read the message of the first failed task.** If it
speaks of a missing right, or you cannot tell what it means, run none of the printed commands
and call the Driver. This counts more than the table and more than every error code, see *A
missing right is always a stop* in section 5.

| `Next step:` says | Meaning | Who decides | Do |
| --- | --- | --- | --- |
| `Nothing to do` | The night is complete and its snapshot is live | | Nothing |
| `Wait, then run inspect again` | A run is still active, or Databricks gives no answer | | Start and cancel nothing. **If `Next step:` is the only line, nothing was read and waiting does not help:** check that the command begins with the full path of `python.exe`, sign in again as in section 1 and run it once more. Otherwise wait 15 minutes and run `inspect` again. A run that waits for compute is still active. If it is still active at 10:45, or there is still no answer, call the Driver |
| `Fix the cause first` | The night stopped for a reason that a repair does not remove. **If `inspect` also lists an unfinished run of `gold`, waiting does not help** | **Driver**, unless you know that the cause is already **fixed** | Section 4.1, or wait |
| `Repair the same job run` | The night stopped. Repairing continues it. **If `inspect` also lists an unfinished run of `gold`, the repair is mandatory:** waiting does not help | This morning's night: you. **An earlier night: Driver** | Section 4.1 |
| `Waiting helps only with complete evidence` | The night stopped. **Repair it, do not wait.** A repair needs no proof, also if `inspect` shows `TERMINATED UNVERIFIED`. Section 4.4 is not needed. Only the next night would need the proof. Exception: after the release of the publisher guard you may also wait, see section 4.3 | This morning's night: you. **An earlier night: Driver** | Section 4.1 |
| `gold_not_ready. Repair once` | Gold could not be confirmed as ready. **This code can also hide a publication that was refused because of a right** | You, only for this morning's night and only if the first failed task shows the Gold message in section 5. **Everything else: Driver** | Section 4.1, once |
| `gold_not_ready persists` | The repair did not help. Another one is useless | Waiting: you. Starting: **always the Driver,** because a permission may have changed | Wait for the next night, or section 4.2 |
| `Start today's night` | The night never started, or it can no longer be repaired | You | Section 4.2 |
| `Do not repair a dead snapshot` | Its snapshot can never be published again. **A repair would always be refused** | You. **If the message speaks of a right: Driver,** see section 5 | Section 4.2, or wait for the next night |
| `Nothing blocks the next night` | Nothing is stuck, but the snapshot of the newest night is not live: it expired, was withdrawn, or an older one was restored | You. **After a rollback or a revocation: Driver** | Wait, or section 4.2 |
| `PowerShell 7 dry run` with `release` | **A guard is held. Every later night is refused until it is released** | **Driver** | Section 4.3 |
| `Use record termination` | The end of the old run cannot be proven automatically | **Driver** | Section 4.4 |
| `Inspect Bronze failure` | A critical quality check failed. Every later night is refused until somebody has looked | **Driver** | Section 4.5 |
| `Pause the schedule and call the Driver`, and the line above it begins with `Inspection incomplete` | **The state was not read.** Databricks did not answer, or the compute quota is used up | | Sign in again as in section 1 and run `inspect` once more. Quota used up: section 5, do not pause. Otherwise the next row |
| `Pause the schedule and call the Driver` | There is no safe command for this state, for example because a rollback holds the publisher guard. Section 4.3 is wrong here | You pause, **then the Driver** | Section 4.6. Try nothing else |
| `Call the Driver` | The state is unknown | **Driver** | Try nothing else |

**Latest start without a gap in the live snapshot,** if the night failed this morning: new
night 11:15, repair from Bronze or Silver 11:20, from Gold 11:25, only the publication
11:35. Later is allowed. Then no snapshot is live until the repaired or the next night has
published.

A snapshot expires 30 hours after the **first** attempt to publish it. If a publication was
interrupted yesterday and is repaired today, its snapshot is live only until about 11:48
today, although `inspect` says `Nothing to do`. The next scheduled night closes that gap.

**What happens if nobody acts?** An ordinary failed night is replaced by the next one. A
held guard, an unfinished Gold run, an unproven run and an unreviewed failure stay: every
later night is refused after a few minutes and sends one mail.

## 4. The steps

`inspect` prints complete commands. Copy them as they are, into PowerShell 7. They name
the date, label and `generation` of the night. **Never type or change these values
yourself, and never use *Run now* or *Repair* in the workspace instead.** The line
`PowerShell 7` above a command is not part of it.

If a printed `databricks` command itself reports an error, sign in again as in section 1 and
run `inspect`. If it prints the same step and no new attempt has started, run the command once
more. If it is rejected again, call the Driver.

**One exception:** the printed `release` command begins with `python`. Replace only this
first word, as shown in section 4.3. The plain `python` of the computer lacks the Databricks
packages. A release then answers `Refused: Jobs client unavailable`.

### 4.1 Repair
1. Open the run that `inspect` names after `Job run`, and read the message of its first
   failed task. **It can be older than the run in the mail:** later nights are often refused
   only because of it.
2. If `inspect` says `Fix the cause first`, do not repair until you know that the cause is
   **fixed**. Knowing the cause is not enough. Send the message to the Driver, who has it
   fixed.
3. **Ask the Driver before you repair,** if it is not this morning's night, if the message
   speaks of an authorization, a permission, a grant or a right, or if it is unclear. Only the
   Gold message in section 5 is excepted, once.
4. Run the printed `databricks jobs repair-run` command. If a message asks for a *higher
   generation*: the printed command already contains it.
5. A repair takes 4 to 17 minutes. Then run `inspect` again.

### 4.2 Start today's night
1. If a night failed, read the message of its first failed task. **If it speaks of an
   authorization, a permission, a grant or a right, or if it is unclear, start nothing and
   call the Driver,** see section 5.
2. A missing start is expected only on the day of the activation, before the first 05:30
   start. On any other day, if the check said `scheduled start missing`, open the page of the
   job in the workspace. Is the schedule active, and is there a message? Tell the Driver the same day. If the start is
   missing again the next morning, call the Driver before you start anything.
3. Run the printed `databricks jobs run-now` command.
4. It takes about 18 minutes. Then run `inspect` again.

### 4.3 Release a guard
1. `inspect` prints two commands. Run only the first one, the `release`, with its first word
   replaced. **Never run the repair while the guard is held.** It would fail.

```powershell
& "$HOME\.venvs\joblens\Scripts\python.exe" <the printed command without the word python>
```

   This is a dry run and writes nothing. It prints the approval text, for example
   `RELEASE GOLD GENERATION 7 JOB RUN 123`.
2. Send the Driver the complete output and ask for approval of exactly this text. If it is
   not this morning's night, if you already repaired or started something today, or if the
   message of the first failed task speaks of a right or is unclear, ask in the same message
   for the repair that follows, and send that message too. Without approval of the repair, do
   not run it after the release. **No answer, or a no:** release and repair
   nothing. The guard stays held and the next nights are refused, which does no harm. Ask
   again the next morning. After a no, the Driver says what happens next.
3. After the approval, run the same command again and add the three options:

```powershell
New-Item -ItemType Directory -Force "$HOME\joblens-receipts" | Out-Null
```

```powershell
& "$HOME\.venvs\joblens\Scripts\python.exe" <the printed command without the word python> --execute --approval "<the approval text>" --receipts "$HOME\joblens-receipts"
```

4. Read the answer:

**`Do not repair` comes before every other row,** also before 11:35. Then the snapshot is dead
or the job run is gone, and no repair command is printed.

| It says | Then |
| --- | --- |
| `released` and `Do not repair` | Repair nothing. Run `inspect`. It prints the command for a new night, if one is possible |
| `released`, Gold | **The repair is mandatory.** Run the repair command printed there at once, without another `inspect` in between. Without it every later night is refused. If it prints `Call the Driver` instead, do that |
| `released`, publisher, and a repair command is printed | Before 11:35 Tashkent time run the repair command printed there. The tool does not print this limit. Later you may repair or wait. If you wait, `inspect` recommends the repair until the next night is complete. That is expected |
| `outcome unknown: run inspect, do not repeat` | The change got no answer, so nobody knows yet whether it happened. Do not run the same command again. Run `inspect` first. **If it prints only the repair, the release worked:** run the repair, for Gold it is mandatory. **If it prints the release again, the guard is still held:** start anew at step 1, with a new dry run and a new approval. That is safe and need not wait for the receipt. Tell the Driver the same day, and keep the receipt as described below |
| `Write confirmed. Run inspect again` | The write worked. Run `inspect` and follow it |
| `Refused: ...` | Nothing was written. Run `inspect`. If the refusal stays, call the Driver |

**Receipts are evidence.** Each `--execute` writes one file into the receipts folder. Never
change, complete or delete such a file, also not if it says `"result": "unknown"` or if the
tool says `must be completed by hand`. Write what you learn later into a new text file next to
it, with the same name and `-followup` at the end: the time, what the tool printed, what
`inspect` showed, and the name of the receipt of the new attempt.

If somebody tried the repair before the release, `inspect` can say `Pause the schedule` after
the release. Then ask the Driver whether to run the repair that `release` printed.

### 4.4 Record that a run has ended
A wrong statement is as dangerous as a wrong release, because the next night trusts it.

1. Open the job run in the workspace. It must have ended, and no task or repair may be
   active. Open the query history for the time of the run. Every statement must be final.
   Read the reason that `inspect` prints after `TERMINATED UNVERIFIED`:
   * **The query history lacks statements:** the history can be late. Wait 15 minutes and run
     `inspect` once more. If it stays, look at all statements from the start of the run until
     now. Tell the Driver that all shown statements are final **and that some are missing.**
     The Driver decides.
   * **A running statement cannot be attributed:** cancel and record nothing. Wait 15
     minutes and run `inspect` again. If it still runs, call the Driver, who decides whether it
     is cancelled.
   * **No answer from the query history:** try again later.
   * **Any other reason, or the run no longer exists:** tell the Driver what is known, for
     example from the mails. The Driver decides. Without a sign that it ended, record nothing.
2. If `inspect` shows the time at which a guard was taken, it must lie within this run.
   Otherwise somebody else holds the guard. Then stop and call the Driver. The tool prints
   UTC, which is five hours behind Tashkent.
3. Send the Driver what you saw and ask for approval of exactly `RECORD TERMINATION <run
   number>`.
4. Run the command first without `--execute`. Then add the three options of section 4.3:

```powershell
& "$HOME\.venvs\joblens\Scripts\python.exe" -B tools/ops_recover.py --profile DEFAULT record termination --job-run <run number> --termination-record "<where and when you saw the end>" --statement-history "<where and when you saw that all statements are final>" --operator "project owner" --driver-approval "<date and time of the approval>" --start-compute
```

5. `recorded` means that it worked. `No statement needed` means that the proof has arrived
   in the meantime. After `outcome unknown` run `inspect`. If it asks for the same record
   again, ask the Driver before a new attempt.
6. Run `inspect` again and follow the new step. Usually that is a release, which needs its own
   approval. `UNVERIFIED` stays visible after `recorded`. That is expected.

### 4.5 Record a review
1. Send the Driver the run ID, the dates of the failed nights and the message of the first
   failed task. Ask why the check failed, whether the next night may run, and for approval of
   exactly `RECORD REVIEW <run ID>`.
2. Run the command first without `--execute`. Then add the three options of section 4.3:

```powershell
& "$HOME\.venvs\joblens\Scripts\python.exe" -B tools/ops_recover.py --profile DEFAULT record review --run <run ID from inspect> --note "<what was checked and why it is safe>" --start-compute
```

3. Read the answer as in section 4.4, step 5. Then run `inspect` again.

### 4.6 Pause the schedule
You may always pause, at once and without asking. Only the Driver may activate it again.
Running work continues, new nights do not start. `inspect` does not print this command. Put in
only the job number, which `inspect` shows after `Job`. Change nothing else. If `inspect` did
not show the number, pause the job on its page in the workspace.

```powershell
databricks jobs update --profile DEFAULT --json '{"job_id":<job number>,"new_settings":{"schedule":{"quartz_cron_expression":"0 30 5 * * ?","timezone_id":"Asia/Tashkent","pause_status":"PAUSED"}}}'
```

```powershell
& "$HOME\.venvs\joblens\Scripts\python.exe" -B tools/ops_status.py --profile DEFAULT --expect-paused
```

**It worked if the output contains `OK schedule PAUSED`.** The first word can still be CRITICAL. If the command fails, pause the
job on its page in the workspace.

Then call the Driver the same day. Send the complete output of `inspect` and of this check,
the time of the pause and the number of the failed run. Your part is finished then: do not
wait for `Nothing to do`. The Driver must know it, because the next deployment sets the
schedule to what the job file says and does not keep your pause. See
[deployment](orchestration.md#7-deployment).

During a longer pause `stale health` and `snapshot expired` are expected.

## 5. Rules without exceptions

* **Nothing between 05:00 and 06:30:** no start, repair, release, record or deployment.
* **Never take a guard or continue a night by hand**, for example from a notebook that
  calls the publisher, the Gold builder or the ingestion. The tools could then no longer
  tell whose guard it is, and the request budget could be counted wrongly.
* **Never change a guard, a night or a run with SQL.** Never reset a generation.
* **At most one repair or one start a day** without asking the Driver. Only what you start
  yourself counts, not the scheduled night and not a release. So the repair after an approved
  release needs no second approval if it is your first one that day.
* **No deployment between a failed night and its repair.** A repair uses the current
  settings of the job, so it would run other code than the first attempt. The Driver keeps
  this rule. That is why you ask before you repair a night that is not this morning's.
* **A missing right is always a stop.** If a message speaks of an authorization, a permission, a
  grant or a right, repair and start nothing and call the Driver, whatever the column *Who
  decides* says. The same message appears when a right was denied and when it could only not be
  read, so you cannot tell which it was. An unclear message counts as a missing right. This
  overrides the code and every command that `inspect` or `release` prints, also a repair that
  is called mandatory. The Driver has the registry checked: `REVOKED` means
  denied, `SUPERSEDED` with the reason `authorization could not be verified` means not read.
  After a denial nobody starts anything before the right is granted again. Without an answer
  the system publishes nothing, which is safe.
* **The only exception is this Gold message:** `gold run ... succeeded but is not ready; if this
  persists, for example after a permission got a new version, start the job with a new label`.
  It names a permission only as an example. If the first failed task shows exactly this, and
  `inspect` says `gold_not_ready. Repair once`, you may repair this morning's night once. The
  code `gold_not_ready` alone is not enough: a night also gets it when its publication was
  refused, for example with `publication is not authorized`. Then call the Driver. To start a
  night with a new label after `gold_not_ready persists`, always ask the Driver.
* **Quota used up** (Databricks says that compute is not available): do nothing that day.
  The next morning run `inspect`. Keep the message and the state of the run for the Driver.
* The automatic proof works for 30 days after a run started. Databricks deletes job runs
  after 60 days. Do not leave a stuck night that long.
* No campaign and no integration scripts on a day on which the next night matters.

Starting and repairing once a day is a standing approval. These always need the Driver:
release, record, rollback, revocation, deployment, a second attempt on the same day,
activating the schedule, and every deletion.

## 6. Retention

**Nothing is deleted because of its age, and nobody has to delete anything.** 7 and 90 days
say how long data must be kept **at least**. Reaching that age is no reason to delete.

One exception has nothing to do with age: if one of the three publication rights is
withdrawn, the next publication that runs removes the files of the stored snapshots at once,
also before the 7 days. So does a revocation that the Driver approved. The rows in the
registry stay. If another right is withdrawn, the night stops before the publication and
removes nothing. Then the Driver decides about a revocation.

| Data | Keep at least | After that |
| --- | --- | --- |
| Live snapshot | Until it expires, 30 hours after the first attempt to publish it | It is replaced by the next one |
| Files of superseded, expired, failed and abandoned snapshots | 7 days **after their expiry** | They stay. An operation that removes old ones safely is planned. Until then there is no allowed way to remove them by age |
| Evidence of nights and their health | 90 days | It stays |
| Delta history | Defaults of Databricks, unchanged | About 30 days of history. Old table contents can be read for about 7 days |

Every table that the nightly job writes, all in `joblens.test`:

| Tables | Kind | May it ever be deleted by age? |
| --- | --- | --- |
| `metadata_publication_registry` | One row per snapshot | **Never.** Without its row a revoked snapshot could be published again |
| `metadata_publication_objects` | Snapshot files and the live pointer | By age only with the planned operation. Never by SQL |
| `metadata_publisher_guard`, `metadata_gold_writer_guard`, `metadata_orchestration_guard` | Guards, one row each | **Never** |
| `metadata_pipeline_executions` | One row per night | **Never.** It orders the nights and prevents that one is run twice |
| `metadata_pipeline_runs` | Runs of the stages | **Not now.** It also holds unreviewed failures, which block later nights on purpose |
| `metadata_posting_observations` | When each posting was seen | **Never.** Gold refuses to build if a current posting has no observation |
| `metadata_checkpoints`, `metadata_api_request_budget` | One current row per scope or budget | **Never** |
| `metadata_query_manifests`, `metadata_data_quality_results` | Requests and quality results | Not now. 90 days at least |
| `metadata_snapshot_registry`, `metadata_gold_build_inputs` | Gold builds and their pinned inputs | Not now. 90 days at least |
| `metadata_operational_health` and the volume `operational_health` | Health reports | Not now. 90 days at least |
| `bronze_adzuna_jobs`, `bronze_latest_payload_hash`, `quarantine_rejected_postings` | Raw and rejected postings | **Never** |
| `silver_job_postings`, `silver_job_postings_history`, `silver_job_skills` | Current state and history | **Never** |
| `gold_homepage_metrics`, `gold_skill_demand`, `gold_salary_statistics`, `gold_market_trends`, `gold_source_coverage`, `gold_job_explorer`, `gold_filter_options` | Snapshots of the analytics | Not now. 90 days at least |

* Storage is no reason to hurry: a night writes about 0.5 MB.
* Do not write a number of days into the permission table. Gold then refuses every build.
* No `DELETE`, `VACUUM`, `OPTIMIZE` or `REORG` by hand. Gold stops if one of its input tables
  changes while it reads. Databricks maintains these tables by itself and could cause the
  same once in a while. The answer is a repair.
* Databricks itself keeps the query history for 30 days and job runs for 60. Only the
  tables and files above reach 90 days.
* **Limit to remember:** without the planned operation, a withdrawn right could take longer
  than the publication task may run, at about 90 stored snapshots. Those of the campaigns
  and of extra starts count too. At the activation the Driver has the rows of
  `metadata_publication_registry` counted, works out on which night there will be 75, and has
  them counted again 15 nights before that. If the operation is not in use by then, **the
  operator pauses the schedule at 75 rows, and at the latest at night 75,** section 4.6.

## 7. Request budget

The nightly job is the only writer of its budget, and nobody starts the ingestion by hand while
a night can run. The version deployed on 2027-01-02 can count wrongly with two writers or after a
crash. With synthetic data that has no effect. The code after it charges each request before it is
sent and ties it to its attempt, see [Bronze recovery](ingestion_recovery.md#3-budget-reconciliation-policy-fail-safe-direction).
**Its first deployment needs the [budget migration](budget_runtime.md) first.** Without it every
night stops in Bronze with `budget_schema_missing`.

## 8. Reference: status checker

`tools/ops_status.py` reads Jobs and downloads one file through Files. It cannot start a
warehouse, submit work, repair a run or edit a guard.

* Exit 0 means OK. Exit 1 means WARN or UNKNOWN. Exit 2 means CRITICAL.
  Each finding is printed separately. Worst first in severity is CRITICAL,
  then WARN, UNKNOWN and OK. An unavailable check never clears another alarm.
* A schedule mismatch, a missing scheduled start, an active run over 6 hours, or an
  unsuccessful last completed result is critical. A scheduled start is missing when no
  run with the trigger `PERIODIC` exists 30 minutes after the time in the deployed
  schedule. A manual run never hides it, also not one that replaced the night. A newer
  queued run can coexist with an older active run. The last result describes
  the last completed run, which can differ from the latest health report.
* A missing or blank failure alert address or report older than 26 hours warns. The
  operator escalates to the Driver. Deployment owners configure notification
  addresses only in private overrides as described in [deployment](orchestration.md#7-deployment).
  Never commit addresses.
* Missing or ambiguous job, missing file, timeout, access denied or invalid
  evidence means UNKNOWN. Verify the workspace, profile, permissions and task
  outcome. Snapshot time remaining is recomputed against the local UTC clock.
* **The snapshot line describes the last recorded night, not the present.** After
  a revocation or rollback the check can still report OK and a snapshot that
  expires later. Seen on 2027-01-01. Query the registry to learn what is live
  now, see [reading the state](durable_publication.md#reading-the-state).
* **On the day of activation** the check is CRITICAL until the first scheduled night has
  ended. That is expected.

## 9. Reference: nightly checks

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

## 10. Reference: how health is recorded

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

# Nightly orchestration (Phases 8 and 9)

**Status: validated on Databricks in the `test` environment** with commit `e3456e7`, including durable publication, health recording and the corrected takeover check, see [phase_9_closure.md](phase_9_closure.md). The job is deployed there and **its schedule is active, every night at 05:30 in Tashkent.** The start time, the date without arithmetic and the mail after a successful night came with stage 8D. A start without a date got the correct one on 2027-01-02. A start by the schedule is shown only by the first scheduled night. The version without durable publication is described in [phase_8_closure.md](phase_8_closure.md). The workflow is test-only: synthetic source, `joblens.test` tables, no external calls and no public output.

One Lakeflow job builds one night: Bronze, Silver, Gold, then a durable publication into private test tables. The accepted services are called unchanged. This package adds what they do not have: one identity for a night, admission of one execution at a time, recovery of earlier nights, and durable page-plan evidence for Gold.

## 1. Files

| Path | Content |
| --- | --- |
| `data_platform/orchestration/context.py` | Parameters, identities, Gold cutoff and period. No Spark |
| `data_platform/orchestration/state.py` | Execution rows and the admission guard |
| `data_platform/orchestration/termination.py` | Proof that a job run can no longer write |
| `data_platform/orchestration/stages.py` | The six tasks |
| `data_platform/orchestration/synthetic.py` | Deterministic mock postings of a night |
| `data_platform/orchestration/run_task.py` | Entry point of every task |
| `data_platform/setup/17_orchestration_test.sql` | Two tables with CHECK constraints. Applied |
| `data_platform/setup/18_orchestration_test_seed.sql` | Synthetic source, budget and eight test permissions. Applied |
| `databricks.yml`, `resources/nightly_snapshot.job.yml` | Bundle with one `test` target and the active nightly schedule |
| `tests/orchestration_runtime/`, `docs/phase_8_runtime_manifest.md` | Probes for real Delta tables. Executed in Phase 8 |

## 2. Tasks

```
open_execution -> ingest_bronze -> transform_silver -> build_gold -> rehearse_publication
        \______________\__________________\_______________\____________\-> close_execution (ALL_DONE)
```

| Task | Success means | Retries |
| --- | --- | --- |
| `open_execution` | This night is admitted and no earlier run is unfinished | 1 |
| `ingest_bronze` | Run row `SUCCESS`, checkpoint names this run, page plan recorded, request manifest proves the plan | 2 |
| `transform_silver` | Run row `SUCCESS` | 2 |
| `build_gold` | Run row `SUCCESS` and `is_gold_ready` is true | 0 |
| `rehearse_publication` | The snapshot is `PUBLISHED` in the durable test tables | 0 |
| `close_execution` | Every stage above is proven complete, the snapshot is live, and the health of the night is recorded | 1 |

* Outcomes are read from `pipeline_runs`, never from a return value. A recovered run whose permission was lost returns `BLOCKED` while its row stays `RUNNING`.
* `close_execution` settles the night first and then records its health, see [operations.md](operations.md). A failure of the night stays the reported failure; a health problem is only added to it. A complete night whose health is not completely recorded also fails the task, but stays `COMPLETE`. Repairing the task records the health again.
* `close_execution` fails unless the night is `COMPLETE`. Databricks reports a run whose last task succeeded as successful, even when earlier tasks failed, and would send no failure alert.
* Serverless adds its own retries unless `disable_auto_optimization` is set, so every task sets it.
* Tasks exchange nothing through task values. A repair reads the same durable rows as the first attempt.

## 3. Identity and parameters

`execution_id` is a UUIDv5 of pipeline, scope, logical date and label. Each stage run ID is a UUIDv5 of the execution ID, the stage and its generation. The same parameters therefore always address the same rows.

| Parameter | Default | Use |
| --- | --- | --- |
| `logical_date` | UTC date of the trigger time | The Tashkent date. The job starts at 05:30 there, 00:30 UTC of the same day, so both dates are equal. **A manual start always passes the date explicitly:** between 00:00 and 05:00 in Tashkent the default would name yesterday |
| `scope` | `mock:GB:data_engineer` | The only configured scope |
| `label` | `scheduled` | A different label is a different execution of the same date |
| `generation` | `0` | Raise in a repair to replace a stage that ended without success |

* The logical date is identity only. Bronze always fetches a window that ends now, so a new execution is accepted only for today or yesterday (Tashkent). A missed night is not backfilled.
* No parameter can change a safety switch.
* Only `open_execution` starts a night. A repair with another date or label is refused, because it would begin a night in the middle.
* `scope` must be configured. A scope that is retired (`RETIRED_SCOPES`) or was deleted cannot start, and its unfinished nights stop the pipeline. To settle them, configure the scope again, finish the night, then retire it.
* One role per country: Gold treats a later Bronze run of another role in the same source and country as a competing write.

**Gold inputs.** The cutoff is the exact start of the Bronze run. The period is the seven complete UTC days before it, which needs a Bronze lookback of 8 days: a 7-day window that ends during a day leaves a gap. The page plan is recorded before the fetch and compared after it. It must have at least one page and a known total. The request manifest must then prove it: exactly one successful attempt for each of the pages 1 to N, of this source and scope, with nonnegative record counts that add up to the total. Otherwise the night stops before Silver, because Gold would end `FAILED`.

## 4. Execution states

| Status | Meaning | What can follow |
| --- | --- | --- |
| `OPEN` | Admitted, stages may write | Any status below |
| `COMPLETE` | Every stage proven | Nothing. A replay writes nothing |
| `FAILED` | Settled without success | Repair, unless a later night exists |
| `INTERRUPTED` | Unsettled: a recorded run is not terminal, was never seen, Gold or the publication of this night still holds its guard, or a write of its publication has no known outcome. **The night keeps the admission guard** | Repair by its own job run, or takeover with proof |
| `RECOVERED_DATA_ONLY` | A later night finished its Bronze and Silver runs, and every required critical check passed | Nothing. It gets no Gold build and is never resumed |

**Admission.** `metadata_orchestration_guard` is one row on a `Serializable` Delta table, taken by a conditional update that is confirmed by reading back. It covers what the job setting `max_concurrent_runs: 1` cannot: a second deployment or a manual run is another job. It does not cover a notebook that calls the services directly. Its generation only grows. The generation at the first admission is stored with the night and orders nights, so a wrong clock on a worker cannot reorder them.

**Ownership** never expires and ends only with a settled outcome:

* `COMPLETE` and `FAILED` release it. `INTERRUPTED` keeps it.
* If `open_execution` stops without having recorded the night, the guard stays held. A missing row proves nothing: an earlier night's recovery may still be writing.
* A refusal gives the guard back to where it came from. If earlier runs were finished first, all of them are terminal and the guard is freed. If an earlier attempt of the same job run took the guard, it stays held.

**Takeover** by another job run needs both proofs from `termination.py`, before and again after the guard is taken:

1. The Jobs API reports the run, every task and every repair as terminated.
2. The Query History API shows a final state for every statement of the run, and statements for every task that started. A cancelled task can leave a statement running on the server.

The history lags by seconds, so an incomplete answer about an ended run is asked for again: three questions in total, ten seconds apart. A later answer never replaces an earlier one by less: a statement that was seen running stays outstanding until it is shown as final, also when the next question fails or the run is no longer found. The task that asks belongs to a run of the same job, and its own last statement is often still shown as running. In Phase 8 this most likely refused both takeover attempts. Its statements are now recognised by the task run IDs of the asking job run, and in Phase 9 the takeover of a night cancelled during Silver succeeded. A running statement with any other or no origin still prevents the takeover.

A job run in which a task failed has two descriptions. The newer one says `TERMINATED`, the older one `INTERNAL_ERROR`. Phase 8 recorded this for all three runs with a failed task. It counts as ended only in exactly this combination: newer state `TERMINATED`, result `FAILED`, reason `RUN_EXECUTION_ERROR` of type `CLIENT_ERROR`. Without this rule no night that failed or crashed on its own could ever be taken over. Every other `INTERNAL_ERROR` still proves nothing, and tasks, repairs and statements are judged separately in all cases.

| Answer | Automatic takeover | With an operator statement |
| --- | --- | --- |
| Terminated, all statements final | Yes | Not needed |
| Terminated, statements cannot be listed | No | Yes, if made after the run ended |
| Run not found (404) | No | Yes |
| Active, or a statement is not final | No | No |
| Timeout, 401, 403, 429, 5xx, unknown state, any other `INTERNAL_ERROR`, incomplete answer | No | No |

The operator statement carries the same evidence as the Gold runbook: termination record, statement history, operator, approval, and zero outstanding statements. `system.query.history` is not used, because it lists finished statements only and up to an hour late.

**Earlier nights.** Before a new night starts, `open_execution`:

1. stops if the Gold writer guard is held or damaged (wrong resource, incomplete owner), if the publisher guard is held, or if the publication tables cannot be read;
2. stops if an unfinished run has an unknown origin or belongs to Gold, or if an unfinished night has a scope that is not configured or was changed;
3. stops unless the job runs that left them are proven unable to write;
4. finishes the Bronze and Silver runs with their original run IDs and the postings of their own date, oldest night first;
5. closes those nights: `RECOVERED_DATA_ONLY` if the runs succeeded and all required checks passed, otherwise `FAILED` with the reason;
6. stops if a Bronze run with a critical quality failure has not been reviewed. Silver does not look at the Bronze status, so its rows would otherwise be processed.

The review in step 6 is also required before a failed run is replaced within the same night. Only a Bronze run of a configured scope can be reviewed.

An incomplete (`PARTIAL`) Bronze run does not stop the next night.

Gold builds and publications are never taken over. An earlier night that had finished its data but not its publication becomes `RECOVERED_DATA_ONLY`; the new night publishes its own snapshot.

## 5. Publication

`rehearse_publication` runs the real publisher on its test channel with the durable tables of [durable_publication.md](durable_publication.md) and a 30-hour expiry. It is still a rehearsal: only this workspace can read the result. The publisher's own default of 24 hours is unchanged. 30 hours covers a night that finishes up to 6 hours later than the one before. A completely missed night still takes listings offline.

The snapshot of the previous night stays live until the pointer is replaced in one step, and also when anything fails before that:

| Outcome | Night | Live snapshot |
| --- | --- | --- |
| Published | `COMPLETE` | The new one |
| Failed with a known outcome | `FAILED`, both guards free | The previous one, with two exceptions. **A right that is proven denied** withdraws every stored snapshot of the source. **Rights that cannot be read right after the pointer was replaced** withdraw the new snapshot, and the previous one is already superseded: no snapshot is live |
| Interrupted, or a write without a known outcome | `INTERRUPTED`. The admission guard stays held. The publisher guard also stays held while any write of the publication may still land | The previous or the new one, always complete |

The task never repeats a write whose outcome is unknown. How a night knows that:

* `rehearse_publication` stores `STARTED` in the row of the night before it calls the publisher. Only a success replaces it, or a failure in which every write has a known outcome and the pointer does not name the new snapshot. The adapters count writes without a known outcome, because the publisher reports the first cause of a failure and not a later lost write.
* A crash, a cancellation or a lost answer therefore leaves `STARTED`, and the night closes as `INTERRUPTED`. This also covers a lost acquisition of the publisher guard, after which that guard is still free.
* A refusal of a later attempt does not remove the mark of an earlier one. Only a success does.
* A repair of the same job run is always allowed. Another job run needs the proof of section 4. That proof covers all statements, so nothing can land after it.

To make the second exception rare, an unanswered question about a right is asked again after ten seconds, at most three times per publication. A denial is an answer and is never asked again.

`COMPLETE` also requires that a reader gets the snapshot when the night closes: published, not expired, not being withdrawn, and the stored pointer is exactly the one of this Gold run.

**The schedule stays paused** until the Driver has approved stage 8D. This version has passed the runtime campaign of [phase_9_runtime_manifest.md](phase_9_runtime_manifest.md). Earlier Gold snapshots are never changed by a later build.

## 6. Operator runbook

**The operator uses [operations.md](operations.md), not this table.** `tools/ops_recover.py inspect` finds the state and prints the step. The table explains what stands behind it.

* A repair and a start always pass `scope`, `logical_date`, `label` and `generation` explicitly. Whether a repair keeps a date that came from the default is not known.
* Nobody continues a night, a Gold build or a publication by hand, outside the job. A guard taken that way looks like the guard of the night.
* No deployment between a failed night and its repair: a repair uses the current job settings.
* **A right that was denied, revoked or could not be verified, or an unclear failure, overrides this table, the error code and every printed command.** Nobody repairs or starts before the Driver has approved it.

| Situation | Action |
| --- | --- |
| A stage crashed (`INTERRUPTED`) in Bronze or Silver | Repair the job run. The same run continues and needs no proof. The next night can finish it only with proof that this job run cannot write any more |
| A stage ended `FAILED`, `PARTIAL` or `BLOCKED` | Fix the cause, then repair with `generation` raised by one. Successful stages are kept |
| "Does not prove the page plan" | Usually Bronze crashed during a page request. Its data is kept, but Gold accepts only one clean request per page. Repair with a higher `generation` |
| "No usable page plan" | The source reported no pages or no total. Nothing was started. Fix the source, then repair |
| Gold failed and needs new Bronze data | Start the job with a new `label` |
| Gold "succeeded but is not ready", "has lost readiness evidence" or "is not ready" | Repair once, in case a read failed. Without Driver approval only if the first failed task shows the generic message "succeeded but is not ready". **The code `gold_not_ready` alone proves nothing:** the closing task checks Gold before the publication, so it can hide a publication that was not authorized. If it persists, a permission or a table changed since the build: with Driver approval, start the job with a new `label` |
| Only `close_execution` failed, everything else is complete | Repair. The closing task checks again and completes the night |
| "The Gold writer guard is held" | Release it with `ops_recover.py`, with Driver approval. **Then the repair of the same job run is mandatory:** the unfinished Gold run would stop every later night. Never reset the guard |
| "Gold run ... is unfinished" and the guard is free | Repair the job run that started it |
| "The publisher guard is held" or `publication_ownership_unsettled` | **The guard does not say which snapshot is live.** The pointer may already name the new one. Before you say what is available, check the pointer, the status and a pending withdrawal in the registry, and the expiry. `inspect` prints the pointer, the published records and the expiry. Release the guard with `ops_recover.py`, with Driver approval. **If the tool then says `Do not repair`, repair nothing.** Otherwise repair the same job run, or wait: the next night takes over the data. **No separate `reconcile()`:** the repair and the next night do it themselves, and they ask again when a right cannot be read |
| "The publication tables cannot be read" | Setup script 19 is missing or access failed. Nothing was started |
| `publication_unsettled` | The publisher guard is free, but the publication did not end cleanly: a write got no answer and was then seen to have landed, taking the guard itself got no answer, or the new snapshot is live and the registry is not finished. Repair the same job run: the publisher reads the state first and continues or refuses. If the repair is refused for another reason, the next night takes over once the end of this job run is proven |
| The snapshot is `FAILED`, `EXPIRED` or `REVOKED` | It is never published again. Start the job with a new `label`. After `REVOKED` only with Driver approval, and only when the right is granted again |
| "The snapshot was superseded" and nothing is live | The rights could not be read right after the activation. **The message is the same as after a denial,** so read the reason in the publication registry first: it must say that the authorization could not be verified. Restore the access. Then, with Driver approval, start the job with a new `label`, or restore the snapshot with an explicit rollback while it has not expired |
| `publication_not_live` | The snapshot expired before the night was closed, or something changed the pointer after the publication, for example a revocation. Check the publication registry before a repair |
| "Health ... is not completely recorded" | The night is settled. The message names the parts that exist. Fix the access, then repair `close_execution` |
| "Job run ... is not proven to have ended" | The message has the reason. If the job run still exists, repairing it is always the simplest way. If it is active or a statement runs, wait or cancel it. If the API failed, start again later. If the run is gone or its statements cannot be listed, collect the evidence yourself and record it as below |
| "Its scope is retired" or "unknown scope" | Configure the scope again, finish the night, then retire it |
| "Keeps the guard because its outcome is unknown" | `open_execution` stopped before it recorded the night. Repair the same job run |
| "Was never opened" | The repair changed the date or label. Repair with the original values, or start a new job run |
| "Awaits review" | Inspect the Bronze run, then record the review as below |
| "Was not started by this pipeline" | Find the owner. Only its owner finishes or cancels it |
| Publication is not authorized | Gold stays valid. **A right that is proven denied also withdraws every stored snapshot of the source.** Nobody repairs or starts before the right is granted again with a new permission version. Then, with Driver approval, repair or start with a new `label` |

Reviews and termination statements are recorded with `ops_recover.py record`, see [operations.md](operations.md#4-the-steps). The tool checks first whether the statement is allowed. `Store.record_termination` itself cannot check the job run, so it is never called by hand.

## 7. Deployment

There is one deployment mechanism, a Databricks bundle with synced source files, and the target `test`. A second target, `production`, holds the paused Adzuna job and was never deployed, see [adzuna.md](adzuna.md). `mode: development` is not used: it allows concurrent runs by default.

**The bundle is the only deployment definition** (Driver decision, 2026-12-30). A Jobs API JSON definition was considered and not adopted. Both end in the same Jobs API, and the job itself would be identical. The reasons:

| | Bundle (used) | Jobs API JSON (not used) |
| --- | --- | --- |
| Source files | Synced with the job in one step | A separate upload that can get out of step |
| Job identity | Deployment state: a second deploy updates the job | Someone has to keep the job id. A second create makes a second job |
| Workspace path, commit, alert addresses | Filled in at deployment, never committed | Literal values, in a public repository |
| Check before deployment | Schema and `bundle validate` | None until the API answers |
| Cost | One tool, already installed | None |

A second job is the overlap that `max_concurrent_runs` cannot prevent, so the job identity matters most. No JSON definition is kept next to the bundle: two descriptions of one job would drift apart.

A wheel was rejected, because the publisher finds its contract schema by repository path.

**Queueing** is on with `max_concurrent_runs: 1`. A start during a run waits up to 48 hours instead of being lost. If it waited until its date is older than yesterday, `open_execution` refuses it.

**The schedule is active only if `pause_status` in the job file says `UNPAUSED`.** The preset `trigger_pause_status` of the target fills an empty value and never replaces one that is set. A pause in the workspace lasts until the next deployment.

The repository is public. The workspace comes from the CLI profile. Alert addresses belong in `.databricks/bundle/test/variable-overrides.json`, which is ignored by Git:

```json
{"alert_emails": ["<address>"]}
```

The list gets the mail of every failed and of every successful night. **Without this file the list is empty and nobody is told anything.** It exists only on the computer that deploys. Before each deployment, run `databricks bundle plan -t test -p <profile>`, which starts no compute. Go on only if it shows one changed job, no new and no deleted one.

**The first deployment of a version with attempt-owned request budgets needs the [budget migration](budget_runtime.md) of the test table before it.** Otherwise Bronze refuses every night.

Every deployment needs Driver approval, as does applying setup scripts. Deploy only from a clean checkout of the approved commit, because the recorded `code_commit` does not show local changes, and never while a run is active.

## 8. Runtime evidence

Stage 8B proved the version without durable publication, see [phase_8_closure.md](phase_8_closure.md). Phase 9 proved what this version adds, see [phase_9_closure.md](phase_9_closure.md), which also lists what is still open. The list of stage 8B was:

* A complete night, a replay, and a second night with new, changed and unchanged postings on real Delta tables.
* Crash recovery in Bronze and Silver without duplicates, and the Gold runbook.
* **Termination evidence.** Whether a task on Free Edition can use the Jobs and Query History APIs, whether the installed SDK returns the source of a statement, and how late the history is. Without it every takeover needs an operator statement.
* Whether job parameters keep their values in a repair and in the queue.
* Run time and daily quota. If the quota is used up, compute stops for the rest of the day.
* No unfinished runs in the scope of the shared test tables, and that they have the columns of migrations 11 and 12.

## 9. Known limits of the existing services

* **The counters of `api_request_budget` are never reset.** Usage only accumulates, and the synthetic budget is large. The real source does not use these counters: it checks the limits against its own ledger of sent requests, see [adzuna.md](adzuna.md).
* **A new dictionary version stops Gold** until every current Silver row is rebuilt, because Silver reclassifies only changed postings. The version is pinned to 1 for the synthetic scope and to 2 for Adzuna.
* **Recovery of Bronze re-reads the source.** That is exact for synthetic postings. Adzuna therefore stores every answer first, and Bronze reads only the stored answers.
* **A retry within the same job run cannot prove that its own earlier attempt left no statement running**, because the job run is still active then. Tasks do not retry after a timeout, and the services converge when a run is repeated, but a late statement of a killed attempt remains possible. Check the query history before repairing after a timeout or a cancellation.
* Gold always records its run mode as `MANUAL`. The execution row has the label.
* Gold readiness requires publication to be switched off. This still blocks production.

## 10. Tests

```powershell
python -B -W ignore::ResourceWarning -m unittest discover -s tests/orchestration
```

The store's real SQL runs against SQLite tables that are built from setup scripts 17 and 19 and enforce their constraints. Services are scripted. That covers conditions, states and recovery, including a crash before and after every durable write, but not Delta conflicts. Contract tests check the real service signatures, the synthetic source through the real adapter, the setup scripts, and `test_durable_night.py` runs complete nights with the real publisher and the real health check, with a kill, a lost answer and a conflict at every write of the publication. `test_bundle.py` checks the job definition, and against the schema of the installed Databricks CLI when there is one. It never contacts a workspace.

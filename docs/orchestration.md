# Nightly orchestration (Phase 8)

**Status: stage 8A, local implementation. Nothing here has run on Databricks.** The setup scripts are not applied and the job is not deployed. The workflow is test-only: synthetic source, `joblens.test` tables, no external calls and no public output.

One Lakeflow job builds one night: Bronze, Silver, Gold, then a rehearsal of the publication. The accepted services are called unchanged. This package adds what they do not have: one identity for a night, admission of one execution at a time, recovery of earlier nights, and durable page-plan evidence for Gold.

## 1. Files

| Path | Content |
| --- | --- |
| `data_platform/orchestration/context.py` | Parameters, identities, Gold cutoff and period. No Spark |
| `data_platform/orchestration/state.py` | Execution rows and the admission guard |
| `data_platform/orchestration/stages.py` | The six tasks |
| `data_platform/orchestration/synthetic.py` | Deterministic mock postings of a night |
| `data_platform/orchestration/run_task.py` | Entry point of every task |
| `data_platform/setup/17_orchestration_test.sql` | Two tables. Proposed, not applied |
| `data_platform/setup/18_orchestration_test_seed.sql` | Synthetic source, budget and eight test permissions. Proposed, not applied |
| `databricks.yml`, `resources/nightly_snapshot.job.yml` | Bundle with one paused `test` target |

## 2. Tasks

```
open_execution -> ingest_bronze -> transform_silver -> build_gold -> rehearse_publication
        \______________\__________________\_______________\____________\-> close_execution (ALL_DONE)
```

| Task | Success means | Retries |
| --- | --- | --- |
| `open_execution` | This night is admitted and no earlier run is unfinished | 1 |
| `ingest_bronze` | Run row `SUCCESS`, checkpoint names this run, page plan recorded, one clean request per page | 2 |
| `transform_silver` | Run row `SUCCESS` | 2 |
| `build_gold` | Run row `SUCCESS` and `is_gold_ready` is true | 0 |
| `rehearse_publication` | The publisher's test channel reached `PUBLISHED` on temporary disk | 1 |
| `close_execution` | Every stage above is proven complete | 1 |

* Outcomes are read from `pipeline_runs`, never from a return value. A recovered run whose permission was lost returns `BLOCKED` while its row stays `RUNNING`.
* `close_execution` fails unless the night is `COMPLETE`. Databricks reports a run whose last task succeeded as successful, even when earlier tasks failed, and would send no failure alert.
* Serverless adds its own retries unless `disable_auto_optimization` is set, so every task sets it.
* Tasks exchange nothing through task values. A repair reads the same durable rows as the first attempt.

## 3. Identity and parameters

`execution_id` is a UUIDv5 of pipeline, scope, logical date and label. Each stage run ID is a UUIDv5 of the execution ID, the stage and its generation. The same parameters therefore always address the same rows.

| Parameter | Default | Use |
| --- | --- | --- |
| `logical_date` | Trigger time plus 5 hours, as a date | The Tashkent date. 03:00 there is 22:00 UTC of the previous day |
| `scope` | `mock:GB:data_engineer` | The only configured scope |
| `label` | `scheduled` | A different label is a different execution of the same date |
| `generation` | `0` | Raise in a repair to replace a stage that ended without success |

* The logical date is identity only. Bronze always fetches a window that ends now, so a new execution is accepted only for today or yesterday (Tashkent). A missed night is not backfilled.
* No parameter can change a safety switch.
* Only `open_execution` starts a night. A repair with another date or label is refused, because it would begin a night in the middle.
* One role per country: Gold treats a later Bronze run of another role in the same source and country as a competing write.

**Gold inputs.** The cutoff is the exact start of the Bronze run. The period is the seven complete UTC days before it, which needs a Bronze lookback of 8 days: at 22:00 UTC a 7-day window leaves a gap. The page plan is recorded before the fetch and compared after it. Without it Gold ends `FAILED`.

## 4. Execution states

| Status | Meaning | What can follow |
| --- | --- | --- |
| `OPEN` | Admitted, stages may write | Any status below |
| `COMPLETE` | Every stage proven | Nothing. A replay writes nothing |
| `FAILED` | Closed, no stage run is unfinished | Repair, unless a later night exists |
| `INTERRUPTED` | Closed while a stage run was unfinished | Repair, or recovery by a later night |
| `RECOVERED_DATA_ONLY` | A later night finished its data | Nothing. It gets no Gold build and is never resumed |

**Admission.** `metadata_orchestration_guard` is one row on a `Serializable` Delta table, taken by a conditional update that is confirmed by reading back. It covers what the job setting `max_concurrent_runs: 1` cannot: a second deployment or a manual run is another job. It does not cover a notebook that calls the services directly. The guard never expires. It moves to another execution only when the Jobs API reports that the owner's job run ended. The question is asked again after the guard was taken, because a repair may have started in between. For a job run that Databricks no longer knows, an operator can record a statement. It is used only when the API cannot answer and never overrules an answer.

**Earlier nights.** Before a new night starts, `open_execution`:

1. stops if the Gold writer guard is held;
2. stops if an unfinished run has an unknown origin, belongs to Gold, or was started with another scope configuration;
3. stops unless the job runs that left them are proven ended;
4. finishes the Bronze and Silver runs with their original run IDs and the postings of their own date;
5. closes those nights as `RECOVERED_DATA_ONLY`;
6. stops if a Bronze run with a critical quality failure has not been reviewed. Silver does not look at the Bronze status, so its rows would otherwise be processed.

The review in step 6 is also required before a failed run is replaced within the same night.

An incomplete (`PARTIAL`) Bronze run does not stop the next night.

## 5. Publication

`rehearse_publication` runs the real publisher on its test channel in a temporary folder with a 30-hour expiry. The publisher's own default of 24 hours is unchanged. 30 hours covers a night that finishes up to 6 hours later than the one before. A completely missed night still takes listings offline.

The rehearsal proves that this snapshot can be exported, authorized, verified and activated. **It publishes nothing that outlives the task**, so replacing or keeping a previously published snapshot is not exercised here. That is stage 8C: version files in a private `joblens.test` volume, the pointer in Delta, and the Delta registry and guard proposed in [snapshot_publisher.md](snapshot_publisher.md). Earlier Gold snapshots are never changed by a later build.

## 6. Operator runbook

Start with the message of the first failed task. `metadata_pipeline_executions` holds the run IDs of the night.

| Situation | Action |
| --- | --- |
| A stage crashed (`INTERRUPTED`) in Bronze or Silver | Repair the job run. The same run continues. Or wait: the next night finishes it |
| A stage ended `FAILED`, `PARTIAL` or `BLOCKED` | Fix the cause, then repair with `generation` raised by one. Successful stages are kept |
| "A request was interrupted" | Bronze crashed during a page request. Its data is kept, but Gold accepts only one clean request per page. Repair with a higher `generation` |
| Gold failed and needs new Bronze data | Start the job with a new `label` |
| Gold "succeeded but is not ready", "has lost readiness evidence" or "is not ready" | Repair once, in case a read failed. If it persists, a permission or a table changed since the build: start the job with a new `label` |
| Only `close_execution` failed, everything else is complete | Repair. The closing task checks again and completes the night |
| "The Gold writer guard is held" | Follow *Interrupted ownership* in [gold_architecture.md](gold_architecture.md), then repair the same job run. Never reset the guard |
| "Gold run ... is unfinished" and the guard is free | Repair the job run that started it |
| "Cannot confirm that job run ... ended" | Look at that job run in the workspace. If it exists, repair it or wait for its end. If Databricks no longer has it, record that it ended as below |
| "Was never opened" | The repair changed the date or label. Repair with the original values, or start a new job run |
| "Awaits review" | Inspect the Bronze run, then record the review as below |
| "Was not started by this pipeline" | Find the owner. Only its owner finishes or cancels it |
| Publication is not authorized | Gold stays valid. Restore the right with a new permission version, then repair |

Recording an operator statement, in a notebook on the deployed files while no night is running:

```python
import sys
sys.path.insert(0, repo_root)  # folder that contains data_platform
from data_platform.orchestration.run_task import session
from data_platform.orchestration.state import Store
store = Store(session())
store.record_review("<bronze run id>", "<what was checked and why it is safe>")
store.record_job_run_ended("<job run id>", "<why this job run certainly ended>")
```

## 7. Deployment

A bundle with synced source files was chosen over a wheel, because the publisher finds its contract schema by repository path. There is one target, `test`, and deliberately no production target. `mode: development` is not used: it allows concurrent runs by default.

The repository is public. The workspace comes from the CLI profile. Alert addresses belong in `.databricks/bundle/test/variable-overrides.json`, which is ignored by Git:

```json
{"alert_emails": ["<address>"]}
```

Deploying is part of stage 8B and needs Driver approval, as does applying scripts 17 and 18. Deploy only from a clean checkout of the approved commit, because the recorded `code_commit` does not show local changes, and never while a run is active.

## 8. To be proven in stage 8B

* A complete night, a replay, and a second night with new, changed and unchanged postings on real Delta tables.
* Crash recovery in Bronze and Silver without duplicates, and the Gold runbook.
* The admission guard with two real sessions, including how a conflicting update fails.
* Whether a task on Free Edition can query the Jobs API. Without it, recovery of an earlier night always stops for an operator.
* Whether job parameters keep their values in a repair.
* Run time and daily quota. If the quota is used up, compute stops for the rest of the day.
* No unfinished runs in the scope of the shared test tables, and that they have the columns of migrations 11 and 12.

## 9. Known limits of the existing services

* **Request budgets are never reset.** Usage only accumulates. The synthetic budget is large. A real source needs real budget windows first.
* **A new dictionary version stops Gold** until every current Silver row is rebuilt, because Silver reclassifies only changed postings. The version is pinned to 1.
* **Recovery of Bronze re-reads the source.** That is exact for synthetic postings. A real source needs durable response staging, and must record its page plan itself, because the orchestrator asks the adapter for it.
* Gold always records its run mode as `MANUAL`. The execution row has the label.
* Gold readiness requires publication to be switched off. This still blocks production.

## 10. Tests

```powershell
python -B -W ignore::ResourceWarning -m unittest discover -s tests/orchestration
```

The store's real SQL runs against SQLite, and services are scripted. That covers conditions, states and recovery, including a crash before and after every durable write, but not Delta conflicts. Contract tests check the real service signatures, the synthetic source through the real adapter, the setup scripts, and one rehearsal with the real publisher. `test_bundle.py` checks the job definition, and against the schema of the installed Databricks CLI when there is one. It never contacts a workspace.

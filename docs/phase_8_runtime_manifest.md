# Phase 8 runtime manifest: Delta contention and SQL compatibility

**Prepared, not executed.** For Genie or an operator after separate Driver approval of the Databricks stage. It answers what local tests cannot: how real Delta tables behave under two sessions, and whether every statement and API the orchestrator uses works on this workspace.

## Boundary

* Use the exact commit the Driver names. Serverless notebook sessions, no retries, no scheduled runs.
* Writes go only to `joblens.test.orch8_<campaign>_*`, created from the reviewed setup script 17. Shared `joblens.test.metadata_*` tables are only read. Scripts 17 and 18 are **not** applied, no job is deployed or started, no service runs, nothing is published.
* Nothing is dropped. Report the campaign tables so that the Driver can decide.
* Stop at the first unexpected result. Do not repeat a race to get a better answer.
* Do not put permission evidence, workspace addresses or personal data into the report.

## 0 · Session

In every new session:

```python
import sys
sys.dont_write_bytecode = True
sys.path.insert(0, repo_root)          # folder that contains data_platform and tests
spark.conf.set("spark.sql.session.timeZone", "UTC")
from tests.orchestration_runtime import probes
```

## 1 · Read-only facts

```python
print(probes.preflight(spark))
print(probes.shared_reads(spark))
print(probes.explain_seed(spark))
```

| Check | Expected |
| --- | --- |
| `preflight` columns | Both `True`. Otherwise migrations 11 and 12 are missing: stop |
| `open_runs`, `critical_bronze_failures`, `gold_owner` | Empty, empty, `None`. Anything else must be settled before the pipeline can start: report it |
| `shared_reads` | `None`, `None`, `False`, `False`, `False`, without an error |
| `explain_seed` | 11 plans, without an error. Nothing is inserted |

## 2 · Provision and compatibility

```python
campaign = probes.allocate(); print(campaign)   # keep it for the other sessions
print(probes.provision(spark, campaign))
passed = probes.compatibility(spark, campaign); print(len(passed), passed)
```

Expected: `Serializable` tables with 5 and 2 constraints, then 24 checks. A failed check raises with its name. `compatibility` runs once per campaign.

## 3 · Contention

Four races, each with a new `arm` call and **two independent sessions** that run at the same time: two separate notebooks or two parallel tasks, never two threads of one session.

| Race | Both sessions try to | Requirement |
| --- | --- | --- |
| `acquire` | take the free admission guard | one owner, generation grows by exactly 1 |
| `create` | insert the same night | one row |
| `sequence` | insert two nights with the same sequence | one row |
| `save` | update the same revision of one row | one update, revision grows by exactly 1 |

```python
armed = probes.arm(spark, campaign, "acquire")            # once
result = probes.contend(spark, armed, "A", "<session A>")  # session A; "B" in session B
print(probes.judge(spark, armed, [result_a, result_b]))    # once, after both ended
```

* Finish one race before the next: arm it, run it, judge it, then arm another. A `save` race inserts a row when it is armed, and that row can take the target of a `create` or `sequence` race that was armed earlier. Both sessions then stop with "pre-armed by another probe". Arm that race again. This is not a lost race.
* The barrier releases both sessions right before their first write and waits up to 180 seconds.
* A loser reports `StateConflict` or an exact Delta conflict condition. Record which one. Any other exception is an outage, not a lost race: stop.
* Two winners, no winner or a second effect is a **critical** result: stop.
* Run each race three times.

## 4 · Termination evidence

`probes.termination_facts("<job run id>")` only reads the Jobs and Query History APIs. Run it from a job task as well as from a notebook, because permissions can differ. Use existing runs. If a new one is needed, use a harmless two-task job that only selects constants.

| Job run | Expected `job` | Expected `statements` |
| --- | --- | --- |
| Ended normally, with SQL in every task | `TERMINATED` | `SETTLED` |
| Still running | `ACTIVE` | `UNVERIFIED` |
| Ended, with a task that never started because an earlier one failed | `TERMINATED` | `SETTLED` |
| Cancelled during a long `SELECT` | `TERMINATED` | `OUTSTANDING` until the statement is final, then `SETTLED` |
| An id that does not exist | `NOT_FOUND` | `UNVERIFIED` |

Report for each run: the result, how long after its end the first `SETTLED` appeared, and whether an ended run was **ever** reported `SETTLED` while one of its statements was still running. That last case is critical.

`UNVERIFIED` for an ended run is safe but matters: automatic recovery of an earlier night is then not available on this workspace, and an operator statement is needed. Note the `detail` text and `databricks.sdk.version.__version__`.

## 5 · Report

Commit, campaign, session ids, every printed result, the losing condition of each race, and the names of the campaign tables. Then stop. Applying scripts 17 and 18, deploying the job and running a night are separate approvals.

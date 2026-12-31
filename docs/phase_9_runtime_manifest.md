# Phase 9 runtime manifest: durable publication campaign

**Prepared, not executed.** For one Driver-approved Databricks session of approximately **two hours** (max budgeted total: `7,680 s` / `128 min`). This manifest replaces ad-hoc notebook orchestration from Phase 8: every step is driven from Git by `tests/runtime_campaign/driver.py` and `tests/publishing_runtime/probes.py`, writing one immutable JSON receipt per step.

## Hard boundary

* Exact reviewed commit only; working tree must be completely clean (`git status --porcelain` empty).
* Target schema must be `joblens.test` exactly. Any other schema is refused.
* Safety switches must all remain closed (`ENVIRONMENT == "test"`, `ALLOW_PUBLICATION == False`, `ALLOW_EXTERNAL_CALLS == False`, `ALLOW_PUBLIC_METRICS == False`, `APPROVED_TEST_CALLS_REMAINING == 0`).
* Explicit CLI profile argument (`-p <profile>`) and campaign-bound approval text (`APPROVE_PHASE_9_TEST_ONLY:<campaign_id>`) are required.
* Package A base commit integrated in this branch: `b237927a62321c6049817aef34405398b8576741` (supersedes `bcd874addc4b69a612147e5f372c938879e0c44c`).
* Script digests verified before execution (LF-normalized SHA-256):
  * `19_publication_test.sql`: `8ecb07a0524af65a220593959762d2b8941693e5fad76dbdc226041402582b6f`
  * `20_operational_health_test.sql`: `147ed9eb051ad0f55565aef162389ac5371288d9bfb3c2aacf78899ef00444d3`
* **Never overwrite a receipt.** A failed or blocked step writes its receipt and halts the campaign immediately.
* **No secrets in receipts.** Receipts exclude evidence references, tokens, email addresses, URLs, raw driver errors, and posting content.
* **Do not edit `delta_adapters.CONFLICTS` during a campaign.** Any unlisted Delta conflict condition is a `BLOCKED` finding and stops the session.
* Nothing is dropped after the campaign without separate Driver approval.

## Session initialization

```python
import sys
sys.dont_write_bytecode = True
sys.path.insert(0, repo_root)
spark.conf.set("spark.sql.session.timeZone", "UTC")
from tests.publishing_runtime import probes
from tests.runtime_campaign import driver
```

Verify `driver.validate_start(config)` succeeds before running any step.

## Ordered steps (max ~128 minutes)

| # | Step | Max time | Action | Expected result | Stop condition | Leaves behind |
| ---: | --- | ---: | --- | --- | --- | --- |
| 1 | `preflight` | 3 min | Verify isolation, safety switches, script digests, existing `joblens.test` tables, and 21 production target baselines | All safety checks pass; 21 production targets recorded (12 empty, 9 absent) | Any open switch, dirty repo, digest mismatch, or unexpected production row | Nothing (read-only) |
| 2 | `apply_scripts` | 3 min | Apply reviewed scripts 19 and 20 to `joblens.test` only | 3 `Serializable` publication tables (5 constraints, guard free at gen 0) + operational health table and volume | Digest mismatch, SQL error, missing constraint, or non-`Serializable` table | `metadata_publication_objects`, `metadata_publication_registry`, `metadata_publisher_guard`, `metadata_operational_health`, volume `operational_health` |
| 3 | `probes_provision` | 3 min | `probes.provision(spark, campaign)` | Campaign tables `joblens.test.pub9_<campaign>_*` created with exact constraints `[2, 1, 2]` and guard gen 0 | Any missing constraint, wrong isolation level, or shared table touched | 5 campaign probe tables (`publication_objects`, `publication_registry`, `publisher_guard`, `barrier`, `guard_damage`) |
| 4 | `probes_compatibility` | 5 min | `probes.compatibility(spark, campaign)` | All statements of all 3 adapters, 2,000,000-byte payload round-trip, deterministic delete-after-replace (`PreconditionFailed`), every constraint accepted/rejected including valid keys and all 6 trailing line-break rejections (`\n`, `\r`, `\r\n`, U+0085, U+2028, U+2029), missing/duplicate guard row checks (`OwnershipLost`) pass | Any failed assertion, accepted invalid row, or parameter leakage in logs | Compatibility rows inside campaign probe tables only |
| 5 | `probes_contention` | 20 min | Run 6 races × 3 rounds = 18 races, **strictly one at a time** (`arm` → 2 independent sessions `contend` → `judge`): `create_object`, `replace_pointer`, `delete_vs_replace`, `create_record`, `update_revision`, `acquire_guard` | Exactly 1 winner and 1 effect per race; losing delete reports `PreconditionFailed` and preserves replaced object; exact conflict names recorded | Any 0-winner/2-winner result, wrong effect, pre-armed target, outage, or **unlisted Delta conflict name** | Race rows and barrier markers inside campaign probe tables only |
| 6 | `night_one` | 25 min | Run complete nightly job with durable test publication | Snapshot `S1` is `PUBLISHED`, pointer `data/current.json` points to `S1`, guard free, 6/6 tasks succeed | Task failure, held guard, unreadable pointer, or unexpected schema mutation | `S1` object/registry rows and execution record in `joblens.test` |
| 7 | `night_two` | 25 min | Run second complete nightly job with durable test publication | Snapshot `S2` is `PUBLISHED`, `S1` is `SUPERSEDED`, pointer moved to `S2`, guard free | Task failure, stale pointer, or `S1` deleted unexpectedly | `S2` live, `S1` superseded in `joblens.test` |
| 8 | `failed_night` | 10 min | Trigger a controlled night failing before activation | Execution records failure; pointer and registry keep `S2` live and byte-identical | Any pointer change, `S2` status change, or held guard after known failure | Failed execution record; `S2` untouched |
| 9 | `rollback` | 5 min | Run explicit rollback from `S2` to `S1` | Pointer restored byte-for-byte to `S1`, `S1` `PUBLISHED`, `S2` `SUPERSEDED`, guard free | Rollback refused unexpectedly, byte mismatch, or wrong status | `S1` live, `S2` superseded |
| 10 | `revocation` | 5 min | Run takedown revocation on `S1` (`takedown=True`) | Pointer removed, `S1` `REVOKED`, `S1` version rows deleted, `purge_pending` remains `True` (test storage has no edge purge) | Pointer still present, version rows remain, status != `REVOKED`, or purge falsely marked complete | `S1` `REVOKED` with purge pending; pointer absent |
| 11 | `cancelled_takeover` | 15 min | Cancel an interrupted night and test takeover by another job run | Either clean takeover with termination proof and zero duplicate effects, OR safe refusal (`a running statement cannot be attributed`) | Any takeover without termination proof, duplicate effect, or corrupted guard | Cancelled run + takeover attempt records and termination proof |
| 12 | `test_alert` | 5 min | Trigger one controlled alert-test failure path | Alert failure recorded cleanly and notification path verified against configured test address (never written to receipt) | Silent success or secret/email leaked into receipt | One failed test run record |
| 13 | `status_checker` | 2 min | Run local `tools/ops_status.py` read-only without starting compute | Sanitized status report matches expected post-campaign state; zero compute started | Missing evidence reported as `OK`, secret printed, or compute triggered | Nothing (read-only) |
| 14 | `compare_phase_8` | 2 min | Compare per-night elapsed time and statement counts against Phase 8 baseline (RT04: `17.89 min` / `17.35 min`) and verify 21 production targets unchanged | Timing delta recorded; all 21 production targets identical to step 1 baseline (12 empty, 9 absent) | Any mutation of any production target | Nothing (read-only) |

## One-race-at-a-time rule

For step 5, **never arm race N+1 until race N is judged**:

```python
armed = probes.arm(spark, campaign, kind)                     # once
# Session A and Session B independently:
out = probes.contend(spark, armed, worker, execution_id)      # never retries
# After both end:
verdict = probes.judge(spark, armed, [out_a, out_b])          # records __JUDGED__
```

`arm()` refuses to start if a previous race is unjudged or if the campaign publisher guard is held. `contend()` checks the target state before entering the barrier and refuses to run if the target already exists or changed.

## What only Databricks can prove

1. Exact Delta conflict condition names returned via `getCondition()` on Databricks Serverless for all 6 race kinds.
2. Whether Spark Connect supports named parameters, `BINARY` round-trip, and `2,000,000`-byte payloads cleanly in this workspace.
3. Whether a dropped Spark Connect statement can still land after client error (`settled_writes=False`).
4. Whether PySpark writes zero bound statement parameters to the Databricks job log under `_unlogged()` (including concurrent threads).
5. Whether Databricks/Photon enforces `valid_publication_object` (including `LIKE '%.json'` under default `UTF8_BINARY` collation) to reject all 6 trailing line breaks. **Deferred note:** replacing `$` in `RLIKE` with an explicit end-of-input anchor / regex hardening is recorded as a deferred finding, not an authorization to alter script 19 here.
6. Whether `20_operational_health_test.sql` and real Jobs/Files API checks behave as modeled without starting compute.
7. Actual night duration, statement counts, and Free Edition quota consumption with durable publication enabled.
8. Whether automatic cross-run takeover succeeds when Query History attributes every statement to the cancelled job run.

## Exit and handoff

Stop after step 14 (or the first `FAIL`/`BLOCKED` step). Archive every receipt JSON with SHA-256 digests and report any `unlisted_conflicts` verbatim. Enabling the nightly schedule remains a separate Driver approval after durable publication acceptance.

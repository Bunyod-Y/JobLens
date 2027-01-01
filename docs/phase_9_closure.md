# Phase 9 closure record

**Status 2027-01-01: accepted by the Driver for test-only operation, started by hand.** The runtime campaign passed, 16 of 16 steps. This is not approval for unattended runs or public publication. The nightly schedule stays PAUSED until stage 8D is approved separately.

**Corrections, 2027-01-01, from the preparation of stage 8D:**

* *Required before the schedule is enabled*, row 6: only `pause_status` in the job file activates the schedule, not the `test` target.
* *Limitations*, request budget: the fault is wider than described. Two changes at once can also make a stored change look refused, or apply a change more than once. And one writer is enough for a request that was sent but is not counted, after a crash. See [ingestion_recovery.md](ingestion_recovery.md#known-limitation---two-writers-at-once).
* *Limitations*, cleanup: `VACUUM` alone does not remove deleted bytes, see [durable_publication.md](durable_publication.md#limits).
* No run has proven that a scheduled night gets its date from the default of that time. The default was replaced, see [orchestration.md](orchestration.md#3-identity-and-parameters).

## Accepted candidate

| | |
| --- | --- |
| Commit | `e3456e795346bed2175994c4ab84187fd7c9c810`, branch `integration/phase-9` |
| Tree | `d49e4cdb50d0a0b7d922db3dc82a500f6e117360` |
| Baseline | `b516913`, `develop` after Phase 8 |
| Deployed | To the `test` target on 2026-12-31. All 88 deployed files match the commit |

Everything after this commit is documentation: this record and the corrected status statements in the documents it links. When this record was written, the branch was not pushed.

## Scope

Phase 9 completes stage 8C: a night now ends with a publication that outlives its job run. Synthetic source, private `joblens.test` tables, no public output.

| Package | Content | Document |
| --- | --- | --- |
| A | Snapshot files, publication registry and publisher guard on Delta tables | [durable_publication.md](durable_publication.md) |
| B | Health record of every night, operator check without compute | [operations.md](operations.md) |
| C | Quality results in one `MERGE` per stage, parallel Gold metadata reads | [quality_evidence.md](quality_evidence.md) |
| D | Integration into the nightly job, corrected proof for a takeover | [orchestration.md](orchestration.md) |
| E | Runtime probes and resumable campaign with receipts | [phase_9_runtime_manifest.md](phase_9_runtime_manifest.md) |

## Results on Databricks

Campaign `f14dc7bf6eda4362a33da93be524b424`, 31 December 2026 and 1 January 2027 (UTC). The numbers in the last column are receipts, see below.

| Evidence | Result | Receipt |
| --- | --- | --- |
| Setup scripts 19 and 20 | PASS. Reviewed digests, 3 `Serializable` tables, 5 constraints, health table and volume | 2 |
| Compatibility | PASS, 74 checks, among them a file of 2,000,000 bytes and six kinds of trailing line break | 4 |
| Two sessions at once | PASS, 18 of 18 races of six kinds. One winner and one effect each, no unlisted conflict | 5 |
| Write without a known outcome | PASS. The interrupted statement counted as unknown, did not land, and changed nothing newer | 6 |
| Complete night | PASS. `COMPLETE`, snapshot live, expiry 30 hours after publication, health OK, all guards free | 7 |
| Failed night | PASS. The previous snapshot stayed live byte for byte, all guards free | 8 |
| Takeover by another job run | PASS, automatic. Night cancelled during Silver, closed as `RECOVERED_DATA_ONLY` with its original run IDs. The new night was `COMPLETE` | 9, 10 |
| Rollback | PASS. First snapshot restored byte for byte | 11 |
| Revocation | PASS. No pointer left, and no files of the revoked snapshot. The purge stays pending by design | 12 |
| Five Bronze and Silver integration scripts | PASS, 77 of 77 cases: 35, 2, 24, 9 and 7 | 13 |
| Failure alert | PASS. An operator confirmed the message about the failed night | 14 |
| Operator check without compute | PASS, level OK. See *Limitations* | 15 |
| Production | 21 targets unchanged: 12 empty tables and 9 that do not exist | 1, 16 |

The headers of scripts 19 and 20 still say that they are not applied. They stay as they are, because the campaign checks their digests.

**Time.** The complete night took 1,070 s and 932 statements. The two Phase 8 nights that ran through without a repair took 1,073 s and 1,041 s with 863 statements each, without durable publication and health. Receipt 16 holds a rounded 1,080 s. Bronze and Silver wrote their quality results in one `MERGE` each, and up to 8 of the 26 Gold history reads ran at the same time. The steps of the campaign add up to 4.5 hours, of which the integration scripts took 186 minutes.

### Answers to the open questions of the manifest

| # | Question | Answer |
| ---: | --- | --- |
| 1 | Native conflicts | The local client delivers a typed exception without a name: 17 append conflicts and one delete-read conflict. Their messages quote `ROW_LEVEL_CHANGES` names that are in the list. **Open:** what code inside a job receives |
| 2 | Named parameters, `BINARY`, 2,000,000 bytes | Work through Spark Connect |
| 3 | Can a lost statement still land | **Open:** no connection was lost in the test. A statement cancelled on request did not land, here and in the campaign before. `settled_writes` stays `False` |
| 4 | Parameters in logs | None in the local client, with two failing statements in parallel threads. A control showed that PySpark logs them without the adapter. In the night, two known private texts were absent from the task output. **Open:** the job log after a failed statement |
| 5 | Trailing line breaks | All six are refused |
| 6 | Script 20 and the check without compute | Work |
| 7 | Duration, statements, quota | See *Time*. The quota was not used up. Its size is still unknown |
| 8 | Takeover with the corrected check | Works. The delay of the query history was not measured |
| 9 | Health volume | The closing task writes it, and `latest.json` belonged to the night |
| 10 | Duration of the five scripts | 186 minutes |
| 11 | Condition of a cancelled statement | `OPERATION_CANCELED` |
| 12 | Jobs API after a cancellation during Silver | Accepted as ended, together with the statement history. The receipts do not hold the raw answer |

## Earlier campaigns

Two campaigns ended with `FAIL`. Each needed a correction, a new deployment and a new campaign ID. No receipt was changed.

| Campaign | Commit | Result | Cause and correction |
| --- | --- | --- | --- |
| `c5228f222b6448bf8d293c1fbf90295b` | `6f0fbe0` | Steps 1 to 4 PASS, **step 5 FAIL** | The client drops the name of a write conflict, so the adapter reported an unknown outcome. That was safe but wrong. Corrected in `facbe86`, in the application |
| `996c5c24d00b4d55ac0049dded50bc7e` | `24924f1` | Steps 1 to 8 PASS, **step 9 FAIL** | With the UTC setting that `24924f1` introduced, the campaign tool misread the expiry of its sign-in and was refused after 60 minutes. The takeover night was `COMPLETE`, but the record of the cancelled night was not checked. Corrected in `e3456e7`, in the tool only |

The campaign that passed was interrupted twice and continued with the same command, as designed: the local computer was shut down during step 7, and the stored sign-in was refused during step 9. **The cause of that refusal is not known.**

## Local evidence

| Commit | Tests, all passed | Scope |
| --- | ---: | --- |
| `6a774b5` | 1,290 | Package D, full regression |
| `6f0fbe0` | 916 | Affected suites |
| `facbe86` | 563 | Affected suites |
| `24924f1` | 113 | Campaign tool |
| `e3456e7` | 127 | Campaign tool |

**Independent QA** reviewed the corrections in `6f0fbe0`: *accept with conditions*, no critical or high finding. The Driver then accepted that commit. The conditions were the runtime validation, done above, and one older finding of medium severity. That finding is **still open**. Its details are only in the private QA report.

One low finding stays open too: if only the last release of the publisher guard gets no answer after a refused publication, the error names the refusal, and the open release is an added note. The guard is kept correctly.

**The three commits after `6f0fbe0`** were reviewed after the campaign and before the acceptance, by fresh AI reviewers with a second opinion on every finding, not by an outside person. They change one deployed file, `data_platform/publishing/delta_adapters.py`. The review found **no defect in deployed code**, and all 16 receipts stay valid. 13 low findings are open:

* **Seven in the campaign tool.** Correct them before another campaign:
  * If a case of step 6 or 13 fails and the Spark session is lost right after it, the campaign pauses without recording the failure, and a repetition could pass. This campaign had no pause in these steps.
  * With a dead network or throttling, a pause can come after up to 3.6 hours instead of ten minutes.
  * Step 5 can pause although it cannot be repeated.
  * Step 5 accepts a conflict name outside the list if the client delivers only the class. Both names seen here are in the list.
  * Steps 5 and 6 use the decision of the adapter, but their own copy of its write function. How the adapter counts unknown writes is covered by local tests only.
  * A lost answer to a cancellation, or the loss of only the second session, can end a campaign with a wrong `FAIL`.
* **Six missing tests.** The code is correct, but no test would notice the loss of some safeguards, for example of three of the four conflict classes. Add them before `delta_adapters.py` or the tool is changed again.

## Receipts

The receipts, outputs and end states are in the private local recovery archive, folder `phase-9-campaign-f14dc7bf6eda4362a33da93be524b424`. Unlike in Phase 8 there is no copy on Databricks. SHA-256 is over the file as stored.

| # | File, after the campaign prefix | SHA-256 |
| ---: | --- | --- |
| 1 | `_01_preflight.json` | `327217dfd2e658cf2191b4475165797c57c63022aa57a9008326392bee1a21bd` |
| 2 | `_02_apply_scripts.json` | `5647143366c93a27b5b9397ae245329a47e8d6eaf6b2ed7c7d369310ed053c44` |
| 3 | `_03_probes_provision.json` | `8ecdff73d2ad75b96fb2f78e220abb183de6c4403df546321aab441610be2e13` |
| 4 | `_04_probes_compatibility.json` | `5bed804e8449e69c47123e508012d8a3d06ca8f75cafe69ebddd86b166e54ce3` |
| 5 | `_05_probes_contention.json` | `2c409b86a1f212617db866c266720cf331a34c866c1b2e296ae62fd57f06b6f2` |
| 6 | `_06_probes_unknown_outcome.json` | `50585343db7584a11fde6488c45e23240ed230837674d1d480f2de2e513386d6` |
| 7 | `_07_night_one.json` | `0f2573eb9fe9767f0c4161d1324e60228cc3448b2d534aa28a238913d5944505` |
| 8 | `_08_failed_night.json` | `38cfb44478302e51b8d8a4ef148aa11f5c994ae238709e189c7dbde24fb6744c` |
| 9 | `_09_cancelled_takeover.json` | `c05f020d68e5a99f1cb0c642cb74c3dd3d8443e2fe7f3b5f4cf408e0fe6b81bf` |
| 10 | `_10_night_two.json` | `6e6165504cf3bf519179211191efc845922323734c6e00d20cd27c0bc76da270` |
| 11 | `_11_rollback.json` | `7079f93b1650e4104544ad943ee1a899916584ae6ac550b0ab5977cd6de12c01` |
| 12 | `_12_revocation.json` | `f7ca82c2dca941bb5dc71410191d26386a26c5efbb67eb4662a2eeeda2d36d84` |
| 13 | `_13_integration_scripts.json` | `ec537e14fb29f0f7e5436aa6a7302cd201344c449141cb2b419510826aac715f` |
| 14 | `_14_test_alert.json` | `f010570957effa5e4087f0d82d99553080f090fb11941b8b20a478ffe455c57e` |
| 15 | `_15_status_checker.json` | `424fdad8ba9940a4040800496de6ac8729280bd85f67f7ab5922a8e943948c5e` |
| 16 | `_16_compare_phase_8.json` | `e889ffb11b9d51bc264cd621e814f3a346769c5c46b7b20966b89bcdf36a53c7` |

## Limitations

* **The operator check can be out of date.** It reads the health file of the last night. After the revocation of step 12 no snapshot was live, yet the check reported OK and a snapshot that expires in the future. A revocation or a rollback shows only after the next night. The manifest had expected `CRITICAL` here, which was wrong. To see what is live now, query the registry as described in [durable_publication.md](durable_publication.md).
* **One stuck night can stop all later ones.** A Gold build or a publication is never continued by another job run. While a Gold run is unfinished, or the Gold or publisher guard is held, every later night is refused until an operator has acted. If a publication stopped and its guard is free, the next night can take over the data once the job run is proven ended. Neither case was exercised on Databricks with this version.
* **One missed or failed night can leave no valid snapshot.** A snapshot expires 30 hours after its publication, so a repair or a new start must publish within about 6 hours of the usual time.
* **Takeover was shown for one situation only:** a night cancelled during Silver.
* Releasing a held publisher guard was tested on a probe table only. The recovery after a really interrupted publication, section 7 of [snapshot_publisher.md](snapshot_publisher.md), was not exercised on Databricks.
* **Not exercised with this version:** the repair of a job run, a start by the schedule, and a missed start. A missed start sends no alert.
* The campaign did not check which health was recorded for the failed night. Only nights with health OK were read.
* All probes, the rollback, the revocation and the integration scripts ran from a local Databricks Connect session, not inside a job.
* **Request budget.** `request_budget._conditional_update` can report a change as successful although another writer won. A request could then be sent without a reservation, or a consumption or release would be missing in the stored counters. It needs two changes of the same budget at the same time, and the nightly job makes one at a time. Known since Phase 4, see the comment of that function. The reservation ledger proposed in [ingestion_recovery.md](ingestion_recovery.md) would close it. Case BR-19 passed in this campaign but can fail by chance.
* **There is no cleanup by age.** Superseded snapshots and failed publications stay in the tables, and deleted bytes stay in the table history until `VACUUM`. Files are deleted only by a revocation, also when a publication finds a right proven denied.
* **Nothing checks rights between publications.** A right that is withdrawn after a publication takes effect with the next publication, or when an operator revokes.
* All data is synthetic. The limits of the existing services in section 9 of [orchestration.md](orchestration.md) still apply.

## Required before the schedule is enabled

What [phase_8_closure.md](phase_8_closure.md) asked for, and where it stands:

| # | Requirement | State |
| ---: | --- | --- |
| 1 | Durable publication, accepted by the Driver | Done. Shown in `test` and accepted on 2027-01-01 |
| 2 | An alert address | Done. Set privately, one address, message confirmed |
| 3 | An operator who can follow the runbook | **Open.** This person should also run the check every day, because a missed start sends no alert |
| 4 | A decision on takeover | One successful automatic takeover was the condition. Shown |
| 5 | Quota for one night per day, including one repair | On 1 January 2027 (UTC) a failed, a cancelled and a takeover night and three hours of scripts ran without reaching it. No guarantee |
| 6 | Separate Driver approval for stage 8D | **Open.** Enable the schedule in the bundle, in the job file and in the `test` target |

New: decide how long old snapshots and their history are kept, before nights run for weeks. Correct the request budget before ingestion runs in parallel or a real source is used.

Public publication also needs everything listed in [phase_7_closure.md](phase_7_closure.md). Of its points, Phase 9 covers only part of 4 and 5: registry and guard exist in the test environment, and a failed night sends an alert.

## Left in place

Nothing was deleted. The `test` schema still has:

* the tables of scripts 19 and 20 and the volume `operational_health`, all in use by the job;
* 15 probe tables `pub9_<campaign>_*`, five for each of the three campaigns. One race of campaign `c5228f22…` was never judged;
* the snapshots and nights of the campaigns. **No snapshot is live**;
* synthetic rows of the integration scripts in the shared test tables.

The job stays deployed and paused. Removing any of this needs Driver approval.

# Phase 9 runtime manifest: durable publication campaign

**Completed on 2027-01-01.** Campaign `f14dc7bf6eda4362a33da93be524b424` passed all 16 steps with commit `e3456e7`. Results, the two earlier campaigns and the answers to the open questions are in [phase_9_closure.md](phase_9_closure.md). The text below is the plan; measured values are marked. For Driver-approved Databricks sessions. This manifest replaces the ad-hoc notebooks of Phase 8: `tests/runtime_campaign/run.py` runs all steps from Git and writes one immutable JSON receipt per step.

The order was changed in Phase 9 package D to save compute. All 14 original steps are kept. Two were added: `probes_unknown_outcome` and `integration_scripts`.

## Hard boundary

* Exact reviewed commit only; working tree must be completely clean (`git status --porcelain` empty).
* Target schema must be `joblens.test` exactly. Any other schema is refused.
* Safety switches must all remain closed (`ENVIRONMENT == "test"`, `ALLOW_PUBLICATION == False`, `ALLOW_EXTERNAL_CALLS == False`, `ALLOW_PUBLIC_METRICS == False`, `APPROVED_TEST_CALLS_REMAINING == 0`).
* Explicit CLI profile argument (`-p <profile>`) and campaign-bound approval text (`APPROVE_PHASE_9_TEST_ONLY:<campaign_id>`) are required.
* **The deployed job must run exactly the campaign commit.** Deploying the bundle (`databricks bundle deploy -t test`) is a separate, approved operator action before step 1. The campaign checks it and never deploys. The schedule must be paused.
* Script digests verified before execution (LF-normalized SHA-256):
  * `19_publication_test.sql`: `8ecb07a0524af65a220593959762d2b8941693e5fad76dbdc226041402582b6f`
  * `20_operational_health_test.sql`: `147ed9eb051ad0f55565aef162389ac5371288d9bfb3c2aacf78899ef00444d3`
* **Never overwrite a receipt.** A failed or blocked step writes its receipt and halts the campaign immediately.
* **A receipt whose content is refused** is written without its content, as `FAIL` with `RECEIPT_REFUSED`, so that a step that ran is never repeated by accident.
* **Only code of the campaign checkout.** Preflight and the integration scripts check that the files are the campaign commit and that every loaded module of `data_platform`, `tests` and `tools` comes from this checkout. While a script runs, an import from anywhere else is refused before its code runs (`CHECKOUT_MISMATCH`). A script that is started directly also refuses modules that were loaded before it from elsewhere. Older checkouts elsewhere are left alone.
* **The alert address must not be blank.** Preflight and `tools/ops_status.py` use the same check, and a list with one blank entry is refused. Only the number of addresses is read into the campaign, never an address.
* **No secrets in receipts.** Receipts exclude evidence references, tokens, email addresses, URLs, raw driver errors, and posting content.
* **A failed step names the exception class and the place in the code** (`failure`), never the message.
* **Do not edit `delta_adapters.CONFLICTS` during a campaign.** Any unlisted Delta conflict condition is a `BLOCKED` finding and stops the session.
* Nothing is dropped after the campaign without separate Driver approval.

## Start and resume

From a clean checkout of the campaign commit, with the SDK environment of [databricks_agent_operations.md](databricks_agent_operations.md):

```powershell
$env:TZ = 'UTC0'; python -B -m tests.runtime_campaign.run --profile <name> --campaign <32 hex> --receipts <folder outside the repository> --approval APPROVE_PHASE_9_TEST_ONLY:<32 hex> --stop-after probes_unknown_outcome
```

The same command without `--stop-after`, or with a later step, continues from the receipts. **`-B` is required:** otherwise Python writes `__pycache__` folders into the checkout, and the campaign refuses to run from a checkout with untracked files. **`TZ=UTC0` is required too:** the Bronze and Silver services pass UTC times without a zone to Spark, and a local client in another zone would store them shifted. The sign-in is checked at the start: the client must read the expiry of its token correctly, or it would not renew it and be refused after an hour, as in campaign `996c5c24…`. The commit must be the same. A `FAIL` or `BLOCKED` receipt ends the campaign: correct, commit, and start a new campaign ID.

**Part 3 also needs `--alert-confirmed`**, after the operator has seen the alert of step 8. Without it the campaign pauses before step 14 (`PAUSED`), writes no receipt for it, and the command can be repeated with the flag.

**If the local computer sleeps or the process ends during a step, repeat the same command.** Before a night starts, its date and label are stored next to the receipts, then its job run ID (`<campaign>_state_*.json`). Every start also has an idempotency key, so a repetition finds the same run and never starts a second one. Do not edit or delete these files. Repeating a command whose `--stop-after` step has already passed does nothing.

| Interrupted in | What the repeated command does |
| --- | --- |
| 1, 2, 14–16 | Runs the step again |
| 13 | Continues with the first script that has not passed |
| **3–5** | **Fails on the leftovers of the first attempt. Start again with a new campaign ID.** Only campaign tables are affected; it costs part 1 |
| 6 | Runs the step again |
| 7–10 | Finds the same job run, waits for it and judges it. The run's own duration counts, not the local clock. A repair is never started twice |
| 11, 12 | Continues. If the publisher guard is still held, it pauses (`PAUSED`) until an operator followed section 7 of [snapshot_publisher.md](snapshot_publisher.md) |

**If Databricks gives no answer** (sign-in refused, quota or rate limit, server error, no connection), the campaign pauses and writes no receipt. Losing sight of a run is no verdict about it. Runs that were started go on, and the repeated command finds them.

* A question about a job run is repeated for ten minutes before the campaign pauses. **Known fault:** without a network, or when Databricks throttles, the SDK repeats each question itself, and the pause can come after up to 3.6 hours. This and other open findings are in [phase_9_closure.md](phase_9_closure.md#local-evidence). Correct them before another campaign.
* If a step fails, the campaign first checks whether its Spark session still answers. If not, it pauses instead of writing `FAIL`. Steps 3 to 5 are the exception: they cannot be repeated.
* A pause in step 9 **before** the cancellation can lose the campaign, because the night goes on and ends. Repeat the command at once.
* An outage that is over again when the check runs can still end a script of step 13 as failed.

If a job run takes longer than 50 minutes, the command also pauses. Look at the run before repeating it.

## Sessions

Compute runs out for the rest of the day when the quota is used up, so the campaign has three parts. Each ends in a safe state.

| Part | Steps | Expected | Measured | Why the break is safe |
| --- | --- | --- | --- | --- |
| 1 · Probes | 1–6, `--stop-after probes_unknown_outcome` | 25–35 min | 18 min | Only campaign tables were written |
| 2 · Nights | 7–12, `--stop-after revocation` | 75–95 min | 64 min, sum of the steps | **Not divisible across days:** the rollback needs S1, which expires 30 hours after step 7 |
| 3 · Scripts and comparison | 13–16 | 130 to 175 min, estimated | 187 min | The scripts use their own synthetic sources |

## Ordered steps

`Max` is the limit after which a step fails. It is not the expected time.

| # | Step | Max | Action | Expected result | Stop condition | Leaves behind |
| ---: | --- | ---: | --- | --- | --- | --- |
| 1 | `preflight` | 3 min | Check isolation, the deployed job (tasks, commit, paused, idle, failure alert), guards, unfinished work, and the 21 production targets | All checks pass; baseline recorded | Other commit or tasks, active schedule or run, **no usable alert address**, held guard, unfinished run | Nothing |
| 2 | `apply_scripts` | 3 min | Apply the reviewed scripts 19 and 20 | 3 `Serializable` tables, 5 constraints, guard free, health table and volume | Digest mismatch, SQL error, missing constraint | Tables of scripts 19 and 20 |
| 3 | `probes_provision` | 3 min | Create the campaign tables | Same constraints, guard at generation 0 | Any difference | `joblens.test.pub9_<campaign>_*` |
| 4 | `probes_compatibility` | 5 min | All adapter statements, all constraints, 2,000,000 bytes, six trailing line breaks, damaged guard rows, **logger hygiene** with two threads | All pass; no parameter in any log | An accepted bad row, a leaked parameter | Rows in campaign tables |
| 5 | `probes_contention` | 20 min | 6 kinds of race, 3 rounds each, one at a time, two independent sessions | One winner and one effect; native conflict names recorded | No or two winners, wrong effect, **unlisted conflict name** | Rows in campaign tables |
| 6 | `probes_unknown_outcome` | 7 min | Interrupt a running pointer write from outside, watch it, then write a newer pointer | The server confirms the interruption. The write counts as unknown, never as a conflict; a late landing changes nothing newer | The statement failed on its own, was treated as a conflict, or the newer pointer changes | One row in campaign tables |
| 7 | `night_one` | 30 min | Complete nightly job | `COMPLETE`, S1 live, 30-hour expiry, health recorded, guards free. From the query history: one quality `MERGE` each for Bronze and Silver, Gold metadata reads in parallel. No private text in the task output | Anything missing | S1 |
| 8 | `failed_night` | 30 min | Nightly job whose publication meets an object with other content | Night and publication `FAILED`; S1 live byte for byte; guards free | S1 changed, a held guard | One failed night, one conflicting object |
| 9 | `cancelled_takeover` | 45 min | Cancel a night while its Silver run is open in `metadata_pipeline_runs`, then start another job run | **Taken over:** data finished with the original run IDs, new night `COMPLETE`. **Or a safe refusal:** ownership unchanged | Cancelled outside Silver, takeover without proof, changed identity, changed S1 | A cancelled night, usually S2 |
| 10 | `night_two` | 30 min | Verify the second complete night. Only after a refusal: repair the cancelled run | S2 live, S1 `SUPERSEDED` | S1 missing or not superseded | S2 |
| 11 | `rollback` | 5 min | Roll back to S1 | S1 live byte for byte, S2 `SUPERSEDED` | Any difference | S1 live |
| 12 | `revocation` | 5 min | Revoke S1 | No pointer, no files of S1, purge still pending | Anything left | No live snapshot |
| 13 | `integration_scripts` | 300 min | The five Bronze and Silver scripts deferred by package C. Before the first Silver script one Silver run processes what the Bronze scripts left behind | 35/35, 2/2, 24/24, 9/9 and 7/7 | Any failed or missing case, or code from another checkout | Synthetic `mocksource` rows |
| 14 | `test_alert` | 2 min | Confirm that the alert of step 8 arrived (`--alert-confirmed`) | Alert configured and confirmed | No address. Without the confirmation: a pause, not a failure | Nothing |
| 15 | `status_checker` | 2 min | `tools/ops_status.py` without compute | A status with the paused schedule. The level is that of the last recorded night. After the revocation it can still be OK, as it was on 2027-01-01 | Health file missing | Nothing |
| 16 | `compare_phase_8` | 3 min | Compare production, time and statements | 21 targets unchanged; difference to 18 minutes and 863 statements recorded | Any changed production target | Nothing |

## Compute budget

| Work | Runs | Basis | Expected |
| --- | --- | --- | --- |
| Setup and probes | none | 12 races took 18 min in Phase 8 | 25–35 min |
| Night one, failed night | 2 | 17–18 min each in Phase 8 | 36 min |
| Cancelled night, takeover night | 2 | Cancelled in Silver after 6–8 min; the takeover also finishes Silver | 30–35 min |
| Repair, only after a refusal | 0–1 | 12–15 min | 0–15 min |
| Rollback, revocation, checks | none | | 5–8 min |
| Integration scripts | none | Measured: 186 min. The estimate came from 58 ingestions and 29 Silver runs, with times of Phase 8 and the pauses of the local client | 120–165 min |
| **Total** | **4 job runs** | | **about 4 to 5 hours over three sessions** |

The previous plan needed six job runs for the same evidence: two complete nights, a failed night, a cancelled and a takeover run, and an alert run. Now the takeover night is also the second complete night, and the failed night also triggers the test alert. The Free Edition quota itself is not published, so whether one part fits into a day is unknown.

## Coverage

| Requirement | Step |
| --- | --- |
| Scripts 19 and 20, exact 2,000,000 bytes, six line breaks | 2, 4 |
| Six kinds of race, native conflict classification | 5 |
| Unknown outcomes and late statements | 6 |
| Logger hygiene | 4, 7 |
| Durable successful night, health, compute-free checker | 7, 10, 15 |
| Failed night keeps the previous snapshot | 8 |
| Batched Bronze and Silver `MERGE`, parallel Gold reads | 7, 13 |
| Recovery and takeover | 9, 10 |
| Rollback and revocation | 11, 12 |
| Production isolation | 1, 16 |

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

1. Exact Delta conflicts for all 6 race kinds. If the client delivers only an exception class, the receipt records the class and, for information, the name quoted at the start of the message.
2. Whether Spark Connect supports named parameters, `BINARY` round-trip, and `2,000,000`-byte payloads cleanly in this workspace.
3. Whether a dropped Spark Connect statement can still land after client error (`settled_writes=False`).
4. Whether PySpark writes zero bound statement parameters to the Databricks job log under `_unlogged()` (including concurrent threads).
5. Whether Databricks/Photon enforces `valid_publication_object` (including `LIKE '%.json'` under default `UTF8_BINARY` collation) to reject all 6 trailing line breaks. **Deferred note:** replacing `$` in `RLIKE` with an explicit end-of-input anchor / regex hardening is recorded as a deferred finding, not an authorization to alter script 19 here.
6. Whether `20_operational_health_test.sql` and real Jobs/Files API checks behave as modeled without starting compute.
7. Actual night duration, statement counts, and Free Edition quota consumption with durable publication enabled.
8. Whether the corrected termination check lets another job run take over, including how late the query history is.
9. Whether the closing task can write to the health volume and read `latest.json` back.
10. How long the five integration scripts take.
11. Whether an interrupted statement reports `OPERATION_CANCELED`. Another name is recorded and listed as not checked.
12. How the Jobs API describes a cancelled run whose Silver statement was still running. The rule for runs with a failed task rests on three recorded runs of Phase 8.

## Exit and handoff

Stop after step 16 (or the first `FAIL`/`BLOCKED` step). Archive every receipt JSON with SHA-256 digests and report any `unlisted_conflicts` verbatim. Enabling the nightly schedule remains a separate Driver approval after durable publication acceptance.

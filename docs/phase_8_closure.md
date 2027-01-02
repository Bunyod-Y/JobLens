# Phase 8 closure record

**Status 2026-12-31: accepted for test-only operation, started by hand.** This is not approval for unattended runs or public publication. The nightly schedule stays PAUSED until durable publication (stage 8C) is accepted.

**Correction, 2027-01-01:** point 6 of *Required before the schedule is enabled* is wrong in one detail. Only `pause_status` in the job file decides. The preset of the `test` target never replaces a value that is set.

This record describes Phase 8 only. Stage 8C and the requirements below are continued in [phase_9_closure.md](phase_9_closure.md).

## Accepted candidate

| | |
| --- | --- |
| Commit | `2b91a71eb984b7205f0c9426136055a0271c4bd9` |
| Tree | `f8b789aa43c41f10bc31f7e0155854db8697bdde` |
| Baseline | `f037d3570650ddbb51bf2ccfc1c703e9a0f88c0f` |

The only changes after the accepted commit are this record, the wording of the bundle decision in [orchestration.md](orchestration.md), and the corrected runtime harness with its test and manifest rule. The application code is unchanged.

## Scope

* One Lakeflow job with six tasks builds a night: Bronze, Silver, Gold and a rehearsal of the publication. The accepted services are called unchanged.
* Stage 8A (local implementation) and stage 8B (test deployment and validation) are complete. Stages 8C (durable test publication) and 8D (enable the schedule) are not started.
* Synthetic source, `joblens.test` tables, no public output.

Statements in [orchestration.md](orchestration.md), [phase_8_runtime_manifest.md](phase_8_runtime_manifest.md) and setup scripts 17 and 18 that nothing has run, been applied or been deployed were written before the campaigns below. The scripts are left as they are because the probes check their digests.

## Accepted evidence

Runtime validation took place on 30 and 31 December 2026.

| Evidence | Result | Receipt |
| --- | --- | --- |
| Independent local regression | 152/152 PASS | Reported by the Driver, no receipt file |
| RT01 preflight and setup scripts 17 and 18 | PASS. Both scripts match the reviewed digests | 1, 2 |
| RT02 SQL compatibility | 24/24 PASS, in both campaigns | 3, 9 |
| RT02 contention | PASS in the corrected campaign: 12 races, one winner and one effect each, no retries. **The first campaign was BLOCKED**, see below | 4, 10 |
| RT03 bundle deployment | PASS. One job, 82 files, strict validation, schedule PAUSED | 5 |
| RT04 two nights | PASS. Both `COMPLETE`, 60 quality checks passed, 30-hour expiry | 6 |
| RT05 recovery and termination evidence | PASS. Bronze and Silver continued after a cancellation, by repairing the same job run | 7 |
| RT06 queueing, failure reporting, production | PASS after the held Gold guard was released, see below | 8, 11, 12 |
| Fresh Gold run `8e589627-be71-4a17-89d8-7821b4e111db` | 12 quality checks PASS, 13 lineage rows, ready | 12 |
| Gold guard | Free at generation 36 | 12 |
| Orchestration guard | Free at generation 18 | 8, 12 |
| Production | 21 targets unchanged: 12 empty tables and 9 that do not exist | 1, 8, 12 |

Two results changed after they were first recorded:

* **RT02.** In the first campaign the first `create` race ended with two losers and one row, so the campaign stopped as BLOCKED. The corrected campaign repeated all four races three times on new tables.
* **RT06.** The deliberately cancelled Gold run `452633b8-918b-51b5-9ff0-762dce1379e2` still held the Gold guard at generation 35, so RT06 was recorded as `PASS_WITH_BLOCKED_ITEMS`. The guard was released after proof that the job run and all its statements had ended.

## Receipts

The receipts are in the volume `joblens.test.gold_validation_evidence`. A copy is in the local recovery archive, together with the records of the eight validation job runs. SHA-256 is over the file as stored.

Main campaign `49e4b3e32e0445bb916fdf0046b2e73d` (probe tables `5cba67c432484762b9388f12427ffb71`):

| # | File, after the campaign prefix | SHA-256 |
| --- | --- | --- |
| 1 | `_rt01_preflight.json` | `d5fda8bef286924a65cbdb9bcb91d0856621e2aa8f63be21ffc53f1a7dcaada2` |
| 2 | `_rt01_migrations.json` | `bd751817d555d29a355d8fc6ffcb5b2aac7f71526e321ccbd7ee6bfa9c19776c` |
| 3 | `_rt02_compatibility.json` | `6899417fc165521d3c3f90289c619416c9ca5689e3e996584723611e4c525730` |
| 4 | `_rt02_contention_blocked.json` | `dc9e7d2924ec72c670ed1148e5d01b0f62a737652f0f65c94423e74fabb00d1b` |
| 5 | `_rt03_deployment.json` | `f9485c00e2da03dd2d24d7cb8f4a8b71b4c88d2222c322cff460387842a29c2a` |
| 6 | `_rt04_two_nights.json` | `791553fc22db767227493ed736b8bfede36f8505e952607f65021964ab90d133` |
| 7 | `_rt05_recovery_termination.json` | `0163c0bdda8159f7df386e3b46199aace27784689e499d4552cbf405bd7d6733` |
| 8 | `_rt06_final.json` | `0091bad2956b697af72735dde3ed752145a409fbb861d301fe46a754a75a35b0` |

Corrected contention campaign `1dfd087259d74cbea507554f1ea5acf7`:

| # | File, after the campaign prefix | SHA-256 |
| --- | --- | --- |
| 9 | `_provisioning.json` | `c507b17ee9f7500fa3cdda95cdc32c4dabf505eafae6aaa11331c42e5b571fed` |
| 10 | `_rt02_contention_revalidated.json` | `c7ffdf0dee55bbdb017a43fbfbb89ab10bb6c5cad97e6615f2fd9ae6fe4d6299` |
| 11 | `_gold_guard_35_released.json` | `3642710a0c91508100c3f4ebf05afdf84ee3d8244eb029bfeebd1d1f3d49c228` |
| 12 | `_phase8_final_completion.json` | `f57f397727a50b4ca9624c1f1c9f3f2f937bdd076ac389864d478ebd30a65c8e` |

## Correction of the runtime harness

The accepted commit has the version of the harness that led to the blocked campaign. The corrected version was made in the Databricks checkout and added to this repository afterwards, byte for byte. The application code was not affected: all 82 deployed files match the accepted commit.

| `tests/orchestration_runtime/probes.py` | SHA-256 |
| --- | --- |
| Accepted commit | `704ce4a272f5f048e562546d6fd472984ece4f0493ac33fd447a74dcf63b6344` |
| Corrected, named in receipt 10, now in this repository | `587174184e0c04223ed7a28cd5d39c249b4df17b6ea7dda6f3394a6145909d79` |

The whole difference, in `contend`:

```diff
     kind, offset = armed["kind"], 0 if worker == "A" else 1
+    if kind in ("create", "sequence"):
+        require(not store._rows("admission_sequence = :sequence", sequence=armed["sequence"]),
+                "Create-race target was pre-armed by another probe")
     try:
```

* **Likely cause.** Arming a `save` race inserts a row. If that happens after a `create` race was armed and before it runs, the row takes the target of the `create` race and both sessions lose correctly. The local stand-in reproduces this result, including the execution ID in receipt 4. The receipt does not record the order of arming, so this is an explanation and not proof.
* **Added with it.** A regression test that fails on the earlier version, and the rule to finish one race before arming the next in [phase_8_runtime_manifest.md](phase_8_runtime_manifest.md). The local orchestration suite has 153 tests with it. No campaign was repeated.
* **Remaining gap.** The code that drove the campaigns and wrote the receipts, released the Gold guard and started the fresh Gold run was not found in the workspace folders or in this repository. The receipts record the results, not those steps.

## Limitations

* **Automatic takeover by another job run has not been seen to succeed.** The job run that tested it was refused in both attempts: a running statement could not be attributed to a job. That is the safe outcome. The same job run was proven ended later. Expect that an operator may have to act after an interrupted night. No night has ended as `RECOVERED_DATA_ONLY` in the receipts.
* **How the cancelled Gold night was closed is not recorded.** Its Gold run is `FAILED` and the orchestration guard is free, but no receipt describes that step.
* **The fresh Gold run was not a nightly run.** It was built directly on the Bronze and Silver runs of the cancelled Gold night. Complete nights through the job are proven by RT04 and RT05.
* **The publication rehearsal leaves nothing behind** (`durable: false`). Replacing or keeping an earlier published snapshot is not exercised.
* The delay until the query history shows a run as settled was not measured. Free Edition quota was not measured either. A complete night took about 18 minutes.
* The final receipt leaves its field for publication and external calls empty. The safety switches in the accepted commit forbid both.
* All data is synthetic. The limits of the existing services in section 9 of [orchestration.md](orchestration.md) still apply.

## Required before the schedule is enabled

1. **Durable publication (stage 8C), accepted by the Driver.** Version files, pointer, registry and publisher guard must outlive the task, and a failed night must leave the previous snapshot in place. **This is mandatory.**
2. **An alert address.** The deployed job has none, so a failed night would notify nobody. Set it in the local variable overrides and deploy again.
3. **An operator** who can follow the runbook for a held guard, an interrupted night and a refused takeover.
4. **A decision on takeover:** show one successful automatic takeover by another job run, or accept that an operator settles every interrupted night.
5. **Quota** checked for one night per day, including one repair.
6. **Separate Driver approval for stage 8D.** Enable the schedule in the bundle, not in the workspace: both the job file and the `test` target set it to PAUSED, and the next deployment would pause it again.

Public publication also needs everything listed in [phase_7_closure.md](phase_7_closure.md).

## Left in place

Nothing was deleted. The `test` schema still has the six probe tables `orch8_5cba67c4…_*` and `orch8_1dfd0872…_*`, the seeded synthetic source with its eight test permissions, and the cancelled Gold run with its 13 pinned inputs and a snapshot in `BUILDING`. The paused job stays deployed. Removing any of this needs Driver approval.

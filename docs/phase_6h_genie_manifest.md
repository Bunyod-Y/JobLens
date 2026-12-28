# Phase 6H-D · Genie test-only execution manifest

Prepared against feb9a7383ee20e4267d6266a962430c05801ee3d with the local 6H-D candidate commit.
Execution requires a separate Driver decision. No provisioning happens on import.
Use the exact commit recorded by the Driver. The baseline alone lacks this harness.

## Execution boundary

Use a dedicated Serverless notebook session per execution, with retries, background jobs and
other writers disabled. Only the two GL-45 workers overlap. No shared notebook interpreter.
Use a principal restricted to test writes, read-only production counts and catalog visibility. Require
independent confirmation of complete catalog visibility, including schemas without tables,
and a change-audit window for transient production DDL. If visibility or coverage is uncertain,
stop before provisioning. Never infer ABSENT from a permission error. No secrets in outputs.

The input contract is an approved synthetic upstream run pair per fixture. Obtain actual IDs
and UTC cutoffs from the test ledger. Never manufacture upstream success, permissions or DQ.
Use V1 only. The shared test namespace must already have the required Silver and metadata
columns, including dictionary_reference_time and observation_order. If missing, stop.
Do not apply scripts 11–14. No live adapters, reprocessing jobs, production DDL, publication,
public metrics or exporter. Existing test rows and disposable evidence remain in place.

In each fresh session, set the working directory to the reviewed repository root. Import
from this checkout only. Start the receipt before the first write. Keep the original receipt
in restricted review evidence across sessions. Do not recapture it as a substitute baseline.

```python
import json
from pathlib import Path
from tests.gold_runtime import evidence as ev
from data_platform.gold.context import BuildSpec
from tests.gold_runtime import safety as gate, snapshots as snap, probes, recovery as rec

assert Path(gate.__file__).resolve().parents[2] == Path.cwd().resolve()
spark.conf.set("spark.sql.session.timeZone", "UTC")
gate.svc._session()
gate.inputs.isolated()
assert len(gate.inputs.dependencies()) == 13
assert all(n.startswith("joblens.test.") for n in gate.inputs.dependencies().values())
assert "dictionary_reference_time" in spark.table(gate.table("metadata","pipeline_runs")).columns
assert "observation_order" in spark.table(gate.table("metadata","posting_observations")).columns

def keep(label, data):
    checksum = ev.save(volume, campaign, label, data)
    print(label, checksum)  # record only this receipt reference in the restricted operator log

def restore(label):
    return ev.load(volume, campaign, label, checksums[label])

def scope(pair):
    return BuildSpec(**pair)

def guarded(before, fn, *args):
    gate.confirm_production(before)
    try:
        return fn(*args)
    finally:
        gate.confirm_production(before)
```

## 0 · Allocate durable identifiers once

Supply volume as the name of an existing private, operator-approved test volume under
/Volumes/joblens/test. Do not provision volumes here. Require exclusive create and readback.
Store the campaign ID, candidate SHA, execution IDs and SHA-256 receipts in a separate
restricted change record. Never log tickets, guard tokens, permission evidence or raw rows.

```python
batch = ev.allocate()
campaign = batch["campaign"]
print(campaign)
keep("batch", batch)
runs = batch["runs"]
assert len(set(runs.values())) == 16
late_key, flip_key, resolved_key = [
    "test_publisher:GB:" + batch["postings"][k] for k in ("late","flip","resolved")]
```

Every campaign uses a fresh UUID namespace for source job IDs and separate canonical
run UUIDs. Check generated posting keys against the test ledger, postings, observations and
history before preparing upstream fixtures. Stop on any collision. Never repurpose existing
IDs. The harness refuses reused Gold IDs. Capture upstream Bronze/Silver UUIDs separately
from their actual successful ledger rows. Reserve them before staging. No upstream fixture
writes are performed by this notebook. Existing data with the same scope or conflicting
grants requires a different approved isolated fixture window.

Use a restricted operator-provided object named `manifest`. It contains
`visibility_receipt`, `empty`, `A` and, once available, `B`. Each of the three nested fixture objects must supply exactly
`bronze_run_id`, `silver_run_id`, `source_id`, `country_code`, `role_id`,
`as_of_at` (UTC ISO Z), `period_start`, `period_end` (ISO dates, exclusive end),
`dictionary_version` (1), `planned_pages`, `source_reported_total` and `stable_total`
(true). Omit snapshot_id. Save each fresh UUID before its first invocation. Never regenerate
one for a retry. Never use placeholders in an execution.

### Fixture contract

Use only the existing authorized V1 mock sources below, GB, data_engineer and a completed
UTC reporting window [D, D+3 days). D is a Driver-selected UTC midnight. Select cutoffs
after the respective fixture events and no earlier than the Bronze start. Freeze upstream
writes at each barrier. Require one successful manifest page numbered 1, stable source
totals, exact checkpoints, successful upstream DQ and active evidenced grants. Stop if
the actual records disagree. These are fixture specifications, never fabricated receipts.

| Pair | Synthetic fixture | Expected result |
| --- | --- | --- |
| empty | mocksource, no prior state, one successful page containing zero records | COMPLETE verified_empty, zero cards and zero counts on all three days |
| A | test_publisher, two records for late and flip, both ACTIVE and displayable, published D and D+1 | two current keys, two cards, both in role |
| B | same two keys, new historical business state for late between its initial and latest A states, flip changes to an unmatched role | one active key, one card, previous A unchanged |

For A use two distinct valid posting titles, nonblank fixture companies, approved
https://publisher.example/jobs/ links ending in the generated source IDs, and V1 SQL skill
evidence on the late key. Retain an earlier A history event at D and latest at D+2 for
late. In B insert the distinct D+1 event using separately authorized upstream test evidence.
The A snapshot must predate availability of B. Verify actual counts against the two controls.
Optional GL-26 requires independently approved resolved quarantine evidence on a separate
fixture scope or run. Never add a third key to A or B merely to run GL-26.

### Restart procedure

Rerun only the import and helper cell. Recover volume, campaign and checksums from the
restricted change record, then load saved values with restore("batch"), restore("before")
and restore("manifest_A") or restore("manifest_B"). Reconstruct runs, keys and BuildSpec
objects from the same receipts. Restore the exact ticket or race and outcome records before
operator review. Stop on missing receipts, digest mismatch or unclear results. Never infer
termination from a restart. Save scenario outputs and failures with unique labels and
capture plan text, query IDs and execution history in the same restricted evidence store.

## 1 · GL-44 and provisioning

```python
start_us = ev.clock_us()
keep("start", start_us)
keep("manifest_A", manifest)
before = gate.production(manifest["visibility_receipt"])
keep("before", before)
print(list(gate.verified_sql()))
# Pause here for the operator to verify the receipt and approve test provisioning.
targets = gate.provision(before)
keep("targets", targets)
```

The only setup inputs are the following normalized UTF-8 files with LF line endings.
The runner validates both SHA-256 values and the nine exact CREATE targets before DDL.

| Order | File in data_platform/setup | SHA-256 |
| --- | --- | --- |
| 1 | 15_gold_test_twins.sql | 6a5ce5b38c85424732c3aa914b1e4266a28e2fc29e199976ae9b6241281722a8 |
| 2 | 16_gold_test_ownership.sql | cb2d9a15c042f6be206b134c6902e8ddb4fc290d045cd9ac0c67d77f306fb75e |

15 creates seven joblens.test.gold_* twins and joblens.test.metadata_gold_build_inputs
if absent. 16 conditionally creates joblens.test.metadata_gold_writer_guard as a Serializable
Delta singleton with resource gold, initial generation zero and empty owner. Do not reseed,
reset, replace or expire an existing guard. Stop on schema drift or a held guard.

Record ABSENT for production Gold tables missing from a fully visible inventory.
Compare the complete before/after table-name inventory of bronze, silver, gold, metadata and
quarantine plus identity and head version of each monitored production target that exists.
Require exact zero counts for all 12 existing operational tables and every present Gold target.
The twelve are bronze.adzuna_jobs, bronze.latest_payload_hash, silver.job_postings,
silver.job_postings_history, silver.job_skills, quarantine.rejected_postings and metadata
pipeline_runs, query_manifests, checkpoints, posting_observations, data_quality_results and
snapshot_registry. Missing operational tables block execution. Check audit evidence for any transient CREATE, REPLACE or DROP
between receipts. Inventory equality alone cannot exclude transient changes.

## 2 · GL-38 and populated control

Run empty first on a separate clean mock scope with a successful zero-record manifest,
complete checkpoint and no prior Silver state. A must be populated with complete coverage,
a current in-role posting, at least one displayable card and fewer than 20 planned pages.
A and B must use the same mock source, GB and data_engineer. Permitted sources are
mocksource, mock and test_publisher. Use only ones already authorized. Freeze upstream
writes during each build. Do not stage B until A and its negative control have finished.

```python
E, A = scope(manifest["empty"]), scope(manifest["A"])
e, a, b = runs["empty"], runs["A"], runs["B"]
keep("empty", guarded(before, snap.empty, e, E))
control = guarded(before, snap.build, a, A)
keep("A", control)
assert (control["posting_count"], control["card_count"]) == (2, 2)
for case in ("PARTIAL", "UNKNOWN", "NO_DATA", "FAILED"):
    keep(case, guarded(before, snap.incomplete, runs[case], A, case))
```

Require verified empty COMPLETE and zero homepage/card counts. Missing coverage must remain
UNKNOWN. The partial control deliberately increments planned pages, persists PARTIAL, records
critical failure, ends FAILED, cannot be ready and writes no other business rows. Expected negatives must be reported separately. UNKNOWN omits total stability and returns
missing_evidence. NO_DATA has no plan and returns PARTIAL/no_pages_planned. FAILED
injects only a request veto and returns PARTIAL/request_failure. PARTIAL must report
pages_missing. All four build attempts end FAILED with no readiness or downstream writes.
The separate blocked permission run below ends BLOCKED. The empty probe also checks
the exact stable 0/0 plan, failed requests and missing evidence without persisting synthetic
success. Both daily measures must be NULL on incomplete empty windows. Never retry a
negative as a successful build.

## 3 · Pinned inputs, dictionaries, authorization and lineage

```python
keep("GL27", guarded(before, probes.stale_skill, a))
keep("GL28", guarded(before, probes.dictionaries, a))
keep("GL33", guarded(before, probes.revocations, a, runs["blocked"], A))
keep("GL39", guarded(before, probes.identities, a))
keep("lineage", guarded(before, probes.lineage, a))
keep("terminal_A", guarded(before, snap.terminal, a))
```

Keep disposable table names with the receipt. Negative routes are scoped to a single Python
process. The dictionary mutations are in-memory expressions on pinned test Delta reads.
For GL-28, the unaligned fixture retains nonempty V1 rows and projects an in-memory
version sentinel of -1 on one side only. It must fail independently of the zero-row case.
GL-27 advances a disposable stale skill table to an empty head, then reads the earlier
Delta version alongside pinned current skills. Require the actual service error Stale skill
evidence before any business output beyond the simulated coverage write. GL-28 checks
duplicate conflicting labels, one microsecond before effective_from, inclusive start and
one microsecond before effective_to, plus the original four rejection classes per dictionary.
GL-33 uses separate private copies for a single active veto after ten expired approvals
and an overlapping approval plus veto. Require DENIED, REVOKED, active REVOKED record
in both cases. The non-overlap run must block without coverage writes. Restore live routing
and verify readiness of A. Only disposable tables named joblens.test.gold6h_<random hex> receive synthetic permission
or lineage changes. No shared grants, dictionaries, Silver tables or saved pins are rewritten.
Identity substitution uses two fresh equal-version objects and never drops a table.

## 4 · Late event, role change and plans

Wait for separately approved synthetic upstream B evidence. B must include a new historical
version earlier than A's latest state for late_key and an actual analytical role-membership
change for flip_key. A must still be ready and its Delta versions retained. Do not use
this harness to seed or modify upstream history.

```python
keep("manifest_B", manifest)
B = scope(manifest["B"])
counts = guarded(before, snap.changed, a, b, B, late_key, flip_key)
keep("role_change", counts)
assert [c["job_explorer"] for c in counts] == [2, 1]
keep("terminal_B", guarded(before, snap.terminal, b))
# Supplemental only, with a separately approved resolved fixture and its ready run.
# guarded(before, probes.quarantine_clock, resolved_run, resolved_key)
```

Capture all seven formatted plans. Inspect joins, filters, exchanges and the global row-ID
sort. The scalar denominator cross join and bounded day spine are intentional. Reject
unbounded products, Python UDFs, unexpected sources, unscoped deletes or overwrites.
Harness pilot ceilings are 31 days, 20 pages, 500 source records and current keys,
5,000 history/observation/relationship rows per input and 2,000 rows per reconciled output.
These are test execution limits. They do not alter Gold analytical populations. Review query
profiles for bytes scanned and spill. A row cap is not proof of bounded physical scans.

## 5 · GL-41 interruption and operator recovery

Run one boundary at a time, starting with the first. Stop after each interruption and preserve
the ticket privately. Do not include guard tokens in general logs. Use the actual task execution
identifier. Each boundary uses a fresh logical UUID. Reuse the same UUID for its recovery.
Use the known-good B scope with no overlapping writers. No loop may automatically release a guard.

```python
rid = runs[point]
keep(point + "_intent", dict(rid=rid, execution=execution_id))
ticket = guarded(before, rec.interrupt, rid, B, point, execution_id)
keep(point + "_ticket", ticket)
```

The controlled exception fires after the real dataset MERGE and readback, before its DQ
record. Expect RUNNING, readiness false and the guard retained. Stop the execution and
session. In the operator console independently verify the task has terminated, all statements
and retries have ended and the owner has no outstanding work. Review task and query histories.
A notebook cell returning, elapsed time or an idle session is insufficient. Preserve the exact
claim and inventory digest. If any evidence is missing or a write outcome is unknown, freeze
the scope and escalate. Never release based on age. A new session must load the sealed ticket,
original receipt and evidence. The operator supplies audit references and actual observed values.
The following declaration records human verification. It does not query a control plane.

```python
ticket = restore(point + "_ticket")
proof = rec.StopProof(**operator_record)
keep(point + "_proof", operator_record)
keep(point + "_recovered", guarded(before, rec.resume, ticket, proof))
keep(point + "_terminal", guarded(before, snap.terminal, ticket["claim"]["run_id"]))
```

Each operator_record has fields execution, termination_record, statement_history, operator,
approval, terminated (true) and outstanding_statements (integer zero). Compare the exact
table ID, owner token, run ID and generation before conditional release. The harness calls
build_gold with the original ID alone, compares saved context and reconciles all seven tables.
On release uncertainty do not repeat the command. Inspect guard, run, statement history,
registry and inputs. A second failure requires a new operator decision.

| Approved injection ID | After dataset |
| --- | --- |
| G-F01 | source_coverage |
| G-F02 | job_explorer |
| G-F03 | filter_options |
| G-F04 | homepage_metrics |
| G-F05 | skill_demand |
| G-F06 | market_trends |
| G-F07 | salary_statistics |

The Driver approved these boundaries in actual write order. They simulate interruption after acknowledged
writes. They do not simulate a lost transport acknowledgement or every lifecycle failure.

## 6 · GL-45 two-session Delta contention

```python
race = guarded(before, rec.arm, runs["race"])
keep("race", race)
# Transfer the identical race object and original receipt to two dedicated sessions.
# Independent Serverless task A only
keep("out_a", guarded(before, rec.contend, restore("race"), "A", execution_a))
```

Launch this second cell concurrently in a different Serverless execution with its own
interpreter and active Spark session. Session B must not depend on completion of task A.

```python
# Independent Serverless task B only
keep("out_b", guarded(before, rec.contend, restore("race"), "B", execution_b))
```

Both workers read the same free generation and rendezvous in a new disposable Delta table
before the real conditional UPDATE. The 180-second barrier limit only aborts waiting.
Require one verified winner, one stale/conflict loser, identical observed claim and exactly
one generation advance. No ordinary Gold writes are performed in this guard-only race.
If either task fails unexpectedly, retain evidence and stop. After both tasks and their
statements terminate, use an independent operator session with two separate stop records.

```python
race, out_a, out_b = [restore(k) for k in ("race", "out_a", "out_b")]
proofs = [rec.StopProof(**r) for r in operator_records]
keep("race_proofs", operator_records)
generation = guarded(before, rec.finish_race, race, [out_a, out_b], proofs)
keep("generation", generation)
after = gate.confirm_production(before)
keep("after", after)
end_us = ev.clock_us()
keep("end", end_us)
audit = gate.audit(restore("start"), end_us)
keep("audit", audit)
print(audit["status"])
```

### Audit and cleanup

Treat UNAVAILABLE as missing audit evidence and TRUNCATED as an incomplete review.
REVIEW_REQUIRED is not clearance. Check every candidate action and request ID against
the authorized catalog audit view, including production names, indirect object IDs, SQL
DDL, replacement and transient objects. Account for audit delivery delay. Repeat the
original window after ingestion settles and save a new uniquely labeled receipt. The
bounded system.access.audit query is a screening step only. If unavailable, delayed,
ambiguous or incomplete, record that limitation explicitly and withhold GL-44 acceptance.
Stop immediately on any production difference or unapproved production action.

Keep shared test runs, business tables, guard, receipts and original upstream evidence.
Save failure details, query IDs and newly created disposable names from statement history
even on exceptions. Never auto-clean. After Driver approval and verification of stopped
tasks, reconcile the recorded disposable names and Delta IDs against the campaign.
Only a separate operator may remove individually verified joblens.test.gold6h_<hex>
objects after the evidence retention period. No wildcard operations, shared-table drops,
guard resets or automatic ownership release. If statement termination cannot be verified,
retain ownership and stop.

## Acceptance ledger and independent handoff

| ID | Runtime evidence required |
| --- | --- |
| GL-13 | B contains a late historical event, seven previous A outputs unchanged by multiset |
| GL-27 | Stale pinned skill relationship rejected by service on disposable Delta input |
| GL-28 | Conflicting labels, effective-time boundaries, expired, disabled, missing and unaligned role and skill dictionaries each rejected |
| GL-30 | Real test grant initially ready, active veto invalidates readiness through isolated permission routing |
| GL-33 | Veto with more than ten history rows denied and readiness invalidated |
| GL-38 | Verified-empty zeros, stable zero-page refusal, FAILED, NO_DATA, BLOCKED, PARTIAL, UNKNOWN and NULL incomplete counts |
| GL-39 | Read all pinned inputs, prove time travel after head drift and detect equal-version identity substitution |
| GL-40 | Role membership changes and both seven-table readbacks match pinned recomputation |
| GL-41 | Exact claim, retained pins, same logical run and seven successful recovery readbacks per approved boundary |
| GL-42 | Seven terminal write attempts refused and no monitored test commit |
| GL-43 | Both terminal replay forms preserve all seven Gold and five metadata Delta heads and identities |
| GL-44 | Full catalog inventory, ABSENT markers, monitored versions and independent audit evidence |
| GL-45 | Two independent Delta tasks, one winner, one loser and exact generation change |
| GL-46 | Seven formatted plans, explicit caps and operator query-profile inspection |
| GL-LINEAGE | Restore 13 persisted inputs, tamper with one copied version, reject readback and readiness |

All 15 ledger IDs were matched to the original pending methods in QA commit
517e55b4be7a770b3bf1fc312753cb3771a4dda7. The names alone do not specify the
complete runtime classification. Retain the following distinctions in the evidence.

- GL-13 adds previous-snapshot immutability to late-event recomputation. GL-40 adds
  seven readbacks to role-flip equivalence. The recomputation uses the same transformation
  functions, so independent expected values remain Antigravity's responsibility.
- GL-30 adds readiness invalidation to the internal analytics gate. GL-33 exercises
  more than ten records without assuming any storage order.
- GL-39 checks pinning plus table identities. Use GL-40 reconciliation for persisted outputs.
- GL-41 names G-F01 through G-F07 without defining their boundaries in the original stub.
- GL-44 originally referenced zero production rows. The Driver requires ABSENT for missing
  objects and unchanged evidence for existing tables.
- GL-45 originally covered temporary view name collisions. Keep that independent local test
  as separate evidence. The real two-session race exercises the Delta guard only.
- GL-46 includes operator plan review and bounded fixture checks. A printed plan alone
  is not a passing assessment.
 The 6H-D Driver inventory and approved G-F01–07 boundaries govern this run. GL-26 from the earlier handoff is supplemental and requires a previously
resolved Bronze-linked posting first observed on an earlier UTC day. Mark it deferred if
the fixture is unavailable. GL-22 cross-release differencing stays deferred. BR01–35,
REC01–02 and SL01–40 remain a separately authorized runtime suite. No case becomes a pass
by importing a module, observing a mock or omitting a fixture.

The independent QA assertions and oracle are part of the integrated checkout. Preserve discrepancies and report missing cases before proceeding. Stop on any
unexpected failure or production difference. Preserve all test evidence. No cleanup,
publication, deployment or automated retry is part of this manifest.

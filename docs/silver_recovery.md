# Silver Recovery & Replay (`data_platform/silver/silver_service.py`)

## Failure points

`run_silver_processing` accepts a `failure_injection={"point": "S-Fxx"}` hook
used by the test suite to simulate a hard crash at each durable boundary.
`SilverInterrupt` carries the run id and the last durable state, exactly like
a killed process would leave things:

| Point | Durable state at crash | What recovery must converge |
| --- | --- | --- |
| S-F01 | affected keys selected, nothing written | full clean rebuild |
| S-F02 | parsed, nothing persisted | full clean rebuild |
| S-F03 | history persisted | keyed MERGE replay to identity, no duplicate versions |
| S-F04 | current persisted | current MERGE replay, no duplicates |
| S-F05 | skills persisted | skills survivor-set recompute |
| S-F06 | quarantine persisted | rejection MERGE idempotent |
| S-F07 | DQ evidence recorded | DQ MERGE idempotent re-record |
| S-F08 | checkpoint advanced | recovery finds no new events, confirms via no_new_events |

## Why recovery converges

1. **Logical run identity.** `initialize_run` returns the existing row when
   the same `run_id` is passed: a RUNNING row is treated as a crashed
   execution being recovered (no duplicate run row, no reset of evidence);
   a terminal row (SUCCESS/FAILED/BLOCKED/...) is a replay - a strict no-op
   returning the recorded outcome.
2. **Pure rebuild.** Every Silver write is a keyed MERGE over a rebuild that
   is a pure function of durable Bronze state: history on
   (posting_key, version_number), current on posting_key, skills on
   (posting_key, skill_id, dictionary_version) with a survivor-set delete
   restricted to affected keys, quarantine on
   rejection_id = run_id#payload_hash (MATCHED updates only extend
   `failed_rule_ids` and repair identity columns; resolution state is never
   reset).
3. **Monotonic watermark.** The Silver checkpoint advances only when a run
   has no critical DQ failure AND observed events beyond the current
   watermark. A recovery that only replays the checkpoint boundary leaves
   the checkpoint in place. The boundary is included to catch exact-time
   arrivals. Older arrivals can be picked up within `overlap_seconds` or
   by an explicit Silver rebuild.
4. **DQ from durable state only.** All 14 checks read the tables, not
   in-flight DataFrames, and record evidence keyed idempotently
   (`quality_result_id = run_id#check_id#table_name`), so a re-run after a
   crash re-records the same verdicts instead of duplicating rows.
5. **Quarantine anti-join.** SCD input excludes durably quarantined
   (run_id, payload_hash) pairs with a Bronze reference. Silver convergence
   compares stored rejection IDs. Pre-Bronze evidence remains independent.

## Quarantine resolution lifecycle

A rejected posting is `UNRESOLVED`. When a later Bronze version of the same
posting passes validation and is accepted into Silver, the run flips every
quarantine row of that posting to `RESOLVED` with `resolved_at` - the
rejected version itself is never resurrected into history.

## Verified by

`tests/silver/test_silver_recovery.py` (SL-34..40): replay no-op, all eight
crash points recovered in-place with the same run_id (RUNNING row, 14 DQ
PASS, single version convergence), quarantine resolution end-to-end, and
production isolation (zero rows in every production Silver/quarantine
 table).

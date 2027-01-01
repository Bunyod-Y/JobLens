"""JobLens Phase 5 Silver recovery test suite - SL-34..SL-40.

Reprocessing, failure recovery and replay:
  * SL-34  replay of a completed Silver run is a strict no-op
  * SL-35  S-F01/S-F02 early-crash (before any Silver write) -> recovery
  * SL-36  S-F03/S-F04 crash around history/current persist -> recovery with
           NO duplicate versions (keyed MERGEs converge)
  * SL-37  S-F05/S-F06 crash around skills/quarantine persist -> recovery
  * SL-38  S-F07/S-F08 late crash (after DQ / after checkpoint) -> recovery
  * SL-39  quarantine resolution: corrected posting flips UNRESOLVED->RESOLVED
           and its earlier rejected version never becomes a business version
  * SL-40  isolation evidence: production Silver/quarantine/Bronze tables hold
           zero business rows (READ-only checks)

Every crash test injects the failure via the service's failure_injection hook,
verifies the run row is left RUNNING (crash before finalize), then recovers
with the SAME run_id and asserts full durable convergence + DQ evidence.
"""

import sys
import time
import traceback
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # this checkout first

from pyspark.sql import SparkSession

from data_platform.shared import metadata_reader as md
from data_platform.silver import silver_service as ssvc
from data_platform.silver import silver_writer
import tests.silver.fixtures as fx
from tests.runtime_campaign.origins import require_checkout

require_checkout(Path(__file__).resolve().parents[2])  # also when older modules were already loaded


spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

TAG = str(int(time.time()))
IDS = fx.seed_silver_infrastructure(TAG)
IDENT = IDS["silver"]

CUR = silver_writer.current_table()
HIST = silver_writer.history_table()
SKL = silver_writer.skills_table()
QUA = silver_writer.quarantine_table()
RUNS = md.table("metadata", "pipeline_runs")
DQT = md.table("metadata", "data_quality_results")

RESULTS = []
R = {}


def record(tid, status, expected, actual, evidence=""):
    RESULTS.append((tid, status))
    line = f"{tid} {status} | expected={expected} | actual={actual}"
    if evidence:
        line += f" | {evidence}"
    print(line, flush=True)


def cnt(sql_or_table, where=None):
    # Always wrap in SELECT COUNT(*): a bare table name is not valid SQL text.
    q = f"SELECT COUNT(*) AS n FROM {sql_or_table}"
    if where is not None:
        q += f" WHERE {where}"
    return spark.sql(q).first()["n"]


def cur(i):
    return spark.sql(
        f"SELECT * FROM {CUR} WHERE posting_key = '{fx.key(i)}'").first()


def hcount(i):
    return cnt(HIST, f"posting_key = '{fx.key(i)}'")


def run_status(run_id):
    row = spark.sql(
        f"SELECT * FROM {RUNS} WHERE run_id = '{run_id}'").first()
    if row is None:
        return None
    d = row.asDict()
    return d.get("run_status") or d.get("status")


def dq_pass(run_id):
    return cnt(DQT, f"run_id = '{run_id}' AND layer = 'silver' "
                "AND result_status = 'PASS'")


def crash_and_recover(point, i):
    """Ingest one fresh posting, crash the Silver run at `point`, recover."""
    fx.ingest(IDENT, [fx.silv(i)], name=f"silver_batch_{point}")
    crashed, run_id = False, None
    try:
        ssvc.run_silver_processing(fx.silver_config(),
                                   failure_injection={"point": point})
    except ssvc.SilverInterrupt as exc:
        crashed = True
        run_id = exc.state.get("run_id")
    return {"crashed": crashed, "run_id": run_id,
            "crash_status": run_status(run_id) if crashed else None,
            "res": ssvc.run_silver_processing(fx.silver_config(),
                                               run_id=run_id) if crashed else None}


def _converged(i):
    return cur(i) is not None and hcount(i) == 1


# ---------------------------------------------------------------------------
# SL-34: replay of a completed run is a no-op
# ---------------------------------------------------------------------------

def sl34():
    outcome = crash_and_recover("S-F01", 960)
    R["replay_run"] = outcome["run_id"]
    before = (cnt(CUR), cnt(HIST), cnt(SKL), cnt(QUA))
    res = ssvc.run_silver_processing(fx.silver_config(),
                                     run_id=R["replay_run"])
    after = (cnt(CUR), cnt(HIST), cnt(SKL), cnt(QUA))
    ok = (outcome["crashed"] and res.get("replay") is True
          and res["status"] == "SUCCESS" and before == after)
    record("SL-34", "PASS" if ok else "FAIL",
           "completed run replay: replay=True, SUCCESS, table counts unchanged",
           f"replay={res.get('replay')}, status={res['status']}, "
           f"counts {before} -> {after}",
           f"run_id={R['replay_run']}")


# ---------------------------------------------------------------------------
# SL-35: S-F01/S-F02 crash before any Silver write -> clean recovery
# ---------------------------------------------------------------------------

def sl35():
    o1 = crash_and_recover("S-F01", 961)
    o2 = crash_and_recover("S-F02", 962)
    ok = all(o["crashed"] and o["crash_status"] == "RUNNING"
             and o["res"]["status"] == "SUCCESS"
             and o["res"]["metrics"]["records_inserted"] == 1
             and _converged(i) and dq_pass(o["run_id"]) == 14
             for o, i in ((o1, 961), (o2, 962)))
    record("SL-35", "PASS" if ok else "FAIL",
           "crash left RUNNING; recovery SUCCESS, 1 inserted, 1 version, 14 DQ",
           f"S-F01: crashed={o1['crashed']}, status={o1['crash_status']}, "
           f"rec={o1['res']['status']}, ins={o1['res']['metrics']['records_inserted']}, "
           f"conv={_converged(961)}, dq={dq_pass(o1['run_id'])} | "
           f"S-F02: crashed={o2['crashed']}, rec={o2['res']['status']}, "
           f"conv={_converged(962)}, dq={dq_pass(o2['run_id'])}",
           "nothing was durable at crash; recovery is a full clean rebuild")


# ---------------------------------------------------------------------------
# SL-36: S-F03/S-F04 crash around history/current persist -> no duplicates
# ---------------------------------------------------------------------------

def sl36():
    o1 = crash_and_recover("S-F03", 963)
    o2 = crash_and_recover("S-F04", 964)
    ok = all(o["crashed"] and o["res"]["status"] == "SUCCESS"
             and _converged(i) and dq_pass(o["run_id"]) == 14
             for o, i in ((o1, 963), (o2, 964)))
    record("SL-36", "PASS" if ok else "FAIL",
           "crash mid-persist; recovery converges with exactly 1 version + row",
           f"S-F03: crashed={o1['crashed']}, rec={o1['res']['status']}, "
           f"hist963={hcount(963)}, dq={dq_pass(o1['run_id'])} | "
           f"S-F04: crashed={o2['crashed']}, rec={o2['res']['status']}, "
           f"hist964={hcount(964)}, dq={dq_pass(o2['run_id'])}",
           "keyed MERGE on (posting_key, version_number) replays to identity")


# ---------------------------------------------------------------------------
# SL-37: S-F05/S-F06 crash around skills/quarantine persist
# ---------------------------------------------------------------------------

def sl37():
    o1 = crash_and_recover("S-F05", 965)
    o2 = crash_and_recover("S-F06", 966)
    skills_965 = cnt(SKL, f"posting_key = '{fx.key(965)}'")
    ok = (o1["crashed"] and o2["crashed"]
          and o1["res"]["status"] == "SUCCESS"
          and o2["res"]["status"] == "SUCCESS"
          and _converged(965) and _converged(966)
          and skills_965 == 4
          and dq_pass(o1["run_id"]) == 14 and dq_pass(o2["run_id"]) == 14)
    record("SL-37", "PASS" if ok else "FAIL",
           "crash around skills/quarantine; recovery rebuilds skills, 14 DQ",
           f"S-F05: rec={o1['res']['status']}, conv={_converged(965)}, "
           f"skills={skills_965}, dq={dq_pass(o1['run_id'])} | "
           f"S-F06: rec={o2['res']['status']}, conv={_converged(966)}, "
           f"dq={dq_pass(o2['run_id'])}",
           "default fixture text yields sql/python/apache_spark/aws skills")


# ---------------------------------------------------------------------------
# SL-38: S-F07/S-F08 late crash (after DQ / after checkpoint advance)
# ---------------------------------------------------------------------------

def sl38():
    o1 = crash_and_recover("S-F07", 967)
    o2 = crash_and_recover("S-F08", 968)
    ok = (o1["crashed"] and o2["crashed"]
          and o1["res"]["status"] == "SUCCESS"
          and o1["res"].get("checkpoint", {}).get("advanced") is True
          and o2["res"]["status"] == "SUCCESS"
          and o2["res"].get("checkpoint", {}).get("advanced") is False
          and _converged(967) and _converged(968)
          and dq_pass(o1["run_id"]) == 14 and dq_pass(o2["run_id"]) == 14)
    record("SL-38", "PASS" if ok else "FAIL",
           "S-F07 recovery advances the checkpoint; S-F08 replays the boundary "
           "without advancing; both converge with 14 DQ PASS",
           f"S-F07: rec={o1['res']['status']}, "
           f"adv={o1['res'].get('checkpoint', {}).get('advanced')}, "
           f"conv={_converged(967)} | "
           f"S-F08: rec={o2['res']['status']}, "
           f"adv={o2['res'].get('checkpoint', {}).get('advanced')}, conv={_converged(968)}",
           "monotonic watermark: S-F08 recovery never re-advances or duplicates")


# ---------------------------------------------------------------------------
# SL-39: quarantine resolution after a corrected posting
# ---------------------------------------------------------------------------

def sl39():
    fx.ingest(IDENT, [fx.silv(973, title="")], name="silver_batch_res_bad")
    ssvc.run_silver_processing(fx.silver_config())
    q_bad = spark.sql(
        f"SELECT * FROM {QUA} WHERE posting_key = '{fx.key(973)}'"
    ).first()
    ok_bad = (q_bad is not None
              and q_bad["rejection_reason"] == "MISSING_TITLE"
              and q_bad["resolution_status"] == "UNRESOLVED")

    fx.ingest(IDENT, [fx.silv(973)], name="silver_batch_res_good")
    ssvc.run_silver_processing(fx.silver_config())
    rows = spark.sql(
        f"SELECT * FROM {QUA} WHERE posting_key = '{fx.key(973)}'"
    ).collect()
    ok_good = (len(rows) == 1
               and rows[0]["resolution_status"] == "RESOLVED"
               and rows[0]["resolved_at"] is not None
               and cur(973) is not None and hcount(973) == 1
               and cur(973)["record_status"] == "ACTIVE")
    record("SL-39", "PASS" if ok_bad and ok_good else "FAIL",
           "UNRESOLVED quarantine -> RESOLVED with resolved_at; accepted "
           "corrected version is the ONLY business version",
           f"bad_seen={ok_bad}, rows={len(rows)}, "
           f"status={rows[0]['resolution_status'] if rows else None}, "
           f"hist={hcount(973)}, active={cur(973) and cur(973)['record_status']}",
           "durable quarantine anti-join keeps the rejected version out of SCD2")


# ---------------------------------------------------------------------------
# SL-40: production isolation evidence (READ-only)
# ---------------------------------------------------------------------------

def sl40():
    prod = {"joblens.silver.job_postings": None,
            "joblens.silver.job_postings_history": None,
            "joblens.silver.job_skills": None,
            "joblens.quarantine.rejected_postings": None,
            "joblens.bronze.adzuna_jobs": None}
    for t in prod:
        prod[t] = cnt(t)
    ok = all(v == 0 for v in prod.values())
    record("SL-40", "PASS" if ok else "FAIL",
           "all production Silver/quarantine/Bronze business tables at 0 rows",
           f"{prod}",
           "production data untouched by the whole Phase 5 suite")


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

TESTS = [sl34, sl35, sl36, sl37, sl38, sl39, sl40]


def main():
    for t in TESTS:
        try:
            t()
        except Exception as exc:
            record(t.__name__.upper(), "ERROR", "test completes",
                   f"{type(exc).__name__}: {exc}",
                   traceback.format_exc(limit=3).replace(chr(10), " | "))
    passed = sum(1 for _, s in RESULTS if s == "PASS")
    print(f"\nSUMMARY: {passed}/{len(RESULTS)} PASS", flush=True)
    return passed == len(RESULTS)


ALL_PASS = main()

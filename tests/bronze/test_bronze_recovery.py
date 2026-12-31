"""JobLens Phase 4 focused recovery checks (companion to the BR suite).

The F01..F08 crash matrix is executed by BR-29 in test_bronze_ingestion.py.
This file runs the remaining recovery-relevant scenarios that need durable
intermediate state inspection BEFORE the recovery replay:

  REC-01  F04 targeted reconciliation (reconcile_run) - helper catches up to an
          already-persisted Bronze batch WITHOUT duplicating Bronze rows and
          WITHOUT touching observations (Scenario H).
  REC-02  classification is never regressed on recovery: a posting persisted as
          NEW by a crashed run stays NEW in the observations written by the
          recovery replay (re-derivation from durable Bronze, not reclassification).

Run after the main suite (it expects Bronze/helper/observations populated by
BR-01). joblens.test only; no production writes.
"""

import sys
import time
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # this checkout first

from pyspark.sql import SparkSession

from data_platform.bronze import bronze_writer as bw
from data_platform.bronze import hash_reconciliation as hr
import tests.bronze.fixtures as fixtures
from tests.runtime_campaign.origins import require_checkout

require_checkout(Path(__file__).resolve().parents[2])  # also when older modules were already loaded


spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

BRONZE = bw.bronze_table()
HELPER = bw.helper_table()
RESULTS = []


def record(tid, status, expected, actual, evidence=""):
    RESULTS.append((tid, status))
    print(f"{tid} {status} | expected={expected} | actual={actual}"
          + (f" | {evidence}" if evidence else ""), flush=True)


def cnt(table, where="1=1"):
    return spark.sql(f"SELECT COUNT(*) AS n FROM {table} WHERE {where}").first()["n"]


# ---------------------------------------------------------------------------
# REC-01: Scenario H - F04 targeted reconciliation (reconcile_run)
# ---------------------------------------------------------------------------

def rec01():
    tag = str(int(time.time()))
    from data_platform.ingestion.mock_adapter import MockAdapter
    from data_platform.ingestion import ingestion_service as svc
    from data_platform.ingestion.ingestion_service import IngestionInterrupt
    import tests.bronze.fixtures as fx
    ids = fx.seed_mock_infrastructure(tag)  # sets THIS test's posting-id offset
    postings = [fixtures.posting(900 + i) for i in range(1, 6)]  # this block's 901..905
    cfg = {"pipeline_name": "phase4_recovery_h", "source_id": fixtures.MOCK_SOURCE,
           "country_code": "GB", "role_id": "de_rec_h", "role_alias": "data engineer",
           "page_size": 50, "lookback_days": 7, "budget_identity": ids["f"]}
    sc = fixtures.scenario(postings, name="scenario_H")
    try:
        svc.run_ingestion(MockAdapter(fixtures.MOCK_SOURCE, sc), cfg,
                          failure_injection={"point": "F04"})
        record("REC-01", "FAIL", "IngestionInterrupt at F04", "crash not raised")
        return
    except IngestionInterrupt as exc:
        crashed_run = exc.state["run_id"]

    bronze_after_crash = cnt(BRONZE, f"run_id = '{crashed_run}'")
    helper_after_crash = cnt(HELPER, "latest_bronze_run_id = '" + crashed_run + "'")
    # Scenario H precondition: Bronze persisted, helper NOT yet updated.
    if bronze_after_crash != 5 or helper_after_crash != 0:
        record("REC-01", "FAIL", "crash state: bronze=5, helper rows for run=0",
               f"bronze={bronze_after_crash} helper_for_run={helper_after_crash}")
        return

    rec = hr.reconcile_run(crashed_run)
    bronze_after_recovery = cnt(BRONZE, f"run_id = '{crashed_run}'")
    helper_after_recovery = cnt(HELPER, "latest_bronze_run_id = '" + crashed_run + "'")
    consistent = hr.verify_latest_hash()["consistent"]
    ok = (bronze_after_recovery == 5 and helper_after_recovery == 5
          and rec["run_versions_reconciled"] == 5 and consistent)
    record("REC-01", "PASS" if ok else "FAIL",
           "reconcile_run updates helper to 5 WITHOUT duplicating Bronze (stays 5)",
           f"bronze {bronze_after_crash}->{bronze_after_recovery}, "
           f"helper_for_run {helper_after_crash}->{helper_after_recovery}, "
           f"reconcile={rec}, consistent={consistent}")


# ---------------------------------------------------------------------------
# REC-02: classification never regressed on recovery
# ---------------------------------------------------------------------------

def rec02():
    from data_platform.ingestion.mock_adapter import MockAdapter
    from data_platform.ingestion import ingestion_service as svc
    from data_platform.ingestion.ingestion_service import IngestionInterrupt
    import tests.bronze.fixtures as fx
    tag = str(int(time.time()) + 1)
    ids = fx.seed_mock_infrastructure(tag)
    postings = [fixtures.posting(910 + i) for i in range(1, 4)]  # ids 911..913
    cfg = {"pipeline_name": "phase4_recovery_new", "source_id": fixtures.MOCK_SOURCE,
           "country_code": "GB", "role_id": "de_rec_new", "role_alias": "data engineer",
           "page_size": 50, "lookback_days": 7, "budget_identity": ids["f"]}
    sc = fixtures.scenario(postings, name="crash_before_helper")
    try:
        svc.run_ingestion(MockAdapter(fixtures.MOCK_SOURCE, sc), cfg,
                          failure_injection={"point": "F05"})
        record("REC-02", "FAIL", "IngestionInterrupt at F05", "crash not raised")
        return
    except IngestionInterrupt as exc:
        crashed_run = exc.state["run_id"]

    # Bronze persisted + helper updated, observations missing. A naive recovery
    # would classify these against the helper and write UNCHANGED - a REGRESSION
    # of NEW. The observation writer re-derives status from durable Bronze.
    rec = svc.run_ingestion(MockAdapter(fixtures.MOCK_SOURCE, sc), cfg,
                            run_id=crashed_run, run_mode="RECOVERY")
    obs = spark.sql(
        "SELECT observation_status, COUNT(*) AS n FROM "
        "joblens.test.metadata_posting_observations "
        f"WHERE run_id = '{crashed_run}' GROUP BY observation_status").collect()
    counts = {r["observation_status"]: r["n"] for r in obs}
    ok = (rec["status"] == "SUCCESS" and counts == {"NEW": 3}
          and rec["classification_counts"]["NEW"] == 3)
    record("REC-02", "PASS" if ok else "FAIL",
           "posts persisted as NEW by the crashed run stay NEW in recovery "
           "observations (never reclassified UNCHANGED)",
           f"observation_counts={counts} recovery_counts={rec['classification_counts']}")


def main():
    for tid, fn in (("REC-01", rec01), ("REC-02", rec02)):
        try:
            fn()
        except Exception as exc:  # noqa: BLE001
            import traceback
            record(tid, "FAIL", "section completes", f"{type(exc).__name__}: {exc}"[:250],
                   traceback.format_exc()[-400:])
    passed = sum(1 for _, s in RESULTS if s == "PASS")
    print(f"SUMMARY: {passed}/{len(RESULTS)} PASS", flush=True)


main()

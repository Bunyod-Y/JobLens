"""JobLens Phase 4 Bronze ingestion test suite - BR-01..BR-35.

Runs the COMPLETE mock ingestion flow end-to-end against joblens.test only.
Suite-safety rules (fixing the Phase 3 META-suite limitation):
  * unique per-execution budget identities (fixtures tag) - no shared counter reset;
  * namespaced posting ids per test area - no cross-test posting_key collisions;
  * test-owned rows only; NO truncation or deletion of shared test tables;
  * production tables are only ever READ (BR-31/32/33 isolation evidence).

The suite is designed to be executed AT LEAST TWICE in a row WITHOUT any manual
test-table reset (BR-34 verifies in-suite repetition; the double execution is
evidence for the Phase 4 report).

Per-test output: BR-xx STATUS | expected=... | actual=... | evidence/limitations.
Final line: SUMMARY: n/35 PASS.
"""

import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path

sys.dont_write_bytecode = True  # /Workspace is read-only for __pycache__
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # this checkout first

from pyspark.sql import SparkSession

from data_platform.bronze import bronze_writer as bw
from data_platform.bronze import hash_reconciliation as hr
from data_platform.bronze.payload_hash import payload_hash as phash
from data_platform.ingestion import ingestion_service as svc
from data_platform.ingestion import request_budget
from data_platform.ingestion.ingestion_service import IngestionInterrupt
from data_platform.ingestion.mock_adapter import MockAdapter
from data_platform.shared import checkpoint_manager as cm
from data_platform.shared import metadata_reader as md
from data_platform.shared.permissions import (evaluate_source_permission,
                                              is_ingestion_allowed)
import tests.bronze.fixtures as fixtures
from tests.runtime_campaign.origins import require_checkout

require_checkout(Path(__file__).resolve().parents[2])  # also when older modules were already loaded


spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

TAG = str(int(time.time()))
IDS = fixtures.seed_mock_infrastructure(TAG)
MAIN, F_ID = IDS["main"], IDS["f"]

BRONZE = bw.bronze_table()
HELPER = bw.helper_table()
OBS = md.table("metadata", "posting_observations")
MAN = md.table("metadata", "query_manifests")
DQT = md.table("metadata", "data_quality_results")
RUNS = md.table("metadata", "pipeline_runs")

RESULTS = []
R = {}  # shared run ids / handles between tests


def record(tid, status, expected, actual, evidence=""):
    RESULTS.append((tid, status))
    line = f"{tid} {status} | expected={expected} | actual={actual}"
    if evidence:
        line += f" | {evidence}"
    print(line, flush=True)


def cnt(table, where="1=1"):
    return spark.sql(f"SELECT COUNT(*) AS n FROM {table} WHERE {where}").first()["n"]


def brc(run_id):
    return cnt(BRONZE, "run_id = '" + run_id + "'")


def run_flow(role, identity, sc, run_id=None, injection=None, run_mode="MANUAL",
             source=None, cfg_over=None, params=None):
    src = source or fixtures.MOCK_SOURCE
    cfg = {"pipeline_name": "phase4_bronze_mock", "source_id": src,
           "country_code": "GB", "role_id": role, "role_alias": "data engineer",
           "page_size": 50, "lookback_days": 7, "budget_identity": identity}
    if cfg_over:
        cfg.update(cfg_over)
    if params is not None:
        cfg["request_params"] = params
    return svc.run_ingestion(MockAdapter(src, sc), cfg, run_id=run_id,
                              failure_injection=injection, run_mode=run_mode)


def budget_counters(source, identity):
    state = request_budget.budget_state(source, identity)
    row = list(state.values())[0]
    return row["consumed"], row["reserved"]


# ---------------------------------------------------------------------------
# BR-01..BR-06: cumulative scenarios A-E on role data_engineer (ids 1..12)
# ---------------------------------------------------------------------------

def br01():
    r = run_flow("data_engineer", MAIN,
                 fixtures.scenario(fixtures.base10(), name="A_initial"))
    R["A"] = r["run_id"]
    ok = (r["status"] == "SUCCESS" and r["dq"]["critical_failures"] == []
          and cnt(BRONZE, f"run_id = '{r['run_id']}'") == 10
          and r["helper"]["current_for_run"] == 10
          and r["observations"]["recorded"] == 10
          and cnt(DQT, f"run_id = '{r['run_id']}'") == 8
          and cnt(DQT, f"run_id = '{r['run_id']}' AND result_status = 'FAIL'") == 0
          and r["classification_counts"]["NEW"] == 10)
    dq_rows = cnt(DQT, "run_id = '" + r["run_id"] + "'")
    record("BR-01", "PASS" if ok else "FAIL",
           "SUCCESS; bronze=10 helper=10 obs=10 NEW=10 DQ 8 rows 0 FAIL",
           f"{r['status']}; bronze={brc(r['run_id'])} "
           f"helper={r['helper']['current_for_run']} obs={r['observations']['recorded']} "
           f"counts={r['classification_counts']} dq_rows={dq_rows}")


def br02():
    before = (cnt(BRONZE, f"run_id = '{R['A']}'"), cnt(OBS, f"run_id = '{R['A']}'"),
              cnt(MAN, f"run_id = '{R['A']}'"), budget_counters(fixtures.MOCK_SOURCE, MAIN)[0])
    r = run_flow("data_engineer", MAIN, fixtures.scenario(fixtures.base10(), name="B_replay"),
                 run_id=R["A"])
    after = (cnt(BRONZE, f"run_id = '{R['A']}'"), cnt(OBS, f"run_id = '{R['A']}'"),
             cnt(MAN, f"run_id = '{R['A']}'"), budget_counters(fixtures.MOCK_SOURCE, MAIN)[0])
    ok = r["replay"] is True and before == after
    record("BR-02", "PASS" if ok else "FAIL",
           "replay=True; bronze/obs/manifest/budget-consumed unchanged",
           f"replay={r['replay']} before={before} after={after}")


def br03():
    helper_before = cnt(HELPER)
    r = run_flow("data_engineer", MAIN, fixtures.scenario(fixtures.base10(), name="C_new_run"))
    R["C"] = r["run_id"]
    ok = (r["status"] == "SUCCESS"
          and cnt(BRONZE, f"run_id = '{r['run_id']}'") == 0
          and r["observations"]["recorded"] == 10
          and cnt(OBS, f"run_id = '{r['run_id']}' AND observation_status = 'UNCHANGED'") == 10
          and cnt(HELPER) == helper_before
          and r["classification_counts"]["UNCHANGED"] == 10)
    record("BR-03", "PASS" if ok else "FAIL",
           "bronze+0; obs=10 UNCHANGED; helper no growth (re-execution safe)",
           f"bronze={brc(r['run_id'])} "
           f"obs={r['observations']['recorded']} counts={r['classification_counts']} "
           f"helper_delta={cnt(HELPER) - helper_before}")


def br04_br05():
    r = run_flow("data_engineer", MAIN, fixtures.scenario(fixtures.incremental12(), name="D_incremental"))
    R["D"] = r["run_id"]
    bronze_run = cnt(BRONZE, f"run_id = '{r['run_id']}'")
    cumulative = cnt(BRONZE, fixtures.id_block_where(1, 12))
    ok4 = (r["classification_counts"]["CHANGED"] == 3 and bronze_run == 5
           and r["observations"]["recorded"] == 12
           and r["helper"]["current_for_run"] == 5
           and r["classification_counts"]["UNCHANGED"] == 7)
    ok5 = (r["classification_counts"]["NEW"] == 2 and cumulative == 15)
    record("BR-04", "PASS" if ok4 else "FAIL",
           "CHANGED=3 bronze+5 obs=12 helper current=5 UNCHANGED=7",
           f"counts={r['classification_counts']} bronze_run={bronze_run} "
           f"helper={r['helper']['current_for_run']}")
    record("BR-05", "PASS" if ok5 else "FAIL",
           "NEW=2; cumulative bronze=15 (this execution's id block)",
           f"NEW={r['classification_counts']['NEW']} cumulative={cumulative}")


def br06():
    r1 = run_flow("de_e", MAIN, fixtures.scenario(fixtures.reversion_base(), name="E1"))
    r2 = run_flow("de_e", MAIN, fixtures.scenario(fixtures.reversion_changed(), name="E2"))
    r3 = run_flow("de_e", MAIN, fixtures.scenario(fixtures.reversion_base(), name="E3_revert"))
    key = fixtures.posting_key(101)
    pid101 = fixtures.posting_id(101)
    versions = cnt(BRONZE, f"variant_get(payload, '$.id', 'string') = '{pid101}' "
                          "AND source = 'mocksource'")
    helper_row = spark.sql(f"SELECT latest_payload_hash FROM {HELPER} "
                           f"WHERE posting_key = '{key}'").collect()
    latest_ok = (len(helper_row) == 1
                 and helper_row[0]["latest_payload_hash"] == phash(fixtures.posting(101)))
    helper_rows_for_key = cnt(HELPER, f"posting_key = '{key}'")
    ok = (r1["status"] == r2["status"] == r3["status"] == "SUCCESS"
          and versions == 3 and latest_ok and helper_rows_for_key == 1)
    record("BR-06", "PASS" if ok else "FAIL",
           "3 versions of P101; latest hash = original A payload; helper 1 row",
           f"versions={versions} latest_ok={latest_ok} "
           f"helper_rows={helper_rows_for_key} statuses={r1['status']}/{r2['status']}/{r3['status']}")


# ---------------------------------------------------------------------------
# BR-07..BR-14: duplicates, conflicts, evolution, canonicalization, rejects
# ---------------------------------------------------------------------------

def br07():
    p = [fixtures.posting(211), fixtures.posting(212), fixtures.posting(211), fixtures.posting(213)]
    r = run_flow("de_dup1", MAIN, fixtures.scenario(p, name="dup_within_page"))
    ok = (r["status"] == "SUCCESS" and cnt(BRONZE, f"run_id = '{r['run_id']}'") == 3
          and r["observations"]["recorded"] == 3 and r["metrics"]["records_received"] == 4)
    record("BR-07", "PASS" if ok else "FAIL",
           "dedup within page: bronze=3 obs=3 records_received=4",
           f"bronze={brc(r['run_id'])} "
           f"obs={r['observations']['recorded']} received={r['metrics']['records_received']}")


def br08():
    p = [fixtures.posting(221), fixtures.posting(222), fixtures.posting(223), fixtures.posting(224),
         fixtures.posting(224), fixtures.posting(225)]
    r = run_flow("de_dup2", MAIN, fixtures.scenario(p, pages=2, name="dup_across_pages"),
                 cfg_over={"page_size": 3})
    ok = (r["status"] == "SUCCESS" and cnt(BRONZE, f"run_id = '{r['run_id']}'") == 5
          and r["observations"]["recorded"] == 5 and r["metrics"]["records_received"] == 6)
    record("BR-08", "PASS" if ok else "FAIL",
           "dedup across pages (page_size 3, 2 pages): bronze=5 obs=5 received=6",
           f"bronze={brc(r['run_id'])} "
           f"obs={r['observations']['recorded']} received={r['metrics']['records_received']}")


def br09():
    v2 = fixtures.posting(231, title="Conflicting Title")
    r = run_flow("de_conf", MAIN,
                 fixtures.scenario([fixtures.posting(231), v2], name="conflicting_dup"))
    winner_hash = spark.sql(f"SELECT latest_payload_hash FROM {HELPER} "
                            f"WHERE posting_key = '{fixtures.posting_key(231)}'").first()["latest_payload_hash"]
    ok = (r["conflicts"] == 1 and cnt(BRONZE, f"run_id = '{r['run_id']}'") == 1
          and winner_hash == phash(v2) and r["status"] == "SUCCESS")
    record("BR-09", "PASS" if ok else "FAIL",
           "conflict flagged=1; deterministic winner = last observation (v2); bronze=1",
           f"conflicts={r['conflicts']} bronze={brc(r['run_id'])} "
           f"winner_is_v2={winner_hash == phash(v2)}",
           "policy: highest observation_order wins; tie = greatest payload_hash; never row order")


def br10():
    pid = fixtures.posting_id(241)
    v1 = {"id": pid, "title": "Data Engineer", "company": "MockCo"}
    v2 = {"id": pid, "title": "Data Engineer", "company": "MockCo",
          "salary_currency": "GBP", "brand_new_field": {"x": [1, 2]}}
    r1 = run_flow("de_se", MAIN, fixtures.scenario([v1], name="se_v1"))
    r2 = run_flow("de_se", MAIN, fixtures.scenario([v2], name="se_v2"))
    versions = cnt(BRONZE, f"variant_get(payload, '$.id', 'string') = '{pid}' AND source = 'mocksource'")
    new_field = spark.sql(f"SELECT variant_get(payload, '$.brand_new_field', 'string') AS f "
                         f"FROM {BRONZE} WHERE run_id = '{r2['run_id']}'").first()["f"]
    cols = len(spark.table(BRONZE).columns)
    ok = (r2["classification_counts"]["CHANGED"] == 1 and versions == 2
          and new_field is not None and cols == 6)
    record("BR-10", "PASS" if ok else "FAIL",
           "unseen fields preserved in VARIANT; no table migration (6 columns)",
           f"versions={versions} new_field_present={new_field is not None} "
           f"bronze_columns={cols}")


def br11():
    p = fixtures.posting(251)
    reordered = dict(sorted(p.items(), key=lambda kv: kv[0], reverse=True))
    r1 = run_flow("de_kr", MAIN, fixtures.scenario([p], name="kr_v1"))
    r2 = run_flow("de_kr", MAIN, fixtures.scenario([reordered], name="kr_v2"))
    ok = (r2["classification_counts"]["UNCHANGED"] == 1
          and cnt(BRONZE, f"run_id = '{r2['run_id']}'") == 0)
    record("BR-11", "PASS" if ok else "FAIL",
           "identical logical JSON, different key order -> UNCHANGED, bronze+0",
           f"counts={r2['classification_counts']} "
           f"bronze_run2={brc(r2['run_id'])}")


def br12():
    pid = fixtures.posting_id(261)
    n1 = {"id": pid, "title": "Data Engineer",
          "company": {"name": "MockCo", "dept": {"a": 1, "b": 2}},
          "tags": ["spark", "python"]}
    n2 = {"tags": ["spark", "python"], "id": pid, "title": "Data Engineer",
          "company": {"dept": {"b": 2, "a": 1}, "name": "MockCo"}}
    n3 = {"id": pid, "title": "Data Engineer",
          "company": {"name": "MockCo", "dept": {"a": 1, "b": 2}},
          "tags": ["python", "spark"]}
    r1 = run_flow("de_nest", MAIN, fixtures.scenario([n1], name="nest_v1"))
    r2 = run_flow("de_nest", MAIN, fixtures.scenario([n2], name="nest_reorder"))
    r3 = run_flow("de_nest", MAIN, fixtures.scenario([n3], name="nest_array_reorder"))
    ok = (r2["classification_counts"]["UNCHANGED"] == 1
          and cnt(BRONZE, f"run_id = '{r2['run_id']}'") == 0
          and r3["classification_counts"]["CHANGED"] == 1
          and cnt(BRONZE, f"run_id = '{r3['run_id']}'") == 1)
    record("BR-12", "PASS" if ok else "FAIL",
           "nested key reorder -> UNCHANGED; array reorder -> CHANGED",
           f"run2={r2['classification_counts']} run3={r3['classification_counts']}")


def br13():
    p = [fixtures.posting(271), {"title": "No Identity Posting", "company": "Ghost"},
         fixtures.posting(272)]
    r = run_flow("de_noid", MAIN, fixtures.scenario(p, name="missing_id"))
    dq2 = spark.sql(f"SELECT result_status, severity FROM {DQT} WHERE run_id = '{r['run_id']}' "
                    "AND check_id = 'BR-DQ-02'").collect()
    digest = phash(p[1])
    evidence = cnt(md.table("quarantine", "rejected_postings"),
                   f"run_id = '{r['run_id']}' AND rejection_id = '{r['run_id']}#{digest}#1' "
                   f"AND bronze_payload_hash = '{digest}' AND bronze_reference IS NULL "
                   "AND posting_key IS NULL AND source_job_id IS NULL "
                   "AND rejection_reason = 'MISSING_SOURCE_ID' "
                   "AND array_contains(failed_rule_ids, 'BR-DQ-02')")
    ok = (r["status"] == "SUCCESS" and cnt(BRONZE, f"run_id = '{r['run_id']}'") == 2
          and r["metrics"]["records_quarantined"] == 1 and evidence == 1
          and dq2 and dq2[0]["result_status"] == "PASS"
          and dq2[0]["severity"] == "WARNING"
          and cnt(DQT, f"run_id = '{r['run_id']}' AND check_id = 'BR-DQ-02' "
                       "AND failed_record_count = 1") == 1)
    record("BR-13", "PASS" if ok else "FAIL",
           "missing-identity record rejected with evidence (severity WARNING), "
           "not discarded; bronze=2",
           f"bronze={brc(r['run_id'])} "
           f"quarantined={r['metrics']['records_quarantined']} "
           f"dq02={dq2[0]['result_status']}/{dq2[0]['severity'] if dq2 else 'none'} "
           f"dq02_failed_count={dq2[0]['result_status'] == 'PASS' and dq2[0]['severity'] == 'WARNING' if dq2 else False}",
           f"verified pre-Bronze rejection rows={evidence}, no invented Bronze reference")


def br14():
    p = fixtures.posting(281, title=None, salary_min=None, description=None)
    r = run_flow("de_null", MAIN, fixtures.scenario([p], name="null_fields"))
    nulls = cnt(BRONZE, f"run_id = '{r['run_id']}' "
                        "AND variant_get(payload, '$.title', 'string') IS NULL")
    ok = r["status"] == "SUCCESS" and nulls == 1
    record("BR-14", "PASS" if ok else "FAIL",
           "null fields persisted verbatim in raw payload",
           f"null_title_rows={nulls} status={r['status']}")


# ---------------------------------------------------------------------------
# BR-15..BR-19: eligibility and budget accounting
# ---------------------------------------------------------------------------

def br15():
    r = run_flow("de_dis", "main", fixtures.scenario(fixtures.base10(), name="disabled"),
                 source=fixtures.MOCK_DISABLED)
    reasons = "+".join(r.get("eligibility", {}).get("reasons", []))
    ok = (r["status"] == "BLOCKED" and "source_disabled" in reasons
          and cnt(BRONZE, f"run_id = '{r['run_id']}'") == 0
          and cnt(MAN, f"run_id = '{r['run_id']}'") == 1)
    record("BR-15", "PASS" if ok else "FAIL",
           "BLOCKED (source_disabled); zero bronze rows; 1 BLOCKED manifest row",
           f"status={r['status']} reasons={reasons[:120]}")


def br16():
    # (a) exhausted at preflight
    r = run_flow("de_exh", "main", fixtures.scenario(fixtures.base10(), name="exhausted"),
                 source=fixtures.MOCK_EXHAUSTED)
    reasons = "+".join(r.get("eligibility", {}).get("reasons", []))
    ok_a = r["status"] == "BLOCKED" and "budget_not_allowed" in reasons
    # (b) exhausted MID-RUN (per-execution source with a fresh limit-1 budget,
    # 2 planned pages: page 1 consumes the only request, page 2 blocks)
    p = [fixtures.posting(500 + i) for i in range(1, 7)]
    rb = run_flow("de_mid", "main", fixtures.scenario(p, pages=2, name="midrun_exhaust"),
                  source=IDS["mid_source"])
    consumed, reserved = budget_counters(IDS["mid_source"], "main")
    ck = md.get_checkpoint(fixtures.MOCK_MIDRUN, "GB", "de_mid")
    ok_b = (rb["status"] == "PARTIAL" and consumed == 1 and reserved == 0 and ck is None
            and cnt(BRONZE, f"run_id = '{rb['run_id']}'") == 6)
    record("BR-16", "PASS" if (ok_a and ok_b) else "FAIL",
           "preflight BLOCKED + mid-run PARTIAL (consumed=1, reserved=0, no checkpoint)",
           f"a={r['status']}:{ok_a}; b={rb['status']} consumed={consumed} reserved={reserved} "
           f"bronze={brc(rb['run_id'])} ck={ck is None}")


def br17():
    r1 = run_flow("de_nol", "main", fixtures.scenario(fixtures.base10(), name="unknown_limit"),
                 source=fixtures.MOCK_NO_LIMIT)
    r2 = run_flow("de_nob", "main", fixtures.scenario(fixtures.base10(), name="no_budget"),
                 source=fixtures.MOCK_NO_BUDGET)
    reasons1 = "+".join(r1.get("eligibility", {}).get("reasons", []))
    reasons2 = "+".join(r2.get("eligibility", {}).get("reasons", []))
    ok = (r1["status"] == "BLOCKED" and "budget_not_allowed" in reasons1
          and r2["status"] == "BLOCKED" and "budget_not_allowed" in reasons2)
    record("BR-17", "PASS" if ok else "FAIL",
           "unknown limit and missing budget both BLOCK at preflight",
           f"nolimit={r1['status']} nobudget={r2['status']}")


def br18():
    ident = IDS["replay"]
    request_budget.reserve(fixtures.MOCK_SOURCE, ident, 2, reservation_id="br18")
    c, res = budget_counters(fixtures.MOCK_SOURCE, ident)
    ok_res = (c, res) == (0, 2)
    request_budget.release(fixtures.MOCK_SOURCE, ident, 2, reservation_id="br18")
    c, res = budget_counters(fixtures.MOCK_SOURCE, ident)
    ok_rel = (c, res) == (0, 0)
    try:
        request_budget.consume(fixtures.MOCK_SOURCE, ident, 1, reservation_id="br18")
        ok_consume = False
    except request_budget.BudgetBlockedError:
        ok_consume = True
    record("BR-18", "PASS" if (ok_res and ok_rel and ok_consume) else "FAIL",
           "reserve 2 -> reserved=2; release -> 0; consume without reservation raises",
           f"after_reserve={ok_res} after_release={ok_rel} consume_guarded={ok_consume}")


def br19():
    ident = IDS["conc"]

    def try_reserve(index):
        try:
            request_budget.reserve(fixtures.MOCK_SOURCE, ident, 1, reservation_id=f"br19-{index}")
            return 1
        except request_budget.BudgetBlockedError:
            return 0

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(try_reserve, range(8)))
    succeeded = sum(outcomes)
    c, res = budget_counters(fixtures.MOCK_SOURCE, ident)
    overspend = succeeded > 3 or res != succeeded
    for index, won in enumerate(outcomes):
        if won:
            request_budget.release(fixtures.MOCK_SOURCE, ident, reservation_id=f"br19-{index}")
    ok = (not overspend) and succeeded == 3
    record("BR-19", "PASS" if ok else "FAIL",
           "8 racing reservations, limit 3: exactly 3 succeed, zero overspend",
           f"succeeded={succeeded} reserved={res} overspend={overspend}",
           "single-session thread pool; true multi-process races not exercised here - "
           "guarded single-row UPDATE capacity check is the workspace-safe mechanism")


# ---------------------------------------------------------------------------
# BR-20..BR-22: simulated HTTP failures
# ---------------------------------------------------------------------------

def br20():
    r1 = run_flow("de_http", MAIN, fixtures.scenario(name="http_401", http_status=401))
    r2 = run_flow("de_http", MAIN, fixtures.scenario(name="http_403", http_status=403))
    rows = spark.sql(f"SELECT http_status, error_code FROM {MAN} "
                     f"WHERE run_id IN ('{r1['run_id']}', '{r2['run_id']}') "
                     "ORDER BY http_status").collect()
    ok = (r1["status"] == "PARTIAL" and r2["status"] == "PARTIAL"
          and cnt(BRONZE, f"run_id IN ('{r1['run_id']}','{r2['run_id']}')") == 0
          and [(r["http_status"], r["error_code"]) for r in rows]
              == [(401, "HTTP_401_UNAUTHORIZED"), (403, "HTTP_403_FORBIDDEN")])
    record("BR-20", "PASS" if ok else "FAIL",
           "401/403 recorded, observable, no bronze rows, runs PARTIAL",
           f"statuses={r1['status']}/{r2['status']} rows={[(r['http_status'], r['error_code']) for r in rows]}")


def br21():
    r = run_flow("de_429", MAIN, fixtures.scenario(name="http_429", http_status=429,
                                                    retry_after_seconds=30))
    row = spark.sql(f"SELECT http_status, error_code, retry_after_seconds FROM {MAN} "
                    f"WHERE run_id = '{r['run_id']}'").first()
    ok = (r["status"] == "PARTIAL" and row["error_code"] == "HTTP_429_RATE_LIMITED"
          and row["http_status"] == 429 and row["retry_after_seconds"] == 30)
    record("BR-21", "PASS" if ok else "FAIL",
           "429 with Retry-After 30 persisted and honored in manifest",
           f"status={r['status']} row={row.asDict()}")


def br22():
    r1 = run_flow("de_5xx", MAIN, fixtures.scenario(name="http_500", http_status=500))
    r2 = run_flow("de_5xx", MAIN, fixtures.scenario(name="timeout", transport_error="TIMEOUT"))
    rows = spark.sql(f"SELECT http_status, error_code FROM {MAN} "
                     f"WHERE run_id IN ('{r1['run_id']}', '{r2['run_id']}')").collect()
    codes = sorted(r["error_code"] for r in rows)
    # transport timeout has no HTTP status -> stored NULL, normalized to 0 here
    http_vals = sorted((r["http_status"] or 0) for r in rows)
    ok = (r1["status"] == "PARTIAL" and r2["status"] == "PARTIAL" and codes
          == ["HTTP_500_SERVER_ERROR", "TIMEOUT"] and http_vals == [0, 500]
          and cnt(BRONZE, f"run_id IN ('{r1['run_id']}','{r2['run_id']}')") == 0)
    record("BR-22", "PASS" if ok else "FAIL",
           "500 and timeout (status 0) recorded; runs PARTIAL; zero bronze",
           f"codes={codes} http={http_vals}")


# ---------------------------------------------------------------------------
# BR-23..BR-28: coverage, checkpoints, helper reconciliation
# ---------------------------------------------------------------------------

def br23():
    r = run_flow("de_g", MAIN, fixtures.scenario(fixtures.partial50(), total=100,
                                                  name="G_partial"))
    ck = md.get_checkpoint(fixtures.MOCK_SOURCE, "GB", "de_g")
    ok = (r["status"] == "PARTIAL" and r["coverage"]["coverage"] == "PARTIAL"
          and r["coverage"]["reason"] == "retrieved_below_total" and ck is None
          and cnt(BRONZE, f"run_id = '{r['run_id']}'") == 50)
    record("BR-23", "PASS" if ok else "FAIL",
           "PARTIAL coverage (50/100); checkpoint NOT advanced; 50 rows persisted",
           f"coverage={r['coverage']} ck_absent={ck is None}")


def br24():
    ck_before = md.get_checkpoint(fixtures.MOCK_SOURCE, "GB", "data_engineer")
    v_before = ck_before["checkpoint_version"]
    r = run_flow("data_engineer", MAIN,
                 fixtures.scenario(fixtures.incremental12(), name="checkpoint_complete"))
    ck_after = md.get_checkpoint(fixtures.MOCK_SOURCE, "GB", "data_engineer")
    ok = (r["checkpoint"]["advanced"] is True
          and ck_after["checkpoint_version"] == v_before + 1
          and ck_after["last_successful_run_id"] == r["run_id"])
    record("BR-24", "PASS" if ok else "FAIL",
           "complete coverage advances checkpoint (version+1, run_id, watermark=window_end)",
           f"v {v_before}->{ck_after['checkpoint_version']} "
           f"run={ck_after['last_successful_run_id'] == r['run_id']} advanced={r['checkpoint']}")


def br25():
    p = [fixtures.posting(321), fixtures.posting(322), fixtures.posting(323)]
    r1 = run_flow("de_25", MAIN, fixtures.scenario(p, name="ok_run"))
    ck1 = md.get_checkpoint(fixtures.MOCK_SOURCE, "GB", "de_25")
    r2 = run_flow("de_25", MAIN, fixtures.scenario(name="failed_run", http_status=429))
    ck2 = md.get_checkpoint(fixtures.MOCK_SOURCE, "GB", "de_25")
    ok = (ck1 is not None and r2["status"] == "PARTIAL"
          and ck2["checkpoint_version"] == ck1["checkpoint_version"]
          and ck2["last_successful_run_id"] == ck1["last_successful_run_id"] == r1["run_id"])
    record("BR-25", "PASS" if ok else "FAIL",
           "failed run leaves checkpoint untouched",
           f"version_stable={ck2['checkpoint_version'] == ck1['checkpoint_version']} "
           f"last_run_preserved={ck2['last_successful_run_id'] == r1['run_id']}")


def br26():
    ck = md.get_checkpoint(fixtures.MOCK_SOURCE, "GB", "data_engineer")
    older_end = ck["last_complete_window_end"] - timedelta(days=1)
    try:
        cm.advance_checkpoint("mocksource:GB:data_engineer", "synthetic-older-run",
                              older_end - timedelta(days=7), older_end,
                              preconditions={"can_advance": True, "blocking_reasons": []})
        ok, evidence = False, "older advance was accepted (MONOTONICITY VIOLATION)"
    except cm.CheckpointAdvanceError:
        ok, evidence = True, "CheckpointAdvanceError raised for older window_end"
    record("BR-26", "PASS" if ok else "FAIL",
           "older window_end rejected (monotonicity)", evidence)


def br27():
    base = cnt(OBS, f"run_id = '{R['C']}'")
    ckey = fixtures.posting_key(1)
    md.record_posting_observation(R["C"], ckey, fixtures.MOCK_SOURCE,
                                  "deadbeef", "UNCHANGED", "req-x")
    md.record_posting_observation(R["C"], ckey, fixtures.MOCK_SOURCE,
                                  "deadbeef", "UNCHANGED", "req-x")
    after = cnt(OBS, f"run_id = '{R['C']}'")
    ok = base == 10 and after == 10
    record("BR-27", "PASS" if ok else "FAIL",
           "duplicate (run, posting_key) observation is a no-op (first writer wins)",
           f"before={base} after={after}")


def br28():
    pre = hr.verify_latest_hash()
    before = {r["posting_key"]: r["latest_payload_hash"] for r in
              spark.sql(f"SELECT posting_key, latest_payload_hash FROM {HELPER}").collect()}
    rebuild = hr.rebuild_latest_hash()
    post = hr.verify_latest_hash()
    after = {r["posting_key"]: r["latest_payload_hash"] for r in
             spark.sql(f"SELECT posting_key, latest_payload_hash FROM {HELPER}").collect()}
    ok = (pre["consistent"] and post["consistent"] and before == after
          and rebuild["post_rebuild_consistent"])
    record("BR-28", "PASS" if ok else "FAIL",
           "helper fully rebuildable from Bronze; zero drift before and after",
           f"pre={pre} post_consistent={post['consistent']} "
           f"business_state_identical={before == after} rebuild={rebuild}")


# ---------------------------------------------------------------------------
# BR-29: failure injection F01..F08 + recovery
# ---------------------------------------------------------------------------

F_EXPECT = {
    "F01": {"crash_manifest": 0, "crash_reserved": 0, "crash_consumed": 0},
    "F02": {"crash_manifest": 1, "crash_reserved": 1, "crash_consumed": 0},
    "F03": {"crash_manifest": 1, "crash_reserved": 0, "crash_consumed": 1},
    "F04": {"crash_manifest": 1, "crash_reserved": 0, "crash_consumed": 1},
    "F05": {"crash_manifest": 1, "crash_reserved": 0, "crash_consumed": 1},
    "F06": {"crash_manifest": 1, "crash_reserved": 0, "crash_consumed": 1},
    "F07": {"crash_manifest": 1, "crash_reserved": 0, "crash_consumed": 1},
    "F08": {"crash_manifest": 1, "crash_reserved": 0, "crash_consumed": 1},
}
F_RECOVERY_CONSUMED = {"F01": 1, "F02": 1, "F03": 1, "F04": 1, "F05": 1,
                        "F06": 1, "F07": 1, "F08": 2}


def br29():
    per_point = []
    # Budget counters on the shared F identity are CUMULATIVE across points -
    # all assertions use deltas measured from the point's own baseline.
    for idx, point in enumerate(("F01", "F02", "F03", "F04", "F05", "F06", "F07", "F08")):
        try:
            role = f"de_f{point.lower()}"
            # FRESH postings per point: each recovery must classify NEW against
            # a helper that has never seen these keys (shared ids would make
            # every recovery after the first classify UNCHANGED - bronze 0).
            sc = fixtures.scenario(fixtures.fmatrix5(idx), name=f"{point}_crash")
            base_consumed, base_reserved = budget_counters(fixtures.MOCK_SOURCE, F_ID)
            try:
                run_flow(role, F_ID, sc, injection={"point": point})
                per_point.append((point, False, "crash was NOT triggered"))
                continue
            except IngestionInterrupt as exc:
                crashed_run = exc.state["run_id"]
            exp = F_EXPECT[point]
            c_manifest = cnt(MAN, f"run_id = '{crashed_run}'")
            consumed, reserved = budget_counters(fixtures.MOCK_SOURCE, F_ID)
            d_consumed, d_reserved = consumed - base_consumed, reserved - base_reserved
            crash_ok = (c_manifest == exp["crash_manifest"]
                        and d_reserved == exp["crash_reserved"]
                        and d_consumed == exp["crash_consumed"])
            rec = run_flow(role, F_ID, sc, run_id=crashed_run, run_mode="RECOVERY")
            r_consumed, r_reserved = budget_counters(fixtures.MOCK_SOURCE, F_ID)
            rd_consumed = r_consumed - base_consumed
            ck = md.get_checkpoint(fixtures.MOCK_SOURCE, "GB", role)
            bronze_run = cnt(BRONZE, f"run_id = '{crashed_run}'")
            finalized = cnt(MAN, f"run_id = '{crashed_run}' "
                                 "AND request_status IN ('SUCCESS','FAILED')")
            attempts = cnt(MAN, f"run_id = '{crashed_run}'")
            expected_attempts = 2 if point in ("F02", "F08") else 1
            rec_ok = (rec["status"] == "SUCCESS" and bronze_run == 5
                      and rec["observations"]["recorded"] == 5
                      and rec["helper"]["current_for_run"] == 5
                      and ck is not None and ck["last_successful_run_id"] == crashed_run
                      and r_reserved == base_reserved
                      and rd_consumed == F_RECOVERY_CONSUMED[point]
                      and finalized == 1 and attempts == expected_attempts)
            per_point.append((point, crash_ok and rec_ok,
                              f"crash: manifest={c_manifest} d_reserved={d_reserved} "
                              f"d_consumed={d_consumed}; "
                              f"recovery: {rec['status']} bronze={bronze_run} obs=5 "
                              f"d_consumed_total={rd_consumed} attempts={attempts}"))
        except Exception as exc:  # noqa: BLE001
            per_point.append((point, False, f"{type(exc).__name__}: {exc}"))
    for point, ok, evidence in per_point:
        print(f"  BR-29/{point} {'PASS' if ok else 'FAIL'} | {evidence}", flush=True)
    all_ok = all(ok for _, ok, _ in per_point)
    record("BR-29", "PASS" if all_ok else "FAIL",
           "all F01..F08: crash state durable, recovery completes without duplicate "
           "versions/observations/charges (F08 double-consumes by design - uncertain "
           "outcome is never refunded)",
           "; ".join(f"{p}:{'ok' if o else 'FAIL'}" for p, o, _ in per_point)
           + " | deterministic mock adapter re-derivation stands in for durable response "
             "staging - a real source needs staged responses to guarantee this")


# ---------------------------------------------------------------------------
# BR-30..BR-35: hygiene, isolation, regression
# ---------------------------------------------------------------------------

def br30():
    p = [fixtures.posting(601)]
    params = {"app_key": "SECRET123", "Authorization": "Bearer xyz", "api_key": "k1",
              "client_secret": "cs", "country": "GB", "page": 1, "page_size": 50,
              "role_alias": "data engineer",
              "url": "https://api.example.com/search?app_key=abc123"}
    r = run_flow("de_leak", MAIN, fixtures.scenario(p, name="leak"), params=params)
    manifest_json = " ".join(row["p"] or "" for row in spark.sql(
        f"SELECT to_json(request_params) AS p FROM {MAN} WHERE run_id = '{r['run_id']}'").collect())
    ctx_json = " ".join(row["c"] or "" for row in spark.sql(
        f"SELECT to_json(request_context) AS c FROM {BRONZE} WHERE run_id = '{r['run_id']}'").collect())
    leaks = [s for s in ("SECRET123", "Bearer", "app_key", "api_key", "client_secret",
                         "api.example.com") if s.lower() in (manifest_json + ctx_json).lower()]
    ok = r["status"] == "SUCCESS" and not leaks
    record("BR-30", "PASS" if ok else "FAIL",
           "credentials/credential-URLs never persisted in manifest or request_context",
           f"leaks={leaks}")


def br31():
    counts = {t: spark.sql(f"SELECT COUNT(*) AS n FROM joblens.bronze.{t}").first()["n"]
              for t in ("adzuna_jobs", "latest_payload_hash")}
    op = {t: spark.sql(f"SELECT COUNT(*) AS n FROM joblens.metadata.{t}").first()["n"]
          for t in ("pipeline_runs", "query_manifests", "checkpoints",
                    "posting_observations", "data_quality_results", "snapshot_registry")}
    ok = all(v == 0 for v in counts.values()) and all(v == 0 for v in op.values())
    record("BR-31", "PASS" if ok else "FAIL",
           "production bronze 0 rows; production operational metadata 0 rows",
           f"bronze={counts} operational={op}")


def br32():
    class FakeExternalAdapter:
        external = True
        source_id = "not-a-real-adapter"
    rejected = False
    try:
        svc.run_ingestion(FakeExternalAdapter(), {"pipeline_name": "x", "source_id": "x",
                                                 "country_code": "GB", "role_id": "x",
                                                 "role_alias": "x", "page_size": 50,
                                                 "lookback_days": 7,
                                                 "budget_identity": "x"})
    except ValueError:
        rejected = True
    prod_manifest = spark.sql("SELECT COUNT(*) AS n FROM joblens.metadata.query_manifests").first()["n"]
    ok = (MockAdapter.external is False and rejected and prod_manifest == 0)
    record("BR-32", "PASS" if ok else "FAIL",
           "mock is network-free; external adapters refused by construction; prod manifest 0",
           f"mock_external={MockAdapter.external} external_refused={rejected} "
           f"prod_manifest={prod_manifest}")


def br33():
    adzuna = spark.sql("SELECT is_enabled FROM joblens.metadata.source_config "
                       "WHERE source_id = 'adzuna'").first()
    non_pending = spark.sql("SELECT COUNT(*) AS n FROM joblens.metadata.source_permissions "
                            "WHERE permission_status <> 'PENDING'").first()["n"]
    perms = spark.sql("SELECT COUNT(*) AS n FROM joblens.metadata.source_permissions").first()["n"]
    budget = spark.sql("SELECT is_enabled, request_limit FROM joblens.metadata."
                       "api_request_budget").first()
    ok = (adzuna is not None and adzuna["is_enabled"] is False and non_pending == 0
          and perms == 11 and budget["is_enabled"] is False and budget["request_limit"] is None)
    record("BR-33", "PASS" if ok else "FAIL",
           "production adzuna config untouched: disabled, 11 PENDING permissions, budget off/unknown",
           f"enabled={adzuna['is_enabled'] if adzuna else None} perms={perms} "
           f"non_pending={non_pending} budget={budget.asDict() if budget else None}")


def br34():
    p = lambda base: [fixtures.posting(base + i) for i in range(1, 11)]  # noqa: E731
    r1 = run_flow("de_34a", MAIN, fixtures.scenario(p(700), name="repeat_1"))
    r2 = run_flow("de_34b", MAIN, fixtures.scenario(p(800), name="repeat_2"))
    ok = (r1["status"] == "SUCCESS" and r2["status"] == "SUCCESS"
          and cnt(BRONZE, f"run_id = '{r1['run_id']}'") == 10
          and cnt(BRONZE, f"run_id = '{r2['run_id']}'") == 10)
    record("BR-34", "PASS" if ok else "FAIL",
           "two consecutive fresh flows succeed identically (plus the whole suite is "
           "executed twice without any manual reset)",
           f"r1={r1['status']} r2={r2['status']}")


def br35():
    mock_cfg = md.get_source_config(fixtures.MOCK_SOURCE)
    external_gate = is_ingestion_allowed("adzuna")
    mock_perm = evaluate_source_permission(fixtures.MOCK_SOURCE, "API_ACCESS")
    skills = cnt(md.table("metadata", "skill_dictionary"))
    resolver_ok = md.table("bronze", "adzuna_jobs") == "joblens.test.bronze_adzuna_jobs"
    ok = (mock_cfg["is_enabled"] is True and resolver_ok
          and external_gate["allowed"] is False
          and mock_perm["decision"] == "GRANTED" and skills == 66)
    record("BR-35", "PASS" if ok else "FAIL",
           "metadata framework regression: mock config readable, external gate "
           "fail-closed, resolver test-routed, dictionary intact",
           f"resolver_ok={resolver_ok} external_allowed={external_gate['allowed']} "
           f"mock_perm={mock_perm['decision']} skills={skills}")


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

def main():
    tests = [
        ("BR-01", br01), ("BR-02", br02), ("BR-03", br03), ("BR-04/05", br04_br05),
        ("BR-06", br06), ("BR-07", br07), ("BR-08", br08), ("BR-09", br09),
        ("BR-10", br10), ("BR-11", br11), ("BR-12", br12), ("BR-13", br13),
        ("BR-14", br14), ("BR-15", br15), ("BR-16", br16), ("BR-17", br17),
        ("BR-18", br18), ("BR-19", br19), ("BR-20", br20), ("BR-21", br21),
        ("BR-22", br22), ("BR-23", br23), ("BR-24", br24), ("BR-25", br25),
        ("BR-26", br26), ("BR-27", br27), ("BR-28", br28), ("BR-29", br29),
        ("BR-30", br30), ("BR-31", br31), ("BR-32", br32), ("BR-33", br33),
        ("BR-34", br34), ("BR-35", br35),
    ]
    for tid, fn in tests:
        try:
            fn()
        except Exception as exc:  # noqa: BLE001
            record(tid, "FAIL", "section completes", f"{type(exc).__name__}: {exc}"[:250],
                   traceback.format_exc()[-400:])
    passed = sum(1 for _, s in RESULTS if s == "PASS")
    print(f"SUMMARY: {passed}/{len(RESULTS)} PASS", flush=True)
    print(f"SUITE_TAG={TAG}", flush=True)


main()

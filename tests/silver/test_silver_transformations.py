"""JobLens Phase 5 Silver transformation test suite - SL-01..SL-24.

Covers: explicit-schema parsing outcomes, business-key derivation, cleansing
and standardization, work_mode/seniority classification, role classification
(metadata-driven, EXACT alias semantics), location normalization, salary
validation/standardization, versioned skill extraction (disambiguation), the
first end-to-end Bronze->Silver run, quarantine derivation (e2e + unit-level)
and unchanged-re-ingestion behavior.

Isolation (suite runs TWICE without manual reset): per-execution tag, id-block
offset posting ids, all fixture data enters through the real Bronze ingestion
framework. Test-owned rows only; no truncation of shared tables; production
tables are only ever READ for isolation evidence.

Per-test output: SL-xx STATUS | expected=... | actual=... | evidence.
Final line: SUMMARY: n/24 PASS.
"""

import sys
import time
import traceback
from decimal import Decimal
from pathlib import Path

sys.dont_write_bytecode = True  # /Workspace is read-only for __pycache__
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # this checkout first

from pyspark.sql import SparkSession
from pyspark.sql.types import (BooleanType, StringType, StructField,
                               StructType)

from data_platform.quarantine import rejection_handler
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
DQT = md.table("metadata", "data_quality_results")

RESULTS = []
R = {}  # shared handles (silver run results, business hashes) between tests


def record(tid, status, expected, actual, evidence=""):
    RESULTS.append((tid, status))
    line = f"{tid} {status} | expected={expected} | actual={actual}"
    if evidence:
        line += f" | {evidence}"
    print(line, flush=True)


def cnt(table, where="1=1"):
    return spark.sql(
        f"SELECT COUNT(*) AS n FROM {table} WHERE {where}").first()["n"]


def cur(i):
    return spark.sql(
        f"SELECT * FROM {CUR} WHERE posting_key = '{fx.key(i)}'").first()


def hcount(i):
    return cnt(HIST, f"posting_key = '{fx.key(i)}'")


def skills(i):
    return spark.sql(
        f"SELECT * FROM {SKL} WHERE posting_key = '{fx.key(i)}' "
        f"ORDER BY skill_id").collect()


def skill_ids(i):
    return sorted(r["skill_id"] for r in skills(i))


# ---------------------------------------------------------------------------
# Batch A: 29 postings covering standardization, classification and salary
# ---------------------------------------------------------------------------
BATCH_A = [
    fx.silv(900),
    fx.silv(901, title="  Senior   Data   Engineer "),
    fx.silv(902, title="Data Engineer (Remote)",
            description="You will work on site in our London office every day."),
    fx.silv(903, title="Hybrid Data Engineer",
            description="Work from home twice a week, in office otherwise."),
    fx.silv(904, description="Fully office based in central London."),
    fx.silv(905, description="Joining our growing platform team this winter."),
    fx.silv(906, title="Principal Data Engineer"),
    fx.silv(907, title="Junior Data Engineer"),
    fx.silv(908, title="Data Engineering Internship"),
    fx.silv(909, title="Data Analyst"),
    fx.silv(910, title="Data Scientist"),
    fx.silv(911, title="Software Engineer"),
    fx.silv(912, title="Engineering Manager"),
    fx.silv(913, title="ML Engineer"),
    fx.silv(914, title="Database Administrator (DBA)"),
    fx.silv(915, title="Data Entry Clerk"),
    fx.silv(916, title="Senior Data Analyst"),
    fx.silv(917, salary_min=60000, salary_max=50000),
    fx.silv(918, salary_min=None, salary_max=None, salary_currency=None,
            salary_period=None, salary_is_predicted=None),
    fx.silv(919, salary_min=0),
    fx.silv(920, salary_is_predicted="1"),
    fx.silv(921, salary_is_predicted="maybe"),
    fx.silv(922, salary_currency="pounds"),
    fx.silv(923, title="Lead Data Engineer"),
    fx.silv(924, title="AWS Data Engineer"),
    fx.silv(925, title="Data Platform Engineer"),
    fx.silv(926, title="Big Data Engineer"),
    fx.silv(927, title="Head of Data"),
    fx.silv(928, title="Azure Data Engineer"),
]


def setup_batch_a():
    R["ingest_a"] = fx.ingest(IDENT, BATCH_A, name="silver_batch_a")
    R["silver_a"] = ssvc.run_silver_processing(fx.silver_config())
    R["bh_900"] = cur(900)["business_hash"]


# ---------------------------------------------------------------------------
# SL-01..SL-05: title collapse and work_mode precedence
# ---------------------------------------------------------------------------

def sl01():
    r = cur(901)
    ok = (r and r["job_title"] == "Senior Data Engineer"
          and r["normalized_title"] == "senior data engineer")
    record("SL-01", "PASS" if ok else "FAIL",
           "job_title='Senior Data Engineer', normalized_title='senior data engineer'",
           f"job_title={r['job_title'] if r else None!r}, "
           f"normalized_title={r['normalized_title'] if r else None!r}",
           "whitespace trimmed and collapsed, case preserved in display form")


def sl02():
    r = cur(902)
    ok = r and r["work_mode"] == "remote"
    record("SL-02", "PASS" if ok else "FAIL", "work_mode=remote",
           f"work_mode={r['work_mode'] if r else None!r}",
           "remote title beats onsite/office description (precedence)")


def sl03():
    r = cur(903)
    ok = r and r["work_mode"] == "hybrid"
    record("SL-03", "PASS" if ok else "FAIL", "work_mode=hybrid",
           f"work_mode={r['work_mode'] if r else None!r}",
           "hybrid title beats work-from-home description (precedence)")


def sl04():
    r = cur(904)
    ok = r and r["work_mode"] == "onsite"
    record("SL-04", "PASS" if ok else "FAIL", "work_mode=onsite",
           f"work_mode={r['work_mode'] if r else None!r}",
           "office description alone classifies onsite")


def sl05():
    r = cur(905)
    ok = r and r["work_mode"] == "unknown"
    record("SL-05", "PASS" if ok else "FAIL", "work_mode=unknown",
           f"work_mode={r['work_mode'] if r else None!r}",
           "no evidence stays unknown, never guessed")


# ---------------------------------------------------------------------------
# SL-06..SL-07: seniority (title only, precedence, missing != mid)
# ---------------------------------------------------------------------------

def sl06():
    got = {i: (cur(i)["seniority_level"] if cur(i) else None) for i in
           (906, 901, 923, 907, 908)}
    want = {906: "principal", 901: "senior", 923: "lead", 907: "junior",
            908: "intern"}
    ok = got == want
    record("SL-06", "PASS" if ok else "FAIL",
           f"seniority={want}", f"seniority={got}",
           "precedence principal>lead>senior>junior>mid>intern, title only")


def sl07():
    r = cur(900)
    ok = r and r["seniority_level"] == "unknown"
    record("SL-07", "PASS" if ok else "FAIL", "seniority_level=unknown",
           f"seniority_level={r['seniority_level'] if r else None!r}",
           "missing seniority evidence is 'unknown', NEVER 'mid'")


# ---------------------------------------------------------------------------
# SL-08..SL-11: role classification (metadata-driven, EXACT aliases)
# ---------------------------------------------------------------------------

def sl08():
    ids = (900, 901, 906, 907, 923, 924, 925, 926, 928)
    bad = [i for i in ids
           if not (cur(i) and cur(i)["role_id"] == "data_engineer"
                   and cur(i)["record_status"] == "ACTIVE")]
    record("SL-08", "PASS" if not bad else "FAIL",
           "all 9 exact-alias titles -> role_id=data_engineer, ACTIVE",
           f"unexpected={bad or 'none'}",
           "aliases come from metadata_role_aliases, zero hardcoding")


def sl09():
    ids = (909, 910, 911, 912, 913, 914)
    bad = [i for i in ids
           if not (cur(i) and cur(i)["role_id"] is None
                   and cur(i)["record_status"] == "OUT_OF_SCOPE")]
    record("SL-09", "PASS" if not bad else "FAIL",
           "6 non-matching titles -> role_id NULL, OUT_OF_SCOPE",
           f"unexpected={bad or 'none'}",
           "valid data, excluded from Gold by scope, kept in Silver")


def sl10():
    got = {i: (cur(i)["role_id"] if cur(i) else None) for i in (915, 927)}
    ok = all(v is None for v in got.values())
    record("SL-10", "PASS" if ok else "FAIL",
           "'Data Entry Clerk', 'Head of Data' -> role_id NULL",
           f"role_ids={got}",
           "data-containing titles are not data-engineer titles")


def sl11():
    r = cur(916)
    ok = (r and r["role_id"] is None and r["seniority_level"] == "senior")
    record("SL-11", "PASS" if ok else "FAIL",
           "role NULL + seniority=senior for 'Senior Data Analyst'",
           f"role_id={r['role_id'] if r else None!r}, "
           f"seniority={r['seniority_level'] if r else None!r}",
           "role matching and seniority extraction are independent")


# ---------------------------------------------------------------------------
# SL-12: location normalization (explicit evidence only)
# ---------------------------------------------------------------------------

def sl12():
    r = cur(900)
    ok = (r and r["city_name"] == "London"
          and r["region_name"] == "Greater London"
          and r["location_name"] == "London, Greater London")
    record("SL-12", "PASS" if ok else "FAIL",
           "city=London, region=Greater London, location display preserved",
           f"city={r['city_name'] if r else None!r}, "
           f"region={r['region_name'] if r else None!r}, "
           f"location={r['location_name'] if r else None!r}",
           "explicit payload fields only; nothing inferred from free text")


# ---------------------------------------------------------------------------
# SL-13..SL-18: salary validation and standardization
# ---------------------------------------------------------------------------

def sl13():
    r = cur(900)
    ok = (r and r["salary_is_valid"] is True
          and r["salary_midpoint"] == Decimal("60000.00"))
    record("SL-13", "PASS" if ok else "FAIL",
           "salary_is_valid=true, midpoint=60000.00",
           f"valid={r['salary_is_valid'] if r else None!r}, "
           f"midpoint={r['salary_midpoint'] if r else None!r}",
           "(50000+70000)/2, DECIMAL(12,2)")


def sl14():
    r = cur(917)
    flags = list(r["quality_flags"]) if r else []
    ok = (r and r["salary_is_valid"] is False and r["salary_midpoint"] is None
          and "INVALID_SALARY" in flags and r["record_status"] == "ACTIVE")
    record("SL-14", "PASS" if ok else "FAIL",
           "min>max -> valid=false, midpoint NULL, INVALID_SALARY flag, retained",
           f"valid={r['salary_is_valid'] if r else None!r}, "
           f"midpoint={r['salary_midpoint'] if r else None!r}, "
           f"flags={flags}, status={r['record_status'] if r else None!r}",
           "invalid salary is a flag, never a rejection")


def sl15():
    r = cur(918)
    flags = list(r["quality_flags"]) if r else None
    ok = (r and r["salary_is_valid"] is None and r["salary_midpoint"] is None
          and flags == [])
    record("SL-15", "PASS" if ok else "FAIL",
           "no evidence -> salary_is_valid NULL, midpoint NULL, no flag",
           f"valid={r['salary_is_valid'] if r else None!r}, "
           f"midpoint={r['salary_midpoint'] if r else None!r}, flags={flags}",
           "NULL stays NULL - no zero-fill, no inference")


def sl16():
    r = cur(919)
    flags = list(r["quality_flags"]) if r else []
    ok = (r and r["salary_is_valid"] is False and r["salary_min"] == 0
          and "INVALID_SALARY" in flags)
    record("SL-16", "PASS" if ok else "FAIL",
           "zero bound -> invalid + flag, original 0 preserved",
           f"valid={r['salary_is_valid'] if r else None!r}, "
           f"min={r['salary_min'] if r else None!r}, flags={flags}",
           "no zero-fill: invalid evidence is flagged, not rewritten")


def sl17():
    r20, r21 = cur(920), cur(921)
    ok = (r20 and r20["salary_is_predicted"] is True
          and r21 and r21["salary_is_predicted"] is None)
    record("SL-17", "PASS" if ok else "FAIL",
           "'1'->true, 'maybe'->NULL",
           f"'1'={r20['salary_is_predicted'] if r20 else None!r}, "
           f"'maybe'={r21['salary_is_predicted'] if r21 else None!r}",
           "coercion accepts 1/true/yes|0/false/no; unknown stays unknown")


def sl18():
    r = cur(922)
    ok = r and r["salary_is_valid"] is False
    record("SL-18", "PASS" if ok else "FAIL",
           "currency 'pounds' -> salary_is_valid=false",
           f"valid={r['salary_is_valid'] if r else None!r}",
           "currency must be ^[A-Z]{3}$; bounds alone don't validate")


# ---------------------------------------------------------------------------
# SL-19..SL-21: skill extraction (batch B: ids 930..937)
# ---------------------------------------------------------------------------

BATCH_B = [
    fx.silv(930, description="sql and nosql data stores everywhere"),
    fx.silv(931, description="java and javascript services together"),
    fx.silv(932, description="git and github workflows required"),
    fx.silv(933, description="postgres and postgresql tuning skills"),
    fx.silv(934, description="apache spark and pyspark jobs daily"),
    fx.silv(935, description="aws and amazon web services hosting preferred"),
    fx.silv(936, description="gcp, google cloud and google cloud platform "
                           "pipelines wanted"),
    fx.silv(937, description="kubernetes and docker orchestration needed"),
]


def sl19():
    fx.ingest(IDENT, BATCH_B, name="silver_batch_b")
    R["silver_b"] = ssvc.run_silver_processing(fx.silver_config())
    got = {i: skill_ids(i) for i in (930, 931, 932, 937)}
    want = {930: ["sql"], 931: ["java"], 932: ["git"],
            937: ["docker", "kubernetes"]}
    ok = got == want
    record("SL-19", "PASS" if ok else "FAIL",
           f"disambiguation pairs exact {want}", f"got={got}",
           "word boundaries: nosql!=sql, javascript!=java, github!=git")


def sl20():
    got = {}
    for i in (933, 934, 935, 936):
        got[i] = {r["skill_id"]: sorted(r["matched_aliases"]) for r in skills(i)}
    ok = (got[933] == {"postgresql": ["PostgreSQL", "Postgres"]}
          and got[934] == {"apache_spark": ["Apache Spark", "Spark"],
                           "pyspark": ["PySpark"]}
          and got[935] == {"aws": ["AWS", "Amazon Web Services"]}
          and got[936] == {"gcp": ["GCP", "Google Cloud",
                                   "Google Cloud Platform"]})
    record("SL-20", "PASS" if ok else "FAIL",
           "alias variants collapse to one skill each with full evidence",
           f"got={got}",
           "same-skill aliases aggregate; phrase vs token aliases verified "
           "(alias lists are case-sensitive: 'PostgreSQL' < 'Postgres', "
           "'AWS' < 'Amazon Web Services')")


def sl21():
    rows = skills(934)
    dup = spark.sql(
        f"SELECT COUNT(*) AS n FROM (SELECT posting_key, skill_id, "
        f"dictionary_version FROM {SKL} GROUP BY 1, 2, 3 "
        "HAVING COUNT(*) > 1)").first()["n"]
    ok = (len(rows) == 2
          and all(r["matched_aliases"] and r["dictionary_version"] == 1
                  for r in rows)
          and dup == 0)
    record("SL-21", "PASS" if ok else "FAIL",
           "2 skill rows for 934, matched_aliases never empty, no key duplicates",
           f"rows={len(rows)}, dup_keys={dup}",
           "grain (posting_key, skill_id, dictionary_version) holds globally")


# ---------------------------------------------------------------------------
# SL-22: first end-to-end Silver run outcome
# ---------------------------------------------------------------------------

def sl22():
    res = R["silver_a"]
    run_id = res["run_id"]
    n_rows = cnt(DQT, f"run_id = '{run_id}' AND layer = 'silver'")
    n_pass = cnt(DQT, f"run_id = '{run_id}' AND layer = 'silver' "
                "AND result_status = 'PASS'")
    ok = (res["status"] == "SUCCESS"
          and res["checkpoint"]["advanced"] is True
          and res["dq"]["critical_failures"] == []
          and res["metrics"]["records_inserted"] == 29
          and n_rows == 14 and n_pass == 14)
    record("SL-22", "PASS" if ok else "FAIL",
           "SUCCESS, checkpoint advanced, 0 critical DQ, 29 inserted, 14/14 PASS",
           f"status={res['status']}, advanced={res['checkpoint']['advanced']}, "
           f"crit={res['dq']['critical_failures']}, "
           f"inserted={res['metrics']['records_inserted']}, "
           f"dq_rows={n_rows}/{n_rows}, pass={n_pass}",
           f"run_id={run_id}")


# ---------------------------------------------------------------------------
# SL-23: quarantine derivation (e2e MISSING_TITLE + unit-level rules)
# ---------------------------------------------------------------------------

BATCH_C = [
    fx.silv(940, title=""),
    fx.silv(941, title=None),
    fx.silv(942, title="   "),
]


def sl23():
    fx.ingest(IDENT, BATCH_C, name="silver_batch_c")
    R["silver_c"] = ssvc.run_silver_processing(fx.silver_config())
    problems = []
    for i in (940, 941, 942):
        q = spark.sql(
            f"SELECT * FROM {QUA} WHERE posting_key = '{fx.key(i)}'"
        ).first()
        in_cur = cur(i) is not None
        if not (q and q["rejection_reason"] == "MISSING_TITLE"
                and list(q["failed_rule_ids"]) == ["SL-VAL-002"]
                and q["bronze_reference"].startswith(
                    "joblens.test.bronze_adzuna_jobs:")
                and q["resolution_status"] == "UNRESOLVED"
                and not in_cur):
            problems.append(i)

    # Unit level: rules unreachable through the real ingestion framework
    # (request_context always carries a valid country; extract_batch drops
    # non-object payloads before Bronze persistence - that is exactly the
    # never-fabrication rule). Verify their logic directly on synthetic events.
    schema = StructType([
        StructField("posting_key", StringType()),
        StructField("run_id", StringType()),
        StructField("source", StringType()),
        StructField("source_job_id", StringType()),
        StructField("payload_hash", StringType()),
        StructField("job_title", StringType()),
        StructField("country_code", StringType()),
        StructField("is_object", BooleanType()),
    ])
    events = spark.createDataFrame([
        ("mocksource:GB:u1", "run-u", "mocksource", "u1", "a" * 64,
         "Data Engineer", None, True),
        ("mocksource:GB:u2", "run-u", "mocksource", "u2", "b" * 64,
         "Data Engineer", "G", True),
        ("mocksource:GB:u3", "run-u", "mocksource", "u3", "c" * 64,
         "Data Engineer", "GB", False),
    ], schema)
    rej = rejection_handler.derive_rejections(events, 1, "2026-12-25 00:00:00")
    unit = {r["source_job_id"]: r["rejection_reason"] for r in rej.collect()}
    unit_ok = (unit == {"u1": "INVALID_COUNTRY", "u2": "INVALID_COUNTRY",
                        "u3": "UNSUPPORTED_PAYLOAD_STRUCTURE"})

    ok = not problems and unit_ok
    record("SL-23", "PASS" if ok else "FAIL",
           "3 e2e MISSING_TITLE quarantines + unit rules for country/structure",
           f"e2e_problems={problems or 'none'}, unit={unit}",
           "bronze_reference always points at a persisted Bronze version")


# ---------------------------------------------------------------------------
# SL-24: unchanged re-ingestion (no Bronze version, no Silver event)
# ---------------------------------------------------------------------------

def sl24():
    fx.ingest(IDENT, [fx.silv(900)], name="silver_batch_u")
    res = ssvc.run_silver_processing(fx.silver_config())
    r = cur(900)
    ok = (not res.get("checkpoint", {}).get("advanced") and hcount(900) == 1
          and r and r["business_hash"] == R["bh_900"]
          and res["status"] == "SUCCESS")
    record("SL-24", "PASS" if ok else "FAIL",
           "identical payload -> unchanged history, business hash and watermark",
           f"checkpoint={res.get('checkpoint')}, history={hcount(900)}, "
           f"hash_stable={r and r['business_hash'] == R['bh_900']}",
           "Bronze change detection stops technical churn before Silver")


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

TESTS = [sl01, sl02, sl03, sl04, sl05, sl06, sl07, sl08, sl09, sl10, sl11,
         sl12, sl13, sl14, sl15, sl16, sl17, sl18, sl19, sl20, sl21, sl22,
         sl23, sl24]


def main():
    setup_batch_a()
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

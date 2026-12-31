"""JobLens Phase 5 SCD Type 2 history test suite - SL-25..SL-33.

The eight directive SCD2 cases, end-to-end through the real Bronze ingestion
framework where reachable, plus one unit-level late-arrival renumbering check
(late ingested_at cannot be produced through live ingestion, which stamps
ingested_at at insert time - the ordering contract is therefore verified
directly against scd_type2.build_versions with synthetic events):
  1. new posting -> v1 open                        (SL-25)
  2. business change -> v2, v1 closed at v2.valid_from  (SL-26)
  3. unchanged re-observation -> no new version     (SL-27)
  4. A->B->A -> THREE versions                     (SL-28)
  5. technical-only change -> no new version        (SL-29)
  6. late-arriving older event -> renumbering       (SL-31, unit)
  7. absence never closes a version                (SL-32)
  8. OUT_OF_SCOPE versions retained + role change  (SL-33)
plus durable history/current consistency (SL-30 salary change case included).

Sequence: D1 batch + Silver run -> D2 batch + Silver run -> D3 batch + run.
Isolation identical to test_silver_transformations (per-execution id block).
"""

import sys
import time
import traceback
from datetime import datetime
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # this checkout first

from pyspark.sql import SparkSession

from data_platform.shared import metadata_reader as md
from data_platform.silver import scd_type2, silver_service as ssvc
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
BRONZE = md.table("bronze", "adzuna_jobs")

RESULTS = []
R = {}


def record(tid, status, expected, actual, evidence=""):
    RESULTS.append((tid, status))
    line = f"{tid} {status} | expected={expected} | actual={actual}"
    if evidence:
        line += f" | {evidence}"
    print(line, flush=True)


def cur(i):
    return spark.sql(
        f"SELECT * FROM {CUR} WHERE posting_key = '{fx.key(i)}'").first()


def hist(i):
    return spark.sql(
        f"SELECT * FROM {HIST} WHERE posting_key = '{fx.key(i)}' "
        f"ORDER BY version_number").collect()


def hcount(i):
    return spark.sql(
        f"SELECT COUNT(*) AS n FROM {HIST} "
        f"WHERE posting_key = '{fx.key(i)}'").first()["n"]


def bronze_hashes(i):
    return {r["payload_hash"] for r in spark.sql(
        f"SELECT payload_hash FROM {BRONZE} WHERE concat(source, ':', "
        f"upper(variant_get(request_context, '$.country_code', 'string')), "
        f"':', variant_get(payload, '$.id', 'string')) = '{fx.key(i)}'"
    ).collect()}


# ---------------------------------------------------------------------------
# Batch D: SCD2 sequence fixtures (ids 950..955)
# ---------------------------------------------------------------------------

D1 = [
    fx.silv(950, title="Data Engineer"),
    fx.silv(951),
    fx.silv(952, description="Synthetic silver posting 952 v1 - test fixture. "
            "We use SQL, Python, Apache Spark and AWS daily."),
    fx.silv(953),
    fx.silv(954),
    fx.silv(955, title="Data Analyst"),
]

D2 = [
    fx.silv(950, title="Senior Data Engineer"),
    fx.silv(951),  # identical payload -> no new Bronze version at all
    fx.silv(952, description="Synthetic silver posting 952 v2 - reworded "
            "fixture text only. We use SQL, Python, Apache Spark and AWS "
            "daily."),  # technical-only change
    fx.silv(953, salary_min=55000, salary_max=75000),  # business change
    fx.silv(955, title="Data Engineer"),  # role change -> business change
]

D3 = [
    fx.silv(950, title="Data Engineer"),  # revert to A
]


def setup_d1():
    fx.ingest(IDENT, D1, name="silver_batch_d1")
    R["run1"] = ssvc.run_silver_processing(fx.silver_config())
    R["bh_952"] = cur(952)["business_hash"]


# ---------------------------------------------------------------------------
# SL-25 (case 1): new posting -> exactly one open version
# ---------------------------------------------------------------------------

def sl25():
    problems = []
    for i in (950, 951, 952, 953, 954, 955):
        hs = hist(i)
        c = cur(i)
        if not (len(hs) == 1
                and hs[0]["version_number"] == 1
                and hs[0]["is_current"] is True
                and hs[0]["valid_to"] is None
                and hs[0]["valid_from"] == c["first_seen_at"]
                and hs[0]["effective_payload_hash"] in bronze_hashes(i)
                and c is not None):
            problems.append(i)
    record("SL-25", "PASS" if not problems else "FAIL",
           "6 new keys: v1 open, valid_from=first_seen, hash traceable to Bronze",
           f"problems={problems or 'none'}",
           "version anchoring: valid_from is the observed change time")


# ---------------------------------------------------------------------------
# SL-26 (case 2): business change -> v2, v1 closed at v2.valid_from
# ---------------------------------------------------------------------------

def sl26():
    fx.ingest(IDENT, D2, name="silver_batch_d2")
    R["run2"] = ssvc.run_silver_processing(fx.silver_config())
    hs = hist(950)
    ok = (len(hs) == 2
          and [h["version_number"] for h in hs] == [1, 2]
          and hs[0]["valid_to"] == hs[1]["valid_from"]
          and hs[0]["is_current"] is False and hs[1]["is_current"] is True
          and hs[1]["valid_to"] is None
          and hs[0]["normalized_title"] == "data engineer"
          and hs[1]["normalized_title"] == "senior data engineer")
    record("SL-26", "PASS" if ok else "FAIL",
           "v1 closed at v2.valid_from, v2 open, titles track the change",
           f"versions={[h['version_number'] for h in hs]}, "
           f"v1.valid_to={hs[0]['valid_to'] if hs else None}, "
           f"current={[h['is_current'] for h in hs]}",
           "business change starts a new version at its observation time")


# ---------------------------------------------------------------------------
# SL-27 (case 3): unchanged re-observation -> still one version
# ---------------------------------------------------------------------------

def sl27():
    ok = hcount(951) == 1 and cur(951) is not None
    record("SL-27", "PASS" if ok else "FAIL",
           "identical payload re-ingestion keeps exactly 1 version",
           f"versions={hcount(951)}",
           "Bronze change detection yields no new event; nothing to version")


# ---------------------------------------------------------------------------
# SL-28 (case 4): A -> B -> A -> THREE versions
# ---------------------------------------------------------------------------

def sl28():
    fx.ingest(IDENT, D3, name="silver_batch_d3")
    R["run3"] = ssvc.run_silver_processing(fx.silver_config())
    hs = hist(950)
    hashes = [h["business_hash"] for h in hs]
    ok = (len(hs) == 3
          and hashes[0] == hashes[2] and hashes[1] != hashes[0]
          and [h["version_number"] for h in hs] == [1, 2, 3]
          and hs[0]["is_current"] is False and hs[1]["is_current"] is False
          and hs[2]["is_current"] is True
          and cur(950)["business_hash"] == hashes[2])
    record("SL-28", "PASS" if ok else "FAIL",
           "A->B->A = 3 versions, v3 current, A-hashes equal, B different",
           f"n={len(hs)}, hashes={[h[:8] for h in hashes]}, "
           f"current={[h['is_current'] for h in hs]}",
           "reversion re-opens a NEW version; history never rewritten")


# ---------------------------------------------------------------------------
# SL-29 (case 5): technical-only change -> no new version, metadata refreshed
# ---------------------------------------------------------------------------

def sl29():
    c = cur(952)
    ok = (hcount(952) == 1 and c["business_hash"] == R["bh_952"]
          and c["last_seen_at"] > c["first_seen_at"])
    record("SL-29", "PASS" if ok else "FAIL",
           "description-only change: 1 version, same business_hash, "
           "last_seen_at refreshed",
           f"versions={hcount(952)}, hash_stable={c['business_hash'] == R['bh_952']}, "
           f"first={c['first_seen_at']}, last={c['last_seen_at']}",
           "business_hash excludes non-tracked attributes by design")


# ---------------------------------------------------------------------------
# SL-30 (case 2b): salary change is a business change (current projection)
# ---------------------------------------------------------------------------

def sl30():
    hs = hist(953)
    c = cur(953)
    ok = (len(hs) == 2
          and hs[0]["salary_min"] == 50000 and hs[1]["salary_min"] == 55000
          and c["salary_min"] == 55000 and c["salary_midpoint"] is not None
          and c["business_hash"] == hs[1]["business_hash"])
    record("SL-30", "PASS" if ok else "FAIL",
           "salary change -> v2; current reflects v2 (55000, midpoint)",
           f"versions={len(hs)}, v1_min={hs[0]['salary_min'] if hs else None}, "
           f"v2_min={hs[1]['salary_min'] if len(hs) > 1 else None}, "
           f"current_min={c['salary_min'] if c else None}",
           "current table = open version state + refreshed observation metadata")


# ---------------------------------------------------------------------------
# SL-31 (case 6, unit): late-arriving older event renumbers correctly
# ---------------------------------------------------------------------------

def sl31():
    rows = [
        ("mocksource:GB:u1", datetime(2026, 1, 3, 10, 0, 0), 1, "r1", "hA1",
         "Data Engineer", "data engineer"),
        ("mocksource:GB:u1", datetime(2026, 1, 1, 9, 0, 0), 2, "r2", "hB2",
         "Senior Data Engineer", "senior data engineer"),
        ("mocksource:GB:u1", datetime(2026, 1, 2, 8, 0, 0), 3, "r3", "hA3",
         "Data Engineer", "data engineer"),
    ]
    base = {"role_id": "data_engineer", "seniority_level": "unknown",
            "work_mode": "unknown", "company_name": "Co",
            "normalized_company_name": "co", "location_name": "London",
            "region_name": "Greater London", "city_name": "London",
            "contract_time": "full_time", "contract_type": "permanent",
            "salary_min": 50000.0, "salary_max": 70000.0,
            "salary_currency": "GBP", "salary_period": "annual",
            "salary_is_predicted": False, "salary_midpoint": 60000.0,
            "salary_is_valid": True, "original_url": None,
            "published_at": None, "quality_flags": []}
    data = []
    for pk, ts, oo, rid, ph, title, norm in rows:
        r = dict(base)
        r.update({"posting_key": pk, "ingested_at": ts, "observation_order": oo,
                  "run_id": rid, "payload_hash": ph, "job_title": title,
                  "normalized_title": norm,
                  "business_hash": "hA" if ph == "hA1" or ph == "hA3" else "hB"})
        data.append(r)
    # Explicit schema: type inference cannot type the all-None columns
    # (original_url, published_at) or the all-empty-list quality_flags.
    from pyspark.sql.types import (ArrayType, BooleanType, DoubleType,
                                    IntegerType, StringType, StructField,
                                    StructType, TimestampType)
    s = StringType()
    schema = StructType([
        StructField("posting_key", s), StructField("ingested_at", TimestampType()),
        StructField("observation_order", IntegerType()), StructField("run_id", s),
        StructField("payload_hash", s), StructField("business_hash", s),
        StructField("job_title", s), StructField("normalized_title", s),
        StructField("role_id", s), StructField("seniority_level", s),
        StructField("work_mode", s), StructField("company_name", s),
        StructField("normalized_company_name", s), StructField("location_name", s),
        StructField("region_name", s), StructField("city_name", s),
        StructField("contract_time", s), StructField("contract_type", s),
        StructField("salary_min", DoubleType()), StructField("salary_max", DoubleType()),
        StructField("salary_currency", s), StructField("salary_period", s),
        StructField("salary_is_predicted", BooleanType()),
        StructField("salary_midpoint", DoubleType()),
        StructField("salary_is_valid", BooleanType()),
        StructField("original_url", s), StructField("published_at", TimestampType()),
        StructField("quality_flags", ArrayType(s)),
    ])
    events = spark.createDataFrame(data, schema)
    versions = scd_type2.build_versions(events, 1, 1, "2026-12-25 00:00:00")
    vs = versions.orderBy("version_number").collect()
    ok = (len(vs) == 2
          and [v["version_number"] for v in vs] == [1, 2]
          and [v["business_hash"] for v in vs] == ["hB", "hA"]
          and vs[0]["valid_from"] == datetime(2026, 1, 1, 9, 0, 0)
          and vs[0]["valid_to"] == datetime(2026, 1, 2, 8, 0, 0)
          and vs[1]["is_current"] is True and vs[0]["is_current"] is False)
    record("SL-31", "PASS" if ok else "FAIL",
           "late-arriving 01-01 event becomes v1; A-sequence renumbers",
           f"versions={[v['version_number'] for v in vs]}, "
           f"hashes={[v['business_hash'] for v in vs]}, "
           f"valid_from={[v['valid_from'] for v in vs]}",
           "unit-level: build_versions orders by (ingested_at, "
           "observation_order, run_id), not arrival order")


# ---------------------------------------------------------------------------
# SL-32 (case 7): absence never closes a version
# ---------------------------------------------------------------------------

def sl32():
    hs = hist(954)
    c = cur(954)
    ok = (len(hs) == 1 and hs[0]["is_current"] is True
          and hs[0]["valid_to"] is None and c is not None
          and c["last_seen_at"] == c["first_seen_at"])
    record("SL-32", "PASS" if ok else "FAIL",
           "posting absent from D2/D3: v1 still open, no metadata drift",
           f"versions={len(hs)}, current_open={hs[0]['valid_to'] is None if hs else None}, "
           f"last_seen==first_seen={c and c['last_seen_at'] == c['first_seen_at']}",
           "missing from later responses is not deletion evidence")


# ---------------------------------------------------------------------------
# SL-33 (case 8): OUT_OF_SCOPE versions + durable history/current consistency
# ---------------------------------------------------------------------------

def sl33():
    hs = hist(955)
    ok_role = (len(hs) == 2
               and hs[0]["record_status"] == "OUT_OF_SCOPE"
               and hs[1]["record_status"] == "ACTIVE"
               and cur(955)["record_status"] == "ACTIVE")
    mism = spark.sql(f"""
        SELECT COUNT(*) AS n FROM (
          SELECT h.posting_key, h.business_hash AS hb, h.normalized_title AS ht,
                 c.posting_key AS ck, c.business_hash AS cb,
                 c.normalized_title AS ct
          FROM {HIST} h JOIN {CUR} c ON h.posting_key = c.posting_key
          WHERE h.is_current
            AND (h.business_hash <> c.business_hash
                 OR h.normalized_title <> c.normalized_title))
    """).first()["n"]
    multi = spark.sql(
        f"SELECT COUNT(*) AS n FROM (SELECT posting_key FROM {HIST} "
        "GROUP BY posting_key HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END)"
        " <> 1)").first()["n"]
    ok = ok_role and mism == 0 and multi == 0
    record("SL-33", "PASS" if ok else "FAIL",
           "OUT_OF_SCOPE versioned + role change; open version == current row; "
           "one current per key",
           f"role_versions={[(h['record_status'], h['is_current']) for h in hs]}, "
           f"mismatches={mism}, multi_current_keys={multi}",
           "global: every open version equals its current projection")


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

TESTS = [sl25, sl26, sl27, sl28, sl29, sl30, sl31, sl32, sl33]


def main():
    setup_d1()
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
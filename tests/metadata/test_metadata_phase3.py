"""Phase 3 automated metadata validation - ISOLATED AUTOMATED TESTING (mode C).

Executes META-01 .. META-26. Every simulated write stays in joblens.test.* (the
runtime modules under test resolve there via config.settings); production tables
are only READ (except the approved production seed reruns in META-04/META-05,
which are provisioning operations). Never report a simulated operation as a
production one: META-19 asserts production operational tables stay empty.

Run from a Spark-enabled context with a global `spark` session, e.g.:
    src = open('/Workspace/Users/<user>/JobLens/tests/metadata/test_metadata_phase3.py').read()
    exec(compile(src, 'test_metadata_phase3.py', 'exec'), {'spark': spark, '__file__': '<path>'})
Prints a per-test table and a summary line; results are also in `results`.
"""

import re
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
BASE = HERE.parent.parent  # repo root (JobLens git folder)


def _load_module(relpath: str, name: str):
    """Exec a repo module with a Spark session injected (no package install needed)."""
    src = (BASE / relpath).read_text(encoding="utf-8")
    ns = {"__file__": str(BASE / relpath), "__name__": name, "spark": spark}
    exec(compile(src, relpath, "exec"), ns)
    return types.SimpleNamespace(**ns)


SEED = _load_module("data_platform/setup/05_seed_metadata.py", "seed_mod")
READER = _load_module("data_platform/shared/metadata_reader.py", "reader_mod")
PERMS = _load_module("data_platform/shared/permissions.py", "perms_mod")
SETTINGS = READER._settings

ALL_TABLES = SEED.ALL_TABLES
CONFIG_TABLES = SEED.SEED_TABLES
OPERATIONAL_TABLES = tuple(t for t in ALL_TABLES if t not in CONFIG_TABLES)
EXPECTED_TABLES = frozenset(ALL_TABLES)

PROD = lambda t: f"joblens.metadata.{t}"  # noqa: E731
TEST = lambda t: f"joblens.test.metadata_{t}"  # noqa: E731

results = []


def check(tid, description, expected, actual):
    ok = expected == actual
    results.append((tid, description, str(expected), str(actual), "PASS" if ok else "FAIL"))
    return ok


def check_true(tid, description, condition, actual):
    ok = bool(condition)
    results.append((tid, description, "True", str(actual), "PASS" if ok else "FAIL"))
    return ok


def check_raises(tid, description, fn):
    try:
        fn()
        results.append((tid, description, "exception raised", "no exception", "FAIL"))
        return False
    except Exception as e:  # noqa: BLE001 - constraint violation surfaces as AnalysisException
        results.append((tid, description, "exception raised", f"{type(e).__name__}: {str(e)[:60]}", "PASS"))
        return True


def q(sql):
    return spark.sql(sql)


def count(table_name):
    return q(f"SELECT COUNT(*) AS n FROM {table_name}").first()["n"]


NOW = datetime.now(timezone.utc)
NOW_S = NOW.strftime("%Y-%m-%d %H:%M:%S")
PAST_S = (NOW - timedelta(days=365)).strftime("%Y-%m-%d %H:%M:%S")
FUTURE_S = (NOW + timedelta(days=3650)).strftime("%Y-%m-%d %H:%M:%S")


# ---------------------------------------------------------------------------
# Structure, format, schema
# ---------------------------------------------------------------------------

def meta_01():
    rows = q("SELECT table_name FROM joblens.information_schema.tables "
             "WHERE table_schema = 'metadata' AND table_type = 'MANAGED'").collect()
    actual = frozenset(r["table_name"] for r in rows)
    check("META-01", "12 managed tables exist under joblens.metadata", sorted(EXPECTED_TABLES), sorted(actual))


def meta_02():
    delta_ok, detail = True, []
    for target in (PROD, TEST):
        for t in ALL_TABLES:
            try:
                q(f"DESCRIBE HISTORY {target(t)} LIMIT 1")  # Delta-only command
                detail.append(f"{target(t)}:delta")
            except Exception:  # noqa: BLE001
                delta_ok = False
                detail.append(f"{target(t)}:NOT-DELTA")
    check_true("META-02", "all 24 tables (prod+test) are Delta (DESCRIBE HISTORY succeeds)",
               delta_ok, ";".join(d for d in detail if d.endswith("NOT-DELTA")) or "24/24 delta")


def _parse_ddl():
    """Expected (column, type) lists parsed from the DDL file itself - no duplication."""
    sql = (BASE / "data_platform" / "setup" / "04_create_metadata_tables.sql").read_text(encoding="utf-8")
    expected = {}
    for m in re.finditer(
        r"CREATE TABLE IF NOT EXISTS joblens\.metadata\.(\w+)\s*\((.*?)\n\)\s*\nCOMMENT",
        sql, re.S,
    ):
        body = re.sub(r"'[^']*'", "''", m.group(2))  # strip quoted strings
        cols = []
        for entry in body.split(","):
            entry = entry.strip()
            cm = re.match(r"(\w+)\s+(STRING|INT|BIGINT|BOOLEAN|TIMESTAMP|VARIANT)\b", entry)
            if cm and not entry.startswith("CONSTRAINT"):
                cols.append((cm.group(1), cm.group(2)))
        expected[m.group(1)] = cols
    return expected


_TYPE_MAP = {"INTEGER": "INT", "LONG": "BIGINT"}


def _norm(t):
    return _TYPE_MAP.get(t.strip().upper(), t.strip().upper())


def meta_03():
    expected = _parse_ddl()
    mismatch = []
    if set(expected) != EXPECTED_TABLES:
        mismatch.append(f"parser/expected set differ: {sorted(set(expected) ^ EXPECTED_TABLES)}")
    for t, cols in expected.items():
        rows = q(f"SELECT column_name, data_type FROM joblens.information_schema.columns "
                 f"WHERE table_schema = 'metadata' AND table_name = '{t}' "
                 f"ORDER BY ordinal_position").collect()
        actual = [(r["column_name"], _norm(r["data_type"])) for r in rows]
        if actual != cols:
            mismatch.append(f"{t}: DDL={cols} actual={actual}")
    check("META-03", "every table's columns and types match 04_create_metadata_tables.sql",
          "no mismatches", "; ".join(mismatch) or "no mismatches")


def meta_04():
    before = {tgt: count(tgt(t)) for tgt in (PROD, TEST) for t in ALL_TABLES}
    try:
        SEED.run_ddl("production")
        SEED.run_ddl("test")
        after = {tgt: count(tgt(t)) for tgt in (PROD, TEST) for t in ALL_TABLES}
        check("META-04", "repeated DDL execution is a safe no-op (counts unchanged)", before, after)
    except Exception as e:  # noqa: BLE001
        check("META-04", "repeated DDL execution is a safe no-op", "no exception",
              f"{type(e).__name__}: {str(e)[:80]}")


# ---------------------------------------------------------------------------
# Seeding idempotency and safety
# ---------------------------------------------------------------------------

def meta_05():
    before = {t: count(PROD(t)) for t in CONFIG_TABLES}
    report = SEED.seed_all("production")
    after = {t: count(PROD(t)) for t in CONFIG_TABLES}
    inserted = {k: v["inserted"] for k, v in report.items()}
    ok = before == after and all(v == 0 for v in inserted.values())
    check_true("META-05", "repeated production seed inserts nothing (no duplicates, no updates)",
               ok, f"counts {before}->{after}; inserted on rerun {inserted}")


def meta_06():
    gate = PERMS.is_ingestion_allowed("adzuna")
    check_true("META-06", "disabled source is not ingestion-eligible",
               gate["allowed"] is False and any("source disabled" in r for r in gate["reasons"]),
               f"allowed={gate['allowed']} reasons={gate['reasons']}")


def meta_07():
    r = PERMS.evaluate_source_permission("adzuna", "RAW_STORAGE")
    check("META-07", "pending (missing approval) permission returns DENIED",
          "DENIED", r["decision"])


def _insert_test_permission(ptype, status, from_s, to_s, version, evidence="test-evidence"):
    to_lit = f"'{to_s}'" if to_s else "NULL"
    ev = f"'{evidence}'" if evidence else "NULL"
    q(f"INSERT INTO {TEST('source_permissions')} VALUES ("
      f"'adzuna#{ptype}#v{version}', 'adzuna', '{ptype}', '{status}', "
      f"timestamp('{from_s}'), timestamp({to_lit}), NULL, false, NULL, NULL, {ev}, "
      f"{version}, timestamp('{PAST_S}'), timestamp('{PAST_S}'))")


def meta_08():
    _insert_test_permission("PUBLIC_AGGREGATES", "APPROVED", PAST_S,
                            (NOW - timedelta(days=10)).strftime("%Y-%m-%d %H:%M:%S"), 2)
    r = PERMS.evaluate_source_permission("adzuna", "PUBLIC_AGGREGATES")
    check_true("META-08", "expired permission returns DENIED",
               r["decision"] == "DENIED" and "expired" in r["reason"],
               f"decision={r['decision']} reason={r['reason']}")


def meta_09():
    _insert_test_permission("PUBLIC_LISTINGS", "APPROVED", PAST_S, None, 2)
    _insert_test_permission("PUBLIC_LISTINGS", "REVOKED", NOW_S, None, 3, evidence=None)
    r = PERMS.evaluate_source_permission("adzuna", "PUBLIC_LISTINGS")
    check_true("META-09", "revoked permission returns DENIED (dominates approval)",
               r["decision"] == "DENIED" and "REVOKED" in r["reason"],
               f"decision={r['decision']} reason={r['reason']}")


def meta_10():
    _insert_test_permission("CDN_DISTRIBUTION", "APPROVED", PAST_S, None, 2)
    _insert_test_permission("CDN_DISTRIBUTION", "APPROVED", PAST_S, None, 3)
    r = PERMS.evaluate_source_permission("adzuna", "CDN_DISTRIBUTION")
    check_true("META-10", "conflicting overlapping APPROVED records return DENIED",
               r["decision"] == "DENIED" and "conflict" in r["reason"],
               f"decision={r['decision']} reason={r['reason']}")


def meta_11():
    missing = PERMS.evaluate_request_budget("remotive")
    adzuna = PERMS.evaluate_request_budget("adzuna")
    check_true("META-11", "unknown budget records block requests",
               missing["allowed"] is False and adzuna["allowed"] is False,
               f"remotive={missing['reason']} | adzuna={adzuna['reason']}")


def meta_12():
    row = q(f"SELECT approved_test_calls_remaining, is_enabled, request_limit "
            f"FROM {PROD('api_request_budget')} WHERE source_id='adzuna'").first()
    check_true("META-12", "approved test calls remaining = 0, budget disabled, limit unknown",
               row["approved_test_calls_remaining"] == 0 and row["is_enabled"] is False
               and row["request_limit"] is None,
               f"remaining={row['approved_test_calls_remaining']} enabled={row['is_enabled']} "
               f"limit={row['request_limit']}")


def meta_13():
    bad_cols = q("SELECT table_name, column_name FROM joblens.information_schema.columns "
                 "WHERE table_schema IN ('metadata','test') AND ("
                 "column_name ILIKE '%secret%' OR column_name ILIKE '%password%' "
                 "OR column_name ILIKE '%token%' OR column_name ILIKE '%api_key%' "
                 "OR column_name ILIKE '%app_key%' OR column_name ILIKE '%credential%' "
                 "OR column_name ILIKE '%authorization%')").collect()
    pattern = re.compile(r"(?i)(api[_-]?key|app[_-]?id|app[_-]?key|secret|password|token|"
                         r"authorization|bearer |basic [a-z0-9]+=)")
    value_hits = []
    for t in CONFIG_TABLES:
        for row in q(f"SELECT * FROM {PROD(t)}").collect():
            for v in row.asDict().values():
                if v is not None and pattern.search(str(v)):
                    value_hits.append(f"{t}:{str(v)[:60]}")
    check("META-13", "no credential columns and no credential-like values in metadata",
          [], bad_cols and [f"{r['table_name']}.{r['column_name']}" for r in bad_cols] or [])
    # value scan folded into the same verdict
    if value_hits:
        results[-1] = ("META-13", "no credential columns and no credential-like values in metadata",
                       "no hits", "; ".join(value_hits[:3]), "FAIL")


def meta_14():
    rows = q(f"SELECT role_id, canonical_role_name, COUNT(*) AS n FROM {PROD('role_aliases')} "
            f"GROUP BY role_id, canonical_role_name").collect()
    norm_ok = q(f"SELECT COUNT(*) AS n FROM {PROD('role_aliases')} "
                f"WHERE normalized_alias != lower(trim(alias))").first()["n"] == 0
    ok = len(rows) == 1 and rows[0]["role_id"] == "data_engineer" \
        and rows[0]["canonical_role_name"] == "Data Engineer" and norm_ok
    check_true("META-14", "role aliases reference the valid canonical role identifier",
               ok, f"roles={[(r['role_id'], r['n']) for r in rows]} normalized_ok={norm_ok}")


def meta_15():
    dup_skills = q(f"SELECT COUNT(*) AS n FROM (SELECT dictionary_version, normalized_alias "
                  f"FROM {PROD('skill_dictionary')} GROUP BY 1, 2 HAVING COUNT(*) > 1)").first()["n"]
    dup_roles = q(f"SELECT COUNT(*) AS n FROM (SELECT dictionary_version, normalized_alias "
                  f"FROM {PROD('role_aliases')} GROUP BY 1, 2 HAVING COUNT(*) > 1)").first()["n"]
    check("META-15", "aliases unique within (version, normalized_alias) scope - skills and roles",
          0, dup_skills + dup_roles)


def meta_16():
    v1_before = q(f"SELECT COUNT(*) AS n FROM {TEST('skill_dictionary')} "
                  f"WHERE dictionary_version = 1").first()["n"]
    q(f"INSERT INTO {TEST('skill_dictionary')} VALUES ("
      f"'python', 'Python', 'Programming Languages', 'CPython', 'cpython', 'EXACT', 1, "
      f"2, true, timestamp('{PAST_S}'), NULL, timestamp('{NOW_S}'), timestamp('{NOW_S}'))")
    SEED.seed_all("test")  # rerun must not destroy v1 nor the v2 row
    v1_after = q(f"SELECT COUNT(*) AS n FROM {TEST('skill_dictionary')} "
                 f"WHERE dictionary_version = 1").first()["n"]
    v2 = q(f"SELECT COUNT(*) AS n FROM {TEST('skill_dictionary')} "
           f"WHERE dictionary_version = 2").first()["n"]
    check_true("META-16", "dictionary versioning preserves previous versions across reseeds",
               v1_before == v1_after and v2 == 1, f"v1 {v1_before}->{v1_after}, v2 rows={v2}")


def meta_17():
    counts = {t: count(PROD(t)) for t in OPERATIONAL_TABLES}
    check("META-17", "production operational tables are empty",
          {t: 0 for t in OPERATIONAL_TABLES}, counts)


def meta_18():
    resolved = {t: SETTINGS.resolve_table_name("metadata", t) for t in ALL_TABLES}
    check("META-18", "runtime resolver maps every metadata table to joblens.test",
          {t: TEST(t) for t in ALL_TABLES}, resolved)


def meta_19():
    """Simulated runtime writes must land ONLY in joblens.test."""
    run_id = READER.start_pipeline_run("phase3_validation", "MANUAL", "adzuna", "GB", "data_engineer")
    # retry the same logical run: must not duplicate the row
    READER.start_pipeline_run("phase3_validation", "MANUAL", "adzuna", "GB", "data_engineer", run_id=run_id)
    READER.record_query_attempt(
        request_id="req-validation-1", run_id=run_id, source_id="adzuna",
        request_sequence=1, attempt_number=1, request_status="BLOCKED",
        request_started_at=NOW, error_code="BUDGET_BLOCKED_SIMULATED",
        scope_id="adzuna:GB:data_engineer", request_params={"country": "gb", "page": 1},
    )
    READER.record_posting_observation(run_id, "adzuna:GB:SIMULATED-1", "adzuna",
                                      "deadbeef", "NEW", request_id="req-validation-1")
    READER.record_posting_observation(run_id, "adzuna:GB:SIMULATED-1", "adzuna",
                                      "deadbeef", "NEW", request_id="req-validation-1")  # duplicate -> no-op
    prod_counts = {t: count(PROD(t)) for t in OPERATIONAL_TABLES}
    test_run_rows = q(f"SELECT COUNT(*) AS n FROM {TEST('pipeline_runs')} "
                      f"WHERE run_id = '{run_id}'").first()["n"]
    test_obs_rows = q(f"SELECT COUNT(*) AS n FROM {TEST('posting_observations')} "
                      f"WHERE run_id = '{run_id}' AND posting_key = 'adzuna:GB:SIMULATED-1'").first()["n"]
    ok = all(v == 0 for v in prod_counts.values()) and test_run_rows == 1 and test_obs_rows == 1
    check_true("META-19", "simulated writes reach joblens.test only; retry dedup works",
               ok, f"prod={prod_counts} test_run_rows={test_run_rows} test_obs_rows={test_obs_rows}")


def meta_20():
    check_raises("META-20", "invalid pipeline status rejected by CHECK constraint", lambda: q(
        f"INSERT INTO {TEST('pipeline_runs')} VALUES ("
        f"'bad-status-run', 'x', 'test', 'MANUAL', 'adzuna', 'GB', 'data_engineer', "
        f"'adzuna:GB:data_engineer', 'EXPLODED', NULL, NULL, NULL, NULL, NULL, NULL, NULL, "
        f"NULL, NULL, NULL, NULL, NULL, NULL, NULL, timestamp('{NOW_S}'), timestamp('{NOW_S}'))"))


def meta_21():
    check_raises("META-21", "invalid permission status rejected by CHECK constraint", lambda: q(
        f"INSERT INTO {TEST('source_permissions')} VALUES ("
        f"'adzuna#API_ACCESS#v9', 'adzuna', 'API_ACCESS', 'MAYBE', "
        f"timestamp('{NOW_S}'), NULL, NULL, false, NULL, NULL, NULL, 9, "
        f"timestamp('{NOW_S}'), timestamp('{NOW_S}'))"))


def meta_22():
    check_raises("META-22", "negative budget counters rejected by CHECK constraint", lambda: q(
        f"INSERT INTO {TEST('api_request_budget')} VALUES ("
        f"'adzuna#bad-identity#DAILY', 'adzuna', 'bad-identity', 'DAILY', "
        f"timestamp('{NOW_S}'), NULL, 10, -1, -5, 0, true, "
        f"timestamp('{NOW_S}'), timestamp('{NOW_S}'))"))


def meta_23():
    """Manual state changes in TEST must survive a reseed (insert-only MERGE)."""
    q(f"UPDATE {TEST('api_request_budget')} "
      f"SET consumed_requests = 5, updated_at = timestamp('{NOW_S}') "
      f"WHERE source_id = 'adzuna'")
    q(f"UPDATE {TEST('source_permissions')} SET permission_status = 'DENIED', "
      f"updated_at = timestamp('{NOW_S}') WHERE source_id = 'adzuna' "
      f"AND permission_type = 'INTERNAL_ANALYTICS' AND permission_version = 1")
    perm_count_before = count(TEST("source_permissions"))
    budget_count_before = count(TEST("api_request_budget"))
    SEED.seed_all("test")
    budget_row = q(f"SELECT consumed_requests FROM {TEST('api_request_budget')} "
                   f"WHERE source_id = 'adzuna'").first()
    perm_row = q(f"SELECT permission_status FROM {TEST('source_permissions')} "
                 f"WHERE source_id = 'adzuna' AND permission_type = 'INTERNAL_ANALYTICS' "
                 f"AND permission_version = 1").first()
    ok = (budget_row["consumed_requests"] == 5 and perm_row["permission_status"] == "DENIED"
          and perm_count_before == count(TEST("source_permissions"))
          and budget_count_before == count(TEST("api_request_budget")))
    check_true("META-23", "reseed preserves manual counters and permission states (test env)",
               ok, f"consumed={budget_row['consumed_requests']} (expect 5), "
                   f"INTERNAL_ANALYTICS={perm_row['permission_status']} (expect DENIED), "
                   f"row counts stable")


def meta_24():
    mismatch = []
    for t in ALL_TABLES:
        prod = q(f"SELECT column_name, data_type FROM joblens.information_schema.columns "
                 f"WHERE table_schema='metadata' AND table_name='{t}' ORDER BY ordinal_position").collect()
        test = q(f"SELECT column_name, data_type FROM joblens.information_schema.columns "
                 f"WHERE table_schema='test' AND table_name='metadata_{t}' ORDER BY ordinal_position").collect()
        p = [(r["column_name"], _norm(r["data_type"])) for r in prod]
        s = [(r["column_name"], _norm(r["data_type"])) for r in test]
        if p != s:
            mismatch.append(t)
    check("META-24", "production and test schemas are aligned for all 12 tables",
          [], mismatch)


def meta_25():
    attempts = count(PROD("query_manifests"))
    note = (f"production query_manifests rows={attempts} (0 real requests); "
            "no HTTP client executed by this suite - all operations were DDL/SQL on UC "
            "tables; the single test query_manifests row is an explicitly simulated "
            "BLOCKED attempt in joblens.test (META-19)")
    check("META-25", "no external API requests executed", 0, attempts)
    results[-1] = ("META-25", "no external API requests executed", "0 production requests",
                   note, "PASS" if attempts == 0 else "FAIL")


def meta_26():
    schemas = sorted(r[0] for r in q("SHOW SCHEMAS IN skillsignal").collect())
    expected = sorted(["bronze", "default", "gold", "information_schema",
                       "metadata", "quarantine", "silver", "test"])
    check("META-26", "SkillSignal catalog schemas unchanged (frontend/contracts: git evidence in report)",
          expected, schemas)


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

TESTS = [meta_01, meta_02, meta_03, meta_04, meta_05, meta_06, meta_07, meta_08,
         meta_09, meta_10, meta_11, meta_12, meta_13, meta_14, meta_15, meta_16,
         meta_17, meta_18, meta_19, meta_20, meta_21, meta_22, meta_23, meta_24,
         meta_25, meta_26]


def run_all():
    for fn in TESTS:
        try:
            fn()
        except Exception as e:  # noqa: BLE001 - a crashed test is a FAIL, not a crash
            results.append((fn.__name__.upper(), "test execution", "completed",
                            f"{type(e).__name__}: {str(e)[:100]}", "FAIL"))
    widths = (9, 46, 28, 46, 6)
    print("".join(h.ljust(w) for h, w in zip(
        ["TEST", "DESCRIPTION", "EXPECTED", "ACTUAL", "RESULT"], widths)))
    print("-" * sum(widths))
    for tid, desc, exp, act, status in results:
        line = tid.ljust(widths[0]) + desc[:widths[1] - 1].ljust(widths[1]) \
            + exp[:widths[2] - 1].ljust(widths[2]) + act[:widths[3] - 1].ljust(widths[3]) \
            + status
        print(line)
    passed = sum(1 for r in results if r[4] == "PASS")
    print(f"\nSUMMARY: {passed}/{len(results)} PASS")
    return results


run_all()

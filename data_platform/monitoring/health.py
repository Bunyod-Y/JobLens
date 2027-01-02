"""Read-only nightly assessment and a separate, test-only evidence sink."""
from datetime import datetime, timedelta, timezone
import json
import re
from uuid import uuid4

from data_platform.gold.context import snapshot_id
from data_platform.orchestration.context import SCOPES, STAGES, configured_scope
from data_platform.orchestration.state import CRITICAL_BRONZE_FAILURE, UNFINISHED_RUNS
from data_platform.orchestration.termination import canonical_job_run_id
from . import (CHANNEL, CRITICAL_HOURS, DURATION_MINUTES, EXPIRY_HOURS, FRESH_HOURS, LATEST,
               STALE_HOURS, VERSION, VOLUME, expiry_status, iso, utc, worst)


def _inputs():
    # Keep the compute-free client and the unit tests independent of Spark.
    from data_platform.gold import inputs
    return inputs


_CODES = {
    "INTERRUPTED": """gold_ownership_unsettled publication_ownership_unsettled publication_unsettled
                   UNSETTLED_WRITE budget_write_unknown""",
    "QUALITY": "critical_dq_failure GOLD_CRITICAL_DQ CONTRACT_VIOLATION",
    "PERMISSION": "HTTP_401_UNAUTHORIZED HTTP_403_FORBIDDEN",
    "SOURCE": """request_failure incomplete_coverage TIMEOUT INVALID_RESPONSE_STRUCTURE
                 HTTP_429_RATE_LIMITED HTTP_500_SERVER_ERROR""",
    "EVIDENCE": """GOLD_CAPTURE_BLOCKED gold_not_ready ARTIFACT_INTEGRITY LINEAGE_CONFLICT
                   READBACK_MISMATCH REGISTRY_INCONSISTENT budget_evidence_invalid budget_evidence_missing
                   budget_unattributed_reservation missing_reservation duplicate_reservation""",
    "PUBLICATION": """publication_not_rehearsed publication_not_live PUBLICATION_BLOCKED IMMUTABLE_CONFLICT PUBLICATION_ERROR
                      ROLLBACK_REFUSED PAYLOAD_BUDGET_EXCEEDED PUBLISHER_BUSY OWNERSHIP_LOST
                      POINTER_CONFLICT REGISTRY_CONFLICT ILLEGAL_TRANSITION STORAGE_ERROR
                      OBJECT_EXISTS OBJECT_NOT_FOUND PRECONDITION_FAILED UNSUPPORTED_CAPABILITY""",
    "OPERATOR": """budget_blocked_before_first_request budget_unknown budget_disabled
                   budget_limit_unknown budget_exhausted_or_raced_out consume_without_reservation
                   budget_schema_missing budget_identity_missing duplicate_budget_window
                   invalid_request_count budget_write_rejected""",
}
CODES = {code: group for group, codes in _CODES.items() for code in codes.split()}
for _stage in STAGES:
    for _suffix, _group in {
        "unfinished": "INTERRUPTED", "unsettled": "INTERRUPTED", "cancelled": "INTERRUPTED",
        "not_run": "OPERATOR", "failed": "OPERATOR", "blocked": "OPERATOR",
        "partial": "SOURCE", "checks_not_proven": "EVIDENCE",
    }.items():
        CODES[f"{_stage}_{_suffix}"] = _group


def failure_class(code):
    """Only recognized codes leave the boundary, never the detail after a colon."""
    if not isinstance(code, str):
        return "UNCLASSIFIED"
    prefix, _, detail = code.partition(":")
    if prefix == "budget_blocked" and detail.startswith("budget_"):
        return CODES.get(detail, "UNCLASSIFIED")
    if prefix == "INVALID_RESPONSE" and detail in (
            "records_not_a_list", "invalid_page", "record_not_an_object"):
        return "SOURCE"
    if re.fullmatch(r"HTTP_[1-5][0-9]{2}", code):
        return "SOURCE"
    if prefix in ("preflight_blocked", "silver_blocked"):
        if detail.startswith(("API_ACCESS_not_granted:", "RAW_STORAGE_not_granted:",
                              "INTERNAL_TRANSFORMATION denied:")):
            return "PERMISSION"
        if detail.startswith(("budget_not_allowed:", "dictionaries unusable:")) or detail.split("+")[0] in (
                "source_disabled", "source_config_missing_or_duplicate", "budget_evaluation_failed",
                "source not configured", "duplicate source_config rows - refusing to guess", "source disabled"):
            return "OPERATOR"
    return CODES.get(code, "UNCLASSIFIED")


class Missing(Exception):
    """Only fixed messages may appear in a report."""


def require(condition):
    if not condition:
        raise Missing("missing or inconsistent evidence")


def one(rows):
    require(len(rows) == 1)
    return rows[0]


def instant(us):
    require(type(us) is int)
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=us)


def hours(now, us):
    age = (now - instant(us)).total_seconds() / 3600
    require(age >= 0)
    return age


def _missing_table(exc):
    for method in ("getCondition", "getErrorClass"):
        getter = getattr(exc, method, None)
        if callable(getter):
            try:
                if getter() == "TABLE_OR_VIEW_NOT_FOUND":
                    return True
            except Exception:
                continue
    return "[TABLE_OR_VIEW_NOT_FOUND]" in str(exc)


class Evidence:
    """One materialization per source. Cache failures as well as empty results."""
    def __init__(self, spark, inputs, scope, execution_id, job_run_id):
        self.spark, self.inputs, self.scope = spark, inputs, scope
        self.execution_id, self.job_run_id = execution_id, job_run_id
        self.cache = {}

    def read(self, key, columns, suffix="", layer="metadata", **args):
        if key not in self.cache:
            table = self.inputs.table(layer, key)
            try:
                rows = self.spark.sql(f"SELECT {columns} FROM {table} {suffix}", args=args).collect()
                self.cache[key] = [dict(r.asDict()) if hasattr(r, "asDict") else dict(r) for r in rows]
            except Exception as exc:
                optional = key in ("publication_registry", "publisher_guard")
                self.cache[key] = Missing("not provisioned" if optional and _missing_table(exc)
                                          else "unreadable evidence")
        result = self.cache[key]
        if isinstance(result, Missing):
            raise result
        return result

    def nights(self):
        return self.read("pipeline_executions",
                         "execution_id, scope_id, job_run_id, status, error_code, bronze_run_id, "
                         "silver_run_id, gold_run_id, unix_micros(created_at) AS created_us, "
                         "unix_micros(updated_at) AS updated_us",
                         "WHERE execution_id = :eid OR status = 'OPEN'", eid=self.execution_id)

    def night(self):
        row = one([r for r in self.nights() if r["execution_id"] == self.execution_id])
        require(row["scope_id"] == self.scope.scope_id and row["job_run_id"] == self.job_run_id)
        return row

    def runs(self):
        # Include terminal Gold rows for guard checks and failed Bronze rows for reviews.
        params = {}
        scopes = []
        for i, scope_id in enumerate(SCOPES):
            scope = configured_scope(scope_id)
            scopes.append(f"(source_id = :src{i} AND country_code = :country{i})")
            params[f"src{i}"] = scope.source_id
            params[f"country{i}"] = scope.country_code
        ids = {}
        try:
            for i, row in enumerate(self.nights()):
                if row["status"] == "OPEN" and row.get("gold_run_id"):
                    ids[f"open_gold{i}"] = row["gold_run_id"]
            for stage in STAGES:
                rid = self.night()[stage + "_run_id"]
                if rid:
                    ids[stage] = rid
        except Missing:
            pass
        extra = "".join(f" OR run_id = :{s}" for s in ids)
        return self.read("pipeline_runs",
                         "run_id, role_id, status, error_code, "
                         "unix_micros(coalesce(started_at, created_at)) AS start_us",
                         f"WHERE ({' OR '.join(scopes)}) AND "
                         "(status IN ('CREATED','RUNNING') OR "
                         "(status = 'FAILED' AND error_code = :failure) " + extra + ")",
                         failure=CRITICAL_BRONZE_FAILURE, **params, **ids)

    def guard(self, key, resource, columns):
        row = one(self.read(key, "resource, generation, unix_micros(acquired_at) AS acquired_us, "
                            + columns, "LIMIT 2"))
        require(row["resource"] == resource and type(row["generation"]) is int and row["generation"] >= 0)
        return row

    def admission(self):
        return self.guard("orchestration_guard", "orchestration",
                          "execution_id, job_run_id, reviews_json")

    def publications(self):
        return self.read("publication_registry", "status, snapshot_id, unix_micros(expires_at) AS expiry_us",
                         f"WHERE channel = '{CHANNEL}' AND status IN ('PUBLISHED','VALIDATING','VALIDATED')")


def _outcome(db):
    night = db.night()
    status = night["status"]
    if status == "COMPLETE":
        return "OK", status, "night complete"
    if status not in ("FAILED", "INTERRUPTED"):
        raise Missing("no final nightly outcome")
    code = night.get("error_code")
    group = failure_class(code)
    if isinstance(code, str) and code in {s + suffix for s in STAGES for suffix in ("_failed", "_blocked", "_partial")}:
        try:
            rid = night[code.split("_")[0] + "_run_id"]
            detail = one([r for r in db.runs() if r["run_id"] == rid]).get("error_code")
            if detail:
                group = failure_class(detail)
        except (Missing, KeyError, TypeError):
            group = "UNCLASSIFIED"
    return "CRITICAL", {"outcome": status, "failure_class": group}, "night did not complete"


def _admission(db, now):
    g = db.admission()
    job = g["job_run_id"]
    if job is None:
        require(g["execution_id"] is None and g["acquired_us"] is None)
        return "OK", False, "free"
    require(canonical_job_run_id(job) and g["execution_id"])
    if job != db.job_run_id:
        return "CRITICAL", True, "another job run owns admission"
    age = hours(now, g["acquired_us"])
    return ("CRITICAL" if age > STALE_HOURS else "OK"), age, "admission age in hours"


def _gold(db):
    g = db.guard("gold_writer_guard", "gold", "owner IS NOT NULL AS held, run_id")
    require(type(g["held"]) is bool and g["held"] == (g["run_id"] is not None) == (g["acquired_us"] is not None))
    if not g["held"]:
        return "OK", False, "free"
    if not any(r["status"] == "OPEN" and r["gold_run_id"] == g["run_id"] for r in db.nights()):
        return "CRITICAL", True, "no matching open night"
    run = one([r for r in db.runs() if r["run_id"] == g["run_id"] and r["role_id"] == "gold"])
    if run["status"] in UNFINISHED_RUNS:
        return "OK", True, "Gold in progress"
    require(run["status"] in ("SUCCESS", "FAILED", "BLOCKED", "CANCELLED", "PARTIAL"))
    return "CRITICAL", True, "Gold ended with guard held"


def _stale(db, now):
    runs = [r for r in db.runs() if r["status"] in UNFINISHED_RUNS]
    ages = [hours(now, r["start_us"]) for r in runs if r["start_us"] is not None]
    stale = sum(a > STALE_HOURS for a in ages)
    require(stale or len(runs) == len(ages))
    return ("CRITICAL" if stale else "OK"), stale, "stale runs"


def _required_checks():
    from data_platform.quality import bronze_checks, silver_checks, gold_checks
    return {"bronze": bronze_checks.CRITICAL_CHECKS, "silver": silver_checks.CRITICAL_CHECKS,
            "gold": gold_checks.CRITICAL.values()}


def _quality(db):
    missing = False
    try:
        failures = {r["run_id"] for r in db.runs() if r["status"] == "FAILED"
                    and r["role_id"] not in ("silver", "gold")
                    and r["error_code"] == CRITICAL_BRONZE_FAILURE}
        if failures:
            raw = db.admission()["reviews_json"]
            reviews = {} if raw is None else json.loads(raw)
            require(isinstance(reviews, dict))
            for rid in failures.intersection(reviews):
                entry = reviews[rid]
                require(isinstance(entry, dict) and isinstance(entry.get("note"), str)
                        and entry["note"].strip() and type(entry.get("at_us")) is int)
            count = len(failures - reviews.keys())
            if count:
                return "CRITICAL", count, "unreviewed critical Bronze failures"
    except (Missing, ValueError, TypeError, KeyError):
        missing = True
    night = db.night()
    ids = {s: night[s + "_run_id"] for s in STAGES if night[s + "_run_id"]}
    require(ids)
    where = " OR ".join(f"(layer = '{s}' AND run_id = :{s})" for s in ids)
    rows = db.read("data_quality_results", "layer, check_id, severity, result_status",
                   "WHERE " + where, **ids)
    for severity, level in (("CRITICAL", "CRITICAL"), ("WARNING", "WARN")):
        count = sum(r["severity"] == severity and r["result_status"] == "FAIL" for r in rows)
        if count:
            return level, count, severity + " quality failures"
    require(not missing and len(ids) == len(STAGES))
    require(all(r["result_status"] == "PASS" and r["severity"] in ("CRITICAL", "WARNING", "INFO")
                for r in rows))
    for layer, checks in _required_checks().items():
        seen = [r["check_id"] for r in rows if r["layer"] == layer]
        require(all(seen.count(check) == 1 for check in checks))
    return "OK", len(rows), "quality checks passed"


def _freshness(db, now):
    row = one(db.read("checkpoints", "unix_micros(last_complete_window_end) AS end_us",
                      "WHERE scope_id = :scope LIMIT 2", scope=db.scope.scope_id))
    age = hours(now, row["end_us"])
    level = "CRITICAL" if age > CRITICAL_HOURS else "WARN" if age > FRESH_HOURS else "OK"
    return level, age, "checkpoint age in hours"


def _coverage(db):
    night = db.night()
    require(all(night[s + "_run_id"] for s in STAGES))
    row = one(db.read("source_coverage", "coverage_status, coverage_complete",
                      "WHERE snapshot_id = :sid AND scope_id = :scope AND bronze_run_id = :bronze "
                      "AND silver_run_id = :silver LIMIT 2", layer="gold",
                      sid=snapshot_id(night["gold_run_id"]), scope=db.scope.scope_id,
                      bronze=night["bronze_run_id"], silver=night["silver_run_id"]))
    require(row["coverage_status"] and type(row["coverage_complete"]) is bool)
    complete = row["coverage_complete"] and row["coverage_status"] == "COMPLETE"
    return ("OK" if complete else "CRITICAL"), complete, "complete Gold source coverage"


def _snapshot(db, now):
    publications = db.publications()
    require(all(r["status"] in ("PUBLISHED", "VALIDATING", "VALIDATED") for r in publications))
    live = [r for r in publications if r["status"] == "PUBLISHED"]
    if not live:
        return "CRITICAL", {"live": False}, "no live snapshot"
    expiry = instant(one(live)["expiry_us"])
    remaining = (expiry - now).total_seconds() / 3600
    return expiry_status(remaining), {"live": True, "expires_at": iso(expiry)}, "snapshot expiry UTC"


def _publisher(db, now):
    g = db.guard("publisher_guard", "publisher", "owner IS NOT NULL AS held, holder")
    holder = g["holder"]
    require(type(g["held"]) is bool and g["held"] == (holder is not None) == (g["acquired_us"] is not None))
    if not g["held"]:
        return "OK", {"held": False}, "free"
    # Holder is arbitrary text. Report only the publisher's known operation labels.
    safe = holder if re.fullmatch(r"(publish|revoke):gold_[a-f0-9]{32}|reconcile|rollback|enforce",
                                  holder) else "redacted"
    observed = {"held": True, "holder": safe, "age_hours": hours(now, g["acquired_us"])}
    opened = [r for r in db.nights() if r["status"] == "OPEN" and r["gold_run_id"]]
    if not opened:
        return "CRITICAL", observed, "publisher held without an open publication"
    for night in opened:
        sid = snapshot_id(night["gold_run_id"])
        if holder == "publish:" + sid and any(
                p["snapshot_id"] == sid and p["status"] in ("VALIDATING", "VALIDATED")
                for p in db.publications()):
            return "OK", observed, "matching publication in progress"
    return "CRITICAL", observed, "no matching publication in progress"


def _duration(db, now):
    night = db.night()
    end = now if night["status"] == "OPEN" else instant(night["updated_us"])
    require(end <= now)
    minutes = hours(end, night["created_us"]) * 60
    return ("WARN" if minutes > DURATION_MINUTES else "OK"), minutes, "night duration in minutes"


def evaluate(spark, *, scope_id, execution_id, job_run_id, now) -> dict:
    inputs = _inputs()
    inputs.isolated()
    now = utc(now)
    job_run_id = str(job_run_id)
    require(canonical_job_run_id(job_run_id))
    snapshot_id(execution_id)  # same canonical UUID validation as Gold run IDs
    db = Evidence(spark, inputs, configured_scope(scope_id), execution_id, job_run_id)
    checks = []

    def check(key, threshold, function, *args):
        try:
            status, observed, reason = function(db, *args)
        except Missing as exc:
            status, observed, reason = "UNKNOWN", None, str(exc)
        except (ValueError, KeyError, TypeError, OverflowError, AttributeError):
            status, observed, reason = "UNKNOWN", None, "invalid evidence"
        checks.append(dict(id=key, status=status, observed=observed, threshold=threshold, reason=reason))

    check("H01", "COMPLETE", _outcome)
    check("H02", f"free or same run <= {STALE_HOURS}h", _admission, now)
    check("H03", "free or Gold running in open night", _gold)
    check("H04", f"no unfinished runs > {STALE_HOURS}h", _stale, now)
    check("H05", "no critical or warning failures; Bronze reviewed", _quality)
    check("H06", f"WARN > {FRESH_HOURS}h, CRITICAL > {CRITICAL_HOURS}h", _freshness, now)
    check("H07", "COMPLETE", _coverage)
    check("H08", f"live, WARN < {EXPIRY_HOURS}h, CRITICAL <= 0h", _snapshot, now)
    check("H09", "free or publication in progress", _publisher, now)
    check("H10", f"<= {DURATION_MINUTES} minutes", _duration, now)
    return dict(schema_version=VERSION, scope_id=scope_id, execution_id=execution_id,
                job_run_id=job_run_id, evaluated_at=iso(now), checks=checks,
                status=worst(c["status"] for c in checks))


def record(spark, report) -> None:
    inputs = _inputs()
    inputs.isolated()
    key = "operational_health"
    if key in inputs.META:
        raise RuntimeError("health sink must not be pinned by Gold")
    table = inputs.table("metadata", key)
    body = json.dumps(report, sort_keys=True, separators=(",", ":"), allow_nan=False)
    fields = ("schema_version", "scope_id", "execution_id", "job_run_id", "evaluated_at", "status")
    args = {k: report[k] for k in fields}
    spark.sql(f"INSERT INTO {table} ({', '.join(fields)}, report_json) "
              "VALUES (:schema_version, :scope_id, :execution_id, :job_run_id, "
              "CAST(:evaluated_at AS TIMESTAMP), :status, :payload)",
              args=dict(args, payload=body)).collect()
    # Volume paths are fixed. Never take a path from a report or job parameter.
    with open(f"{VOLUME}/{uuid4().hex}.json", "x", encoding="utf-8") as f:
        f.write(body)
    with open(LATEST, "w", encoding="utf-8") as f:
        f.write(body)

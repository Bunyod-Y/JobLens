"""Independent QA Reference Oracle for JobLens Gold analytical policies.

TEST-ONLY ORACLE (lives under tests/gold/qa/, NEVER imported by production code).
Implements the Driver-approved mathematical definitions so fixtures, invariants,
and future Codex Gold outputs can be cross-checked deterministically without
requiring a Databricks cluster or duplicating production Gold modules.
"""

from __future__ import annotations

import re
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Any
from urllib.parse import parse_qs, urlsplit

from tests.gold.qa.fixtures import BLOCKED_PUBLIC_SOURCES, MIN_SALARY_SAMPLE

_PRIVATE_URL_PARAM_RE = re.compile(
    r"(?:api[_-]?key|token|secret|password|signature|credential|authorization|^app[_-]?id$)",
    re.IGNORECASE,
)


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _clean_non_empty(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped if stripped else None


def exact_linear_percentile(values: list[Decimal], q: float) -> Decimal:
    """Spark SQL percentile(col, q) exact linear interpolation over sorted values."""
    if not values:
        raise ValueError("Cannot compute percentile of empty list")
    ordered = sorted(values)
    n = len(ordered)
    if n == 1:
        return ordered[0].quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    pos = Decimal(str(q)) * Decimal(n - 1)
    lo = int(pos)
    hi = min(lo + 1, n - 1)
    frac = pos - Decimal(lo)
    result = ordered[lo] + frac * (ordered[hi] - ordered[lo])
    return result.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def select_as_of_history(history: list[dict[str, Any]], as_of_utc: datetime) -> list[dict[str, Any]]:
    """Half-open SCD2 as-of selection: valid_from <= as_of_utc < valid_to (or NULL)."""
    cutoff = _to_utc(as_of_utc)
    out = []
    for row in history:
        vf = _to_utc(row["valid_from"])
        vt = _to_utc(row["valid_to"]) if row["valid_to"] is not None else None
        if vf <= cutoff and (vt is None or cutoff < vt):
            out.append(row)
    return out


def filter_analytical_eligible(postings: list[dict[str, Any]],
                               allowed_sources: set[str]) -> list[dict[str, Any]]:
    """Distinct source-scoped ACTIVE postings from authorized analytical sources."""
    seen: dict[str, dict[str, Any]] = {}
    for p in postings:
        if p["record_status"] != "ACTIVE" or p["role_id"] is None:
            continue
        if p["source"] not in allowed_sources:
            continue
        seen[p["posting_key"]] = p
    return list(seen.values())


def is_display_eligible(posting: dict[str, Any], as_of_utc: datetime,
                        allowed_display_sources: set[str]) -> bool:
    """Strict public-snapshot-v1 display eligibility (separate from analytics!)."""
    source = posting["source"]
    if source.lower() in BLOCKED_PUBLIC_SOURCES or source not in allowed_display_sources:
        return False
    if posting["record_status"] != "ACTIVE" or posting["role_id"] is None:
        return False
    if _clean_non_empty(posting.get("company_name")) is None:
        return False
    pub = posting.get("published_at")
    if pub is None or _to_utc(pub) > _to_utc(as_of_utc):
        return False
    url = posting.get("original_url")
    if not url or not url.startswith("https://") or len(url) > 2048:
        return False
    parsed = urlsplit(url)
    if parsed.username or parsed.password:
        return False
    for params in (parse_qs(parsed.query), parse_qs(parsed.fragment)):
        if any(_PRIVATE_URL_PARAM_RE.search(k) for k in params):
            return False
    return True


def assign_row_ids(postings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Approved order: published_at DESC, posting_key ASC (0-based contiguous row_id).

    Postings with NULL published_at sort last (NULLS LAST).
    """
    with_pub = [p for p in postings if p.get("published_at") is not None]
    without_pub = [p for p in postings if p.get("published_at") is None]
    with_pub.sort(key=lambda p: (-_to_utc(p["published_at"]).timestamp(), p["posting_key"]))
    without_pub.sort(key=lambda p: p["posting_key"])
    ordered = with_pub + without_pub
    return [dict(p, row_id=idx) for idx, p in enumerate(ordered)]


def compute_homepage_metrics(eligible: list[dict[str, Any]]) -> dict[str, Any]:
    distinct_keys = {p["posting_key"] for p in eligible}
    distinct_companies = {
        _clean_non_empty(p.get("normalized_company_name"))
        for p in eligible
        if _clean_non_empty(p.get("normalized_company_name")) is not None
    }
    work_mode_counts: dict[str, int] = {"remote": 0, "hybrid": 0, "onsite": 0, "unknown": 0}
    for p in eligible:
        mode = p.get("work_mode") or "unknown"
        work_mode_counts[mode] = work_mode_counts.get(mode, 0) + 1
    return {
        "active_posting_count": len(distinct_keys),
        "distinct_company_count": len(distinct_companies),
        "distinct_role_count": len({p["role_id"] for p in eligible}),
        "distinct_country_count": len({p["country_code"] for p in eligible}),
        "work_mode_counts": work_mode_counts,
    }


def compute_skill_demand(eligible: list[dict[str, Any]],
                         skills: list[dict[str, Any]],
                         dictionary_version: int) -> dict[str, Any]:
    """Denominator = all eligible postings (zero-skill postings INCLUDED)."""
    eligible_keys = {p["posting_key"] for p in eligible}
    denom = len(eligible_keys)
    by_skill: dict[str, set[str]] = defaultdict(set)
    skilled_keys: set[str] = set()
    for s in skills:
        if s["dictionary_version"] != dictionary_version:
            continue
        pk = s["posting_key"]
        if pk not in eligible_keys:
            continue
        by_skill[s["skill_id"]].add(pk)
        skilled_keys.add(pk)
    rows = []
    for skill_id in sorted(by_skill):
        num = len(by_skill[skill_id])
        share = (
            (Decimal(num) / Decimal(denom)).quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)
            if denom > 0 else None
        )
        rows.append({
            "skill_id": skill_id,
            "dictionary_version": dictionary_version,
            "posting_count": num,
            "eligible_posting_count": denom,
            "demand_share": share,
        })
    return {
        "eligible_posting_count": denom,
        "postings_with_any_skill_count": len(skilled_keys),
        "postings_without_skill_count": denom - len(skilled_keys),
        "rows": rows,
    }


def compute_market_trends(eligible: list[dict[str, Any]],
                          as_of_utc: datetime) -> dict[str, dict[str, int]]:
    cutoff_date = _to_utc(as_of_utc).date()
    published: dict[str, int] = defaultdict(int)
    newly_observed: dict[str, int] = defaultdict(int)
    for p in eligible:
        pub = p.get("published_at")
        if pub is not None:
            d = _to_utc(pub).date()
            if d <= cutoff_date:
                published[d.isoformat()] += 1
        fs = p.get("first_seen_at")
        if fs is not None:
            d = _to_utc(fs).date()
            if d <= cutoff_date:
                newly_observed[d.isoformat()] += 1
    return {
        "published": dict(sorted(published.items())),
        "newly_observed": dict(sorted(newly_observed.items())),
    }


def compute_salary_statistics(eligible: list[dict[str, Any]],
                              min_sample: int = MIN_SALARY_SAMPLE) -> dict[str, Any]:
    """Approved salary policy:
    - Segment by (salary_currency, salary_period, salary_is_predicted).
    - Exclude salary_is_predicted IS NULL from benchmarks!
    - Never substitute 0 for missing/invalid salary.
    - Suppress slices with valid_salary_count < min_sample (all quantiles & min/max NULL).
    """
    buckets: dict[tuple[str, str, bool], list[Decimal]] = defaultdict(list)
    excluded_unknown_pred = 0
    missing_count = 0
    invalid_count = 0
    for p in eligible:
        valid = p.get("salary_is_valid")
        if valid is None:
            missing_count += 1
            continue
        if valid is False:
            invalid_count += 1
            continue
        pred = p.get("salary_is_predicted")
        if pred is None:
            excluded_unknown_pred += 1
            continue
        mid = p.get("salary_midpoint")
        if mid is None or Decimal(str(mid)) <= 0:
            invalid_count += 1
            continue
        key = (p["salary_currency"], p["salary_period"], bool(pred))
        buckets[key].append(Decimal(str(mid)))

    slices = {}
    for key, mids in sorted(buckets.items()):
        count = len(mids)
        if count < min_sample:
            slices[key] = {
                "valid_salary_count": count,
                "is_suppressed": True,
                "p25_midpoint": None,
                "median_midpoint": None,
                "p75_midpoint": None,
                "min_observed_midpoint": None,
                "max_observed_midpoint": None,
            }
        else:
            slices[key] = {
                "valid_salary_count": count,
                "is_suppressed": False,
                "p25_midpoint": exact_linear_percentile(mids, 0.25),
                "median_midpoint": exact_linear_percentile(mids, 0.50),
                "p75_midpoint": exact_linear_percentile(mids, 0.75),
                "min_observed_midpoint": min(mids).quantize(Decimal("0.01")),
                "max_observed_midpoint": max(mids).quantize(Decimal("0.01")),
            }
    return {
        "slices": slices,
        "excluded_unknown_prediction_count": excluded_unknown_pred,
        "missing_salary_count": missing_count,
        "invalid_salary_count": invalid_count,
    }


def classify_coverage(record: dict[str, Any]) -> str:
    """Approved coverage classification — missing evidence MUST be UNKNOWN."""
    if not record.get("permission_granted"):
        return "BLOCKED"
    if not record.get("checkpoint_present") or not record.get("manifest_present"):
        return "UNKNOWN"
    if record.get("planned_pages") is None or record.get("completed_pages") is None:
        return "UNKNOWN"
    if record.get("all_requests_succeeded") is None:
        return "UNKNOWN"
    if not record["all_requests_succeeded"] or (record.get("critical_dq_failures") or 0) > 0:
        return "FAILED"
    if record["planned_pages"] == 0:
        return "NO_DATA"
    if record["completed_pages"] < record["planned_pages"] or not record.get("checkpoint_advanced"):
        return "PARTIAL"
    return "COMPLETE"


def evaluate_permission_reference(rows: list[dict[str, Any]], source_id: str,
                                  permission_type: str, at_utc: datetime) -> dict[str, Any]:
    """Approved fail-closed permission evaluator (NO LIMIT 10, exact UTC comparison)."""
    at = _to_utc(at_utc)
    matching = [
        r for r in rows
        if r["source_id"] == source_id and r["permission_type"] == permission_type
    ]
    if not matching:
        return {"decision": "DENIED", "reason": "missing"}
    active = [
        r for r in matching
        if _to_utc(r["effective_from"]) <= at
        and (r["effective_to"] is None or at < _to_utc(r["effective_to"]))
    ]
    if any(r["permission_status"] == "REVOKED" for r in active):
        return {"decision": "DENIED", "reason": "active REVOKED record"}
    approved = [r for r in active if r["permission_status"] == "APPROVED"]
    if len(approved) > 1:
        return {"decision": "DENIED", "reason": "conflicting overlapping APPROVED records"}
    if len(approved) == 1:
        if not approved[0].get("evidence_reference"):
            return {"decision": "DENIED", "reason": "APPROVED without evidence_reference"}
        return {"decision": "GRANTED", "reason": "active APPROVED with evidence",
                "permission_id": approved[0]["permission_id"]}
    return {"decision": "DENIED", "reason": "no active APPROVED record"}


def build_filter_options(indexed_jobs: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Build strictly ascending inverted row_id indexes; omit work_mode='unknown'."""
    facets: dict[str, dict[str, list[int]]] = {
        "role": defaultdict(list),
        "country": defaultdict(list),
        "mode": defaultdict(list),
        "skill": defaultdict(list),
    }
    for job in indexed_jobs:
        rid = job["row_id"]
        facets["role"][job["role_id"]].append(rid)
        facets["country"][job["country_code"]].append(rid)
        mode = job.get("work_mode")
        if mode and mode != "unknown":
            facets["mode"][mode].append(rid)
        for sid in sorted(set(job.get("skill_ids", []))):
            facets["skill"][sid].append(rid)
    return {
        facet: [
            {"id": oid, "label": oid, "rows": sorted(rows)}
            for oid, rows in sorted(options.items())
        ]
        for facet, options in facets.items()
    }


def count_cross_source_duplicates(eligible: list[dict[str, Any]]) -> int:
    """Diagnostic count of (country, normalized_company, normalized_title) seen on >1 source."""
    sources_by_sig: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    for p in eligible:
        comp = _clean_non_empty(p.get("normalized_company_name"))
        title = _clean_non_empty(p.get("normalized_title"))
        if comp and title:
            sources_by_sig[(p["country_code"], comp, title)].add(p["source"])
    return sum(1 for srcs in sources_by_sig.values() if len(srcs) > 1)

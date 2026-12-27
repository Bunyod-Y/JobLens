"""Deterministic synthetic test fixtures for JobLens Phase 6E Gold QA.

All records are 100% synthetic (no real job listings, no Adzuna/Remotive live
payloads, no credentials). Timestamps are explicitly UTC-aware.

Aligned with the Driver-approved Gold analytical policies:
  - 7 Gold business datasets + 1 supporting input-lineage metadata table.
  - Full snapshot rebuilds over pinned current-state Delta inputs.
  - UTC and half-open reporting windows [window_start, window_end).
  - Row IDs ordered by (published_at DESC, posting_key ASC).
  - Distinct source-scoped posting counts (COUNT(DISTINCT posting_key)).
  - Zero-skill postings included in skill denominators.
  - Missing and blank companies excluded from company counts.
  - Separate analytical and display eligibility.
  - Exact salary percentiles (linear interpolation, spark percentile()).
  - Minimum valid salary sample of 10 (suppress < 10 including min/max).
  - Unknown salary_is_predicted (NULL) excluded from salary benchmarks.
  - No historical skill reconstruction from current skill relationships.
  - Missing coverage evidence classified as UNKNOWN.
  - Public analytics and publication disabled (ALLOW_PUBLICATION=False,
    ALLOW_PUBLIC_METRICS=False).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

# ---------------------------------------------------------------------------
# Approved policy constants
# ---------------------------------------------------------------------------

GOLD_BUSINESS_TABLES = (
    "job_explorer",
    "filter_options",
    "homepage_metrics",
    "skill_demand",
    "market_trends",
    "salary_statistics",
    "source_coverage",
)
GOLD_LINEAGE_TABLE = "snapshot_input_lineage"

ROW_ID_ORDER = ("published_at DESC", "posting_key ASC")
MIN_SALARY_SAMPLE = 10
COVERAGE_STATUSES = ("COMPLETE", "PARTIAL", "FAILED", "BLOCKED", "NO_DATA", "UNKNOWN")
BLOCKED_PUBLIC_SOURCES = ("adzuna", "remotive")

WINDOW_START_UTC = datetime(2026, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
WINDOW_END_UTC = datetime(2026, 7, 1, 0, 0, 0, tzinfo=timezone.utc)
AS_OF_UTC = datetime(2026, 6, 10, 0, 0, 0, tzinfo=timezone.utc)
TASHKENT_TZ = timezone(timedelta(hours=5))

BASE_POSTING: dict[str, Any] = {
    "source": "pub_alpha",
    "country_code": "GB",
    "role_id": "data_engineer",
    "record_status": "ACTIVE",
    "job_title": "Data Engineer",
    "normalized_title": "data engineer",
    "seniority_level": "unknown",
    "company_name": "Acme Ltd",
    "normalized_company_name": "acme ltd",
    "location_name": "London",
    "region_name": "Greater London",
    "city_name": "London",
    "work_mode": "remote",
    "contract_time": "full_time",
    "contract_type": "permanent",
    "salary_min": None,
    "salary_max": None,
    "salary_currency": None,
    "salary_period": None,
    "salary_is_predicted": None,
    "salary_is_valid": None,
    "salary_midpoint": None,
    "original_url": "https://publisher-alpha.example/jobs/default",
    "published_at": datetime(2026, 6, 9, 9, 0, 0, tzinfo=timezone.utc),
    "first_seen_at": datetime(2026, 6, 9, 12, 0, 0, tzinfo=timezone.utc),
    "last_seen_at": datetime(2026, 6, 9, 12, 0, 0, tzinfo=timezone.utc),
    "dictionary_version": 1,
    "transformation_version": 1,
    "quality_flags": [],
}


def make_posting(posting_key: str, **overrides: Any) -> dict[str, Any]:
    parts = posting_key.split(":", 2)
    row = dict(BASE_POSTING)
    row["posting_key"] = posting_key
    row["source"] = parts[0]
    row["country_code"] = parts[1]
    row["source_job_id"] = parts[2]
    row["original_url"] = f"https://{parts[0]}.example/jobs/{parts[2]}"
    row.update(overrides)
    if "salary_min" in overrides or "salary_max" in overrides:
        lo = row["salary_min"]
        hi = row["salary_max"]
        cur = row["salary_currency"]
        per = row["salary_period"]
        if (lo is not None and hi is not None and lo > 0 and hi > 0
                and lo <= hi and cur and len(cur) == 3 and per):
            row["salary_is_valid"] = True
            row["salary_midpoint"] = (Decimal(str(lo)) + Decimal(str(hi))) / Decimal("2")
        elif any(v is not None for v in (lo, hi, cur, per, row["salary_is_predicted"])):
            row["salary_is_valid"] = False
            row["salary_midpoint"] = None
            row["quality_flags"] = ["INVALID_SALARY"]
    return row


def make_skill(posting_key: str, skill_id: str, dictionary_version: int = 1,
               matched_aliases: list[str] | None = None) -> dict[str, Any]:
    return {
        "posting_key": posting_key,
        "skill_id": skill_id,
        "dictionary_version": dictionary_version,
        "matched_aliases": sorted(matched_aliases or [skill_id]),
    }


def make_permission(source_id: str, permission_type: str, version: int,
                    status: str, effective_from: datetime,
                    effective_to: datetime | None = None,
                    evidence_reference: str | None = "REF-SYNTH-APPROVED",
                    attribution_required: bool = False,
                    retention_days: int | None = None) -> dict[str, Any]:
    return {
        "permission_id": f"{source_id}#{permission_type}#v{version}",
        "source_id": source_id,
        "permission_type": permission_type,
        "permission_status": status,
        "effective_from": effective_from,
        "effective_to": effective_to,
        "retention_days": retention_days,
        "attribution_required": attribution_required,
        "attribution_text": "Synthetic Source" if attribution_required else None,
        "attribution_url": f"https://{source_id}.example/" if attribution_required else None,
        "evidence_reference": evidence_reference,
        "permission_version": version,
    }


# ---------------------------------------------------------------------------
# F1: Distinct counts, multi-skill denominator, company exclusion,
#     UTC vs Asia/Tashkent, row_id ordering (published_at DESC, posting_key ASC)
# ---------------------------------------------------------------------------

def fixture_f1_core_metrics() -> dict[str, Any]:
    postings = [
        # 2026-06-08T22:00:00Z == 2026-06-09T03:00:00+05:00 (Asia/Tashkent!)
        make_posting(
            "pub_alpha:GB:101",
            company_name="Acme Ltd",
            normalized_company_name="acme ltd",
            work_mode="remote",
            published_at=datetime(2026, 6, 8, 10, 0, 0, tzinfo=timezone.utc),
            first_seen_at=datetime(2026, 6, 8, 22, 0, 0, tzinfo=timezone.utc),
        ),
        # Tie on published_at with pub_beta:GB:201 -> posting_key ASC breaks tie
        make_posting(
            "pub_alpha:GB:102",
            company_name="  acme   ltd ",
            normalized_company_name="acme ltd",
            work_mode="hybrid",
            published_at=datetime(2026, 6, 9, 15, 0, 0, tzinfo=timezone.utc),
            first_seen_at=datetime(2026, 6, 9, 12, 0, 0, tzinfo=timezone.utc),
        ),
        # Missing company (NULL) + unknown work_mode + ZERO skills
        make_posting(
            "pub_alpha:GB:103",
            company_name=None,
            normalized_company_name=None,
            work_mode="unknown",
            published_at=datetime(2026, 6, 9, 11, 0, 0, tzinfo=timezone.utc),
            first_seen_at=datetime(2026, 6, 9, 12, 0, 0, tzinfo=timezone.utc),
        ),
        # Blank company ('') from Silver standardization bug + ZERO skills
        make_posting(
            "pub_alpha:GB:104",
            company_name="",
            normalized_company_name="",
            location_name="",
            work_mode="onsite",
            published_at=datetime(2026, 6, 9, 10, 0, 0, tzinfo=timezone.utc),
            first_seen_at=datetime(2026, 6, 9, 12, 0, 0, tzinfo=timezone.utc),
        ),
        # Same company & title as pub_alpha:GB:101, DIFFERENT source -> DISTINCT posting_key
        make_posting(
            "pub_beta:GB:201",
            company_name="Acme Ltd",
            normalized_company_name="acme ltd",
            work_mode="onsite",
            published_at=datetime(2026, 6, 9, 15, 0, 0, tzinfo=timezone.utc),
            first_seen_at=datetime(2026, 6, 9, 22, 0, 0, tzinfo=timezone.utc),
        ),
        # OUT_OF_SCOPE -> MUST be excluded from all active Gold datasets
        make_posting(
            "pub_alpha:GB:999",
            record_status="OUT_OF_SCOPE",
            role_id=None,
            company_name="Other Co",
            normalized_company_name="other co",
            work_mode="remote",
            published_at=datetime(2026, 6, 9, 8, 0, 0, tzinfo=timezone.utc),
            first_seen_at=datetime(2026, 6, 9, 12, 0, 0, tzinfo=timezone.utc),
        ),
    ]
    skills = [
        # Multi-skill posting + multi-alias single skill (Apache Spark + Spark -> 1)
        make_skill("pub_alpha:GB:101", "sql", 1, ["SQL"]),
        make_skill("pub_alpha:GB:101", "python", 1, ["Python"]),
        make_skill("pub_alpha:GB:101", "apache_spark", 1, ["Apache Spark", "Spark"]),
        make_skill("pub_alpha:GB:102", "sql", 1, ["SQL"]),
        make_skill("pub_alpha:GB:102", "pyspark", 1, ["PySpark"]),
        make_skill("pub_beta:GB:201", "sql_server", 1, ["Microsoft SQL Server"]),
        # OUT_OF_SCOPE skill -> excluded from numerator & denominator
        make_skill("pub_alpha:GB:999", "python", 1, ["Python"]),
    ]
    expected = {
        "active_posting_count": 5,
        "distinct_company_count": 1,  # only 'acme ltd'; NULL, '', OUT_OF_SCOPE excluded
        "out_of_scope_count": 1,
        "work_mode_counts": {"remote": 1, "hybrid": 1, "onsite": 2, "unknown": 1},
        "skill_denominator": 5,
        "postings_with_any_skill_count": 3,
        "postings_without_skill_count": 2,  # 103 & 104 included in denominator!
        "skill_numerators": {
            "sql": 2,
            "python": 1,
            "apache_spark": 1,
            "pyspark": 1,
            "sql_server": 1,
        },
        # Ordered by published_at DESC, posting_key ASC (analytical-eligible order)
        "ordered_active_keys": [
            "pub_alpha:GB:102",  # 2026-06-09T15:00Z, alpha < beta
            "pub_beta:GB:201",   # 2026-06-09T15:00Z
            "pub_alpha:GB:103",  # 2026-06-09T11:00Z
            "pub_alpha:GB:104",  # 2026-06-09T10:00Z
            "pub_alpha:GB:101",  # 2026-06-08T10:00Z
        ],
        # Display-eligible excludes missing/blank company (103, 104)
        "ordered_display_keys": [
            "pub_alpha:GB:102",  # row_id = 0
            "pub_beta:GB:201",   # row_id = 1
            "pub_alpha:GB:101",  # row_id = 2
        ],
        "utc_newly_observed": {"2026-06-08": 1, "2026-06-09": 4},
        "utc_published": {"2026-06-08": 1, "2026-06-09": 4},
        "potential_cross_source_duplicates": 1,  # (GB, acme ltd, data engineer) across pub_alpha & pub_beta
    }
    return {"postings": postings, "skills": skills, "expected": expected, "as_of_utc": AS_OF_UTC}


# ---------------------------------------------------------------------------
# F2: Salary segmentation, exact percentiles, sample >= 10, NULL predicted excluded
# ---------------------------------------------------------------------------

def fixture_f2_salary() -> dict[str, Any]:
    postings: list[dict[str, Any]] = []
    # 10 valid GBP annual advertised (salary_is_predicted=False)
    advertised_mids = [40000, 45000, 50000, 55000, 60000, 65000, 70000, 75000, 80000, 90000]
    for idx, mid in enumerate(advertised_mids, start=1):
        postings.append(make_posting(
            f"pub_alpha:GB:sal_adv_{idx:02d}",
            salary_min=mid - 5000,
            salary_max=mid + 5000,
            salary_currency="GBP",
            salary_period="annual",
            salary_is_predicted=False,
        ))
    # 9 valid GBP annual predicted (below min sample 10 -> SUPPRESSED!)
    for idx in range(1, 10):
        mid = 50000 + idx * 1000
        postings.append(make_posting(
            f"pub_alpha:GB:sal_pred_{idx:02d}",
            salary_min=mid - 2000,
            salary_max=mid + 2000,
            salary_currency="GBP",
            salary_period="annual",
            salary_is_predicted=True,
        ))
    # 1 valid GBP annual UNKNOWN prediction (salary_is_predicted=None -> EXCLUDED from benchmarks!)
    postings.append(make_posting(
        "pub_alpha:GB:sal_unk_pred_01",
        salary_min=55000,
        salary_max=65000,
        salary_currency="GBP",
        salary_period="annual",
        salary_is_predicted=None,
    ))
    # 1 valid EUR annual advertised -> separate currency slice (< 10 -> suppressed)
    postings.append(make_posting(
        "pub_alpha:GB:sal_eur_01",
        salary_min=60000,
        salary_max=70000,
        salary_currency="EUR",
        salary_period="annual",
        salary_is_predicted=False,
    ))
    # 1 valid GBP hourly advertised -> separate period slice (< 10 -> suppressed)
    postings.append(make_posting(
        "pub_alpha:GB:sal_hr_01",
        salary_min=45,
        salary_max=55,
        salary_currency="GBP",
        salary_period="hourly",
        salary_is_predicted=False,
    ))
    # 1 missing salary (all NULL -> NOT 0!)
    postings.append(make_posting("pub_alpha:GB:sal_missing_01"))
    # 1 invalid salary (min > max)
    postings.append(make_posting(
        "pub_alpha:GB:sal_inv_swap_01",
        salary_min=60000,
        salary_max=50000,
        salary_currency="GBP",
        salary_period="annual",
        salary_is_predicted=False,
    ))
    # 1 invalid salary (single bound)
    postings.append(make_posting(
        "pub_alpha:GB:sal_inv_single_01",
        salary_min=50000,
        salary_max=None,
        salary_currency="GBP",
        salary_period="annual",
        salary_is_predicted=False,
    ))
    # 1 raw negative-only salary lost by parser before validation (defect witness)
    postings.append(make_posting(
        "pub_alpha:GB:sal_inv_neg_only_01",
        raw_salary_min=-5000,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        salary_period=None,
        salary_is_predicted=None,
    ))

    expected = {
        "total_postings": 26,
        "benchmark_eligible_slices": {
            ("GBP", "annual", False): {
                "valid_salary_count": 10,
                "is_suppressed": False,
                "p25_midpoint": Decimal("51250.00"),
                "median_midpoint": Decimal("62500.00"),
                "p75_midpoint": Decimal("73750.00"),
                "min_observed_midpoint": Decimal("40000.00"),
                "max_observed_midpoint": Decimal("90000.00"),
            },
            ("GBP", "annual", True): {
                "valid_salary_count": 9,
                "is_suppressed": True,
                "p25_midpoint": None,
                "median_midpoint": None,
                "p75_midpoint": None,
                "min_observed_midpoint": None,
                "max_observed_midpoint": None,
            },
            ("EUR", "annual", False): {
                "valid_salary_count": 1,
                "is_suppressed": True,
                "p25_midpoint": None,
                "median_midpoint": None,
                "p75_midpoint": None,
                "min_observed_midpoint": None,
                "max_observed_midpoint": None,
            },
            ("GBP", "hourly", False): {
                "valid_salary_count": 1,
                "is_suppressed": True,
                "p25_midpoint": None,
                "median_midpoint": None,
                "p75_midpoint": None,
                "min_observed_midpoint": None,
                "max_observed_midpoint": None,
            },
        },
        "excluded_unknown_prediction_count": 1,
        "missing_salary_count_silver_view": 2,  # missing_01 + parser-dropped neg_only_01
        "invalid_salary_count_silver_view": 2,  # swap_01 + single_01
    }
    return {"postings": postings, "expected": expected}


# ---------------------------------------------------------------------------
# F3: SCD2 half-open intervals [valid_from, valid_to) & A -> B -> A reversion
# ---------------------------------------------------------------------------

def fixture_f3_scd2_history() -> dict[str, Any]:
    t1 = datetime(2026, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 6, 5, 0, 0, 0, tzinfo=timezone.utc)
    t3 = datetime(2026, 6, 8, 0, 0, 0, tzinfo=timezone.utc)
    history = [
        {"posting_key": "pub_alpha:GB:301", "version_number": 1, "valid_from": t1,
         "valid_to": t2, "is_current": False, "role_id": None,
         "record_status": "OUT_OF_SCOPE", "job_title": "Data Analyst",
         "salary_midpoint": Decimal("50000.00"), "business_hash": "a" * 64},
        {"posting_key": "pub_alpha:GB:301", "version_number": 2, "valid_from": t2,
         "valid_to": t3, "is_current": False, "role_id": "data_engineer",
         "record_status": "ACTIVE", "job_title": "Data Engineer",
         "salary_midpoint": Decimal("70000.00"), "business_hash": "b" * 64},
        {"posting_key": "pub_alpha:GB:301", "version_number": 3, "valid_from": t3,
         "valid_to": None, "is_current": True, "role_id": None,
         "record_status": "OUT_OF_SCOPE", "job_title": "Data Analyst",
         "salary_midpoint": Decimal("50000.00"), "business_hash": "a" * 64},
    ]
    # Absence case: posting 302 never updated after t1 -> remains open
    history.append(
        {"posting_key": "pub_alpha:GB:302", "version_number": 1, "valid_from": t1,
         "valid_to": None, "is_current": True, "role_id": "data_engineer",
         "record_status": "ACTIVE", "job_title": "Data Engineer",
         "salary_midpoint": Decimal("60000.00"), "business_hash": "c" * 64}
    )
    probes = [
        (datetime(2026, 5, 31, 23, 59, 59, tzinfo=timezone.utc), []),
        (t1, ["pub_alpha:GB:302"]),
        (datetime(2026, 6, 4, 23, 59, 59, tzinfo=timezone.utc), ["pub_alpha:GB:302"]),
        (t2, ["pub_alpha:GB:301", "pub_alpha:GB:302"]),  # valid_from inclusive
        (t3, ["pub_alpha:GB:302"]),                      # valid_to exclusive
        (datetime(2026, 6, 20, 0, 0, 0, tzinfo=timezone.utc), ["pub_alpha:GB:302"]),
    ]
    return {"history": history, "probes": probes}


# ---------------------------------------------------------------------------
# F4: > 10 permission versions with authoritative REVOKED v11 + mixed sources
# ---------------------------------------------------------------------------

def fixture_f4_permissions() -> dict[str, Any]:
    base = datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    # 12 rows for pub_over_10_revoked / INTERNAL_ANALYTICS:
    #   v1..v10 = APPROVED (historical/superseded; v10 covers 2026!)
    #   v11     = REVOKED  (active during 2026 — MUST DOMINATE v10!)
    #   v12     = PENDING  (future)
    rows: list[dict[str, Any]] = []
    for v in range(1, 10):
        rows.append(make_permission(
            "pub_over_10_revoked", "INTERNAL_ANALYTICS", v, "APPROVED",
            effective_from=base + timedelta(days=(v - 1) * 30),
            effective_to=base + timedelta(days=v * 30),
        ))
    # v10: active open-ended APPROVED (sits inside LIMIT 10!)
    rows.append(make_permission(
        "pub_over_10_revoked", "INTERNAL_ANALYTICS", 10, "APPROVED",
        effective_from=datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        effective_to=None,
    ))
    # v11: authoritative REVOKED (sits at position 11 -> DROPPED by LIMIT 10!)
    rows.append(make_permission(
        "pub_over_10_revoked", "INTERNAL_ANALYTICS", 11, "REVOKED",
        effective_from=datetime(2026, 6, 1, 0, 0, 0, tzinfo=timezone.utc),
        effective_to=None,
        evidence_reference="REF-REVOCATION-2026-06",
    ))
    # v12: PENDING future draft
    rows.append(make_permission(
        "pub_over_10_revoked", "INTERNAL_ANALYTICS", 12, "PENDING",
        effective_from=datetime(2026, 7, 1, 0, 0, 0, tzinfo=timezone.utc),
        effective_to=None,
        evidence_reference=None,
    ))
    # Mixed source set
    rows.append(make_permission(
        "pub_alpha", "INTERNAL_ANALYTICS", 1, "APPROVED",
        effective_from=datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        effective_to=None,
    ))
    rows.append(make_permission(
        "pub_alpha", "PUBLIC_LISTINGS", 1, "APPROVED",
        effective_from=datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        effective_to=None,
        attribution_required=True,
    ))
    rows.append(make_permission(
        "pub_no_evidence", "INTERNAL_ANALYTICS", 1, "APPROVED",
        effective_from=datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        effective_to=None,
        evidence_reference=None,
    ))
    rows.append(make_permission(
        "pub_expired", "INTERNAL_ANALYTICS", 1, "APPROVED",
        effective_from=datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        effective_to=datetime(2026, 6, 1, 0, 0, 0, tzinfo=timezone.utc),
    ))
    rows.append(make_permission(
        "pub_conflict", "INTERNAL_ANALYTICS", 1, "APPROVED",
        effective_from=datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        effective_to=None,
        evidence_reference="REF-1",
    ))
    rows.append(make_permission(
        "pub_conflict", "INTERNAL_ANALYTICS", 2, "APPROVED",
        effective_from=datetime(2026, 5, 1, 0, 0, 0, tzinfo=timezone.utc),
        effective_to=None,
        evidence_reference="REF-2",
    ))
    rows.append(make_permission(
        "adzuna", "INTERNAL_ANALYTICS", 1, "PENDING",
        effective_from=datetime(2026, 12, 24, 0, 0, 0, tzinfo=timezone.utc),
        effective_to=None,
        evidence_reference=None,
    ))
    return {"permissions": rows, "at_utc": AS_OF_UTC}


# ---------------------------------------------------------------------------
# F5: Coverage statuses (COMPLETE empty vs PARTIAL vs FAILED vs UNKNOWN)
# ---------------------------------------------------------------------------

def fixture_f5_coverage() -> list[dict[str, Any]]:
    return [
        # Complete window with genuinely 0 postings
        {"source_id": "pub_empty", "country_code": "GB", "role_id": "data_engineer",
         "checkpoint_present": True, "checkpoint_advanced": True,
         "manifest_present": True, "all_requests_succeeded": True,
         "planned_pages": 1, "completed_pages": 1, "critical_dq_failures": 0,
         "permission_granted": True, "active_posting_count": 0,
         "expected_status": "COMPLETE"},
        # Partial ingestion (page 1 of 3)
        {"source_id": "pub_partial", "country_code": "GB", "role_id": "data_engineer",
         "checkpoint_present": True, "checkpoint_advanced": False,
         "manifest_present": True, "all_requests_succeeded": True,
         "planned_pages": 3, "completed_pages": 1, "critical_dq_failures": 0,
         "permission_granted": True, "active_posting_count": 50,
         "expected_status": "PARTIAL"},
        # Failed ingestion (HTTP 500)
        {"source_id": "pub_failed", "country_code": "GB", "role_id": "data_engineer",
         "checkpoint_present": True, "checkpoint_advanced": False,
         "manifest_present": True, "all_requests_succeeded": False,
         "planned_pages": 1, "completed_pages": 0, "critical_dq_failures": 0,
         "permission_granted": True, "active_posting_count": 0,
         "expected_status": "FAILED"},
        # Blocked by permissions
        {"source_id": "pub_blocked", "country_code": "GB", "role_id": "data_engineer",
         "checkpoint_present": False, "checkpoint_advanced": False,
         "manifest_present": False, "all_requests_succeeded": False,
         "planned_pages": 0, "completed_pages": 0, "critical_dq_failures": 0,
         "permission_granted": False, "active_posting_count": 0,
         "expected_status": "BLOCKED"},
        # No pages planned (configured but empty plan)
        {"source_id": "pub_no_data", "country_code": "GB", "role_id": "data_engineer",
         "checkpoint_present": True, "checkpoint_advanced": False,
         "manifest_present": True, "all_requests_succeeded": True,
         "planned_pages": 0, "completed_pages": 0, "critical_dq_failures": 0,
         "permission_granted": True, "active_posting_count": 0,
         "expected_status": "NO_DATA"},
        # Missing coverage evidence -> APPROVED POLICY: UNKNOWN (never COMPLETE!)
        {"source_id": "pub_missing_evidence", "country_code": "GB", "role_id": "data_engineer",
         "checkpoint_present": False, "checkpoint_advanced": None,
         "manifest_present": False, "all_requests_succeeded": None,
         "planned_pages": None, "completed_pages": None, "critical_dq_failures": None,
         "permission_granted": True, "active_posting_count": 12,
         "expected_status": "UNKNOWN"},
    ]


# ---------------------------------------------------------------------------
# F6: Display vs analytical eligibility separation
# ---------------------------------------------------------------------------

def fixture_f6_display_eligibility() -> dict[str, Any]:
    postings = [
        # Fully eligible for both analytics and display
        make_posting("pub_alpha:GB:d1", published_at=datetime(2026, 6, 9, 12, 0, 0, tzinfo=timezone.utc)),
        # Missing company -> analytical OK, display EXCLUDED
        make_posting("pub_alpha:GB:d2", company_name=None, normalized_company_name=None,
                     published_at=datetime(2026, 6, 9, 11, 0, 0, tzinfo=timezone.utc)),
        # Blank company '' -> analytical OK, display EXCLUDED
        make_posting("pub_alpha:GB:d3", company_name="", normalized_company_name="",
                     published_at=datetime(2026, 6, 9, 10, 0, 0, tzinfo=timezone.utc)),
        # Future published_at > AS_OF_UTC -> analytical OK (excluded from published trend), display EXCLUDED
        make_posting("pub_alpha:GB:d4", published_at=datetime(2026, 6, 15, 0, 0, 0, tzinfo=timezone.utc)),
        # NULL published_at -> analytical OK (excluded from published trend), display EXCLUDED
        make_posting("pub_alpha:GB:d5", published_at=None),
        # HTTP URL (not HTTPS) -> analytical OK, display EXCLUDED
        make_posting("pub_alpha:GB:d6", original_url="http://pub_alpha.example/jobs/d6"),
        # Credential query param -> analytical OK, display EXCLUDED
        make_posting("pub_alpha:GB:d7", original_url="https://pub_alpha.example/jobs/d7?api_key=leak"),
        # Blocked source (adzuna) -> analytical only if INTERNAL_ANALYTICS granted, display ALWAYS BLOCKED in v1
        make_posting("adzuna:GB:d8", original_url="https://www.adzuna.co.uk/jobs/d8"),
    ]
    return {
        "postings": postings,
        "approved_analytical_sources": {"pub_alpha", "adzuna"},
        "approved_display_sources": {"pub_alpha"},
        "expected_analytical_keys": [f"pub_alpha:GB:d{i}" for i in range(1, 8)] + ["adzuna:GB:d8"],
        "expected_display_keys": ["pub_alpha:GB:d1"],
    }


# ---------------------------------------------------------------------------
# F7: Overlapping skill aliases (hierarchical vs false-positive vs spelling drift)
# ---------------------------------------------------------------------------

SKILL_OVERLAP_CASES = [
    # (case_id, text, category, current_extractor_skills, proposed_policy_skills, note)
    ("OV-01", "We use Microsoft SQL Server daily", "conflated_or_spelling_drift",
     ["sql", "sql_server"], ["sql_server"],
     "Matches both sql and sql_server; 'MSSQL' does NOT match sql (inconsistent!)."),
    ("OV-02", "We use MSSQL daily", "safe_control",
     ["sql_server"], ["sql_server"],
     "Control for OV-01: same product, only sql_server matched."),
    ("OV-03", "Data stored in AWS S3", "hierarchical_platform",
     ["amazon_s3", "aws"], ["amazon_s3", "aws"],
     "Intentional if aws is declared parent_skill_id of amazon_s3; otherwise spelling-dependent."),
    ("OV-04", "Data stored in Amazon S3", "hierarchical_spelling_drift",
     ["amazon_s3"], ["amazon_s3", "aws"],
     "Same product as OV-03, but misses 'aws' because alias lacks 'AWS' token."),
    ("OV-05", "Pipelines built in Azure Data Factory", "hierarchical_platform",
     ["azure", "azure_data_factory"], ["azure", "azure_data_factory"],
     "Intentional only if explicit hierarchy metadata declares parent_skill_id='azure'."),
    ("OV-06", "Pipelines built in ADF", "hierarchical_spelling_drift",
     ["azure_data_factory"], ["azure", "azure_data_factory"],
     "Same product as OV-05, misses 'azure' without explicit parent inference."),
    ("OV-07", "Data stored in Azure Data Lake Storage", "hierarchical_platform",
     ["adls", "azure"], ["adls", "azure"],
     "Same pattern for Azure Synapse / Event Hubs / ADLS."),
    ("OV-08", "Experience with NoSQL, JavaScript, PySpark and GitHub", "word_boundary_safe",
     ["pyspark"], ["pyspark"],
     "Must NOT match sql, java, apache_spark, or git."),
]

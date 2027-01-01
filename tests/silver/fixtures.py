"""JobLens Phase 5 Silver test fixtures (test-only, synthetic).

Isolation model (the suite must run TWICE without manual reset, Phase 4 rule):
  * Every execution gets a unique timestamp tag; all posting ids are offset
    into the execution's 1000-wide id block (Phase 4 offset scheme reused),
    so posting_keys never collide across executions or with Phase 4 rows.
  * Silver id namespace inside a block: 900..989 (Phase 4 namespaces end at
    810, so no overlap).
  * Silver fixture data ALWAYS enters through the real Bronze ingestion
    framework (ingestion_service + MockAdapter) - no direct Bronze inserts,
    no fabricated Bronze references.
  * Budget identities are per-execution (fresh, healthy); the
    INTERNAL_TRANSFORMATION permission is seeded idempotently for the shared
    mock source (Silver eligibility needs it; Phase 4 only seeded
    API_ACCESS + RAW_STORAGE).
  * The Silver checkpoint scope (mocksource:GB:silver) is SHARED across
    executions by design: execution N+1 only picks up Bronze rows ingested
    after execution N's watermark - which is exactly its own fresh rows.

Silver fixture postings deliberately exercise: role-alias positives and
negatives, seniority variants, salary validity classes, skill
disambiguation pairs, and SCD2 business/technical change sequences.
"""

import sys
from pathlib import Path

sys.dont_write_bytecode = True  # /Workspace is read-only for __pycache__
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # this checkout first

from data_platform.ingestion.ingestion_service import run_ingestion
from data_platform.ingestion.mock_adapter import MockAdapter
from tests.bronze import fixtures as bfix


MOCK_SOURCE = bfix.MOCK_SOURCE

# Silver id namespace inside each execution's id block.
SILVER_IDS = range(900, 990)


def seed_silver_infrastructure(tag: str) -> dict:
    """Seed all mock rows Silver needs; returns budget identities.

    Reuses the Phase 4 seeding (which also sets this execution's posting-id
    offset), then adds: INTERNAL_TRANSFORMATION permission (Silver gate) and a
    per-execution 'silver' budget identity for fixture ingestion runs.
    """
    ids = bfix.seed_mock_infrastructure(tag)
    bfix._seed_permission(MOCK_SOURCE, "INTERNAL_TRANSFORMATION")
    silver_ident = f"mocksilver-{tag}"
    bfix._seed_budget(MOCK_SOURCE, silver_ident, limit=500)
    ids["silver"] = silver_ident
    return ids


def ingest(identity: str, postings, name: str = "silver_batch",
           run_id=None, pages: int = 1, total=None, role: str = "silver_ing"):
    """Ingest one synthetic Silver fixture batch through the REAL Bronze flow."""
    sc = {"pages": pages, "name": name, "postings": postings}
    if total is not None:
        sc["total_available"] = int(total)
    cfg = {"pipeline_name": "phase5_silver_fixture_ingest",
           "source_id": MOCK_SOURCE, "country_code": "GB", "role_id": role,
           "role_alias": "data engineer", "page_size": 50, "lookback_days": 7,
           "budget_identity": identity}
    return run_ingestion(MockAdapter(MOCK_SOURCE, sc), cfg, run_id=run_id)


def silv(i: int, **over) -> dict:
    """One synthetic Silver posting (id offset to this execution's block).

    Rich defaults so every standardization/classification/salary/skill path
    has something to chew on: title/company/location/salary fields, a
    description naming several dictionary skills, contract and url fields.
    """
    p = {
        "id": bfix.posting_id(i),
        "title": "Data Engineer",
        "company": {"display_name": f"Silver Mock Co {i}"},
        "salary_min": 50000, "salary_max": 70000,
        "salary_currency": "GBP", "salary_period": "annual",
        "salary_is_predicted": False,
        "location": {"area": ["London"], "country": "GB", "city": "London",
                     "region": "Greater London",
                     "display_name": "London, Greater London"},
        "description": (f"Synthetic silver posting {i} - test fixture, not "
                        f"real content. We use SQL, Python, Apache Spark and "
                        f"AWS daily."),
        "created": "2026-12-20T10:00:00Z",
        "contract_time": "full_time", "contract_type": "permanent",
        "redirect_url": f"https://example.invalid/job/{i}",
    }
    p.update(over)
    return p


def key(i: int, source: str = MOCK_SOURCE, country: str = "GB") -> str:
    """posting_key of fixture id i in this execution's block."""
    return f"{source}:{country}:{bfix.posting_id(i)}"


def silver_config(**over) -> dict:
    """run_silver_processing config for the fixture source/scope."""
    cfg = {"source_id": MOCK_SOURCE, "country_code": "GB"}
    cfg.update(over)
    return cfg
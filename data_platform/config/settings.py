"""JobLens boot-time application configuration.

Two configuration layers exist by design:

1. APPLICATION configuration (this file): static, versioned, safe defaults.
   It defines the namespace, environment switches and guardrails that must
   hold before any pipeline code runs. It never contains business rules.

2. METADATA-DRIVEN configuration (joblens.metadata.* tables, from Phase 3):
   source scopes, permissions, budgets, dictionaries and run state. Pipeline
   tasks read it at run time and the nightly job can change behavior without
   a code release.

This file must therefore NOT duplicate future metadata business rules
(e.g. per-source permission grants, role aliases, budget windows). It only
provides the hard, always-on safety defaults and the namespace resolver.

In test mode (ENVIRONMENT = "test"), every resolved write target is forced
into the joblens.test schema, so a misconfigured pipeline task cannot touch
production tables. This is LOGICAL isolation enforced by application code —
see docs/infrastructure_setup.md for what it does and does not guarantee.
"""

import os
import re

# ---------------------------------------------------------------------------
# Static configuration (safe defaults)
# ---------------------------------------------------------------------------

PROJECT_NAME = "JobLens"
CATALOG_NAME = "joblens"
# "test" | "production". One process has one environment. The job entry point sets the variable
# before anything else is imported; without it everything runs in test.
ENVIRONMENT = os.environ.get("JOBLENS_ENVIRONMENT", "test")

PROCESSING_TIMEZONE = "UTC"        # all persisted timestamps
SCHEDULE_TIMEZONE = "Asia/Tashkent"  # wall-clock schedule reference only

# Hard safety switches. These are the floor, not the ceiling: run-time
# metadata may tighten them but never loosen them.
# In test both stay False for ever. Production gets its own values here when the project owner
# releases them, so opening production never changes the synthetic job. Both are still closed.
ALLOW_EXTERNAL_CALLS = {"production": False}.get(ENVIRONMENT, False)
ALLOW_PUBLICATION = {"production": False}.get(ENVIRONMENT, False)
ALLOW_PUBLIC_METRICS = False
APPROVED_TEST_CALLS_REMAINING = 0

SCHEMAS = {
    "bronze": "Raw source-level ingestion records, flexible source payloads and ingestion lineage.",
    "silver": "Validated, standardized, deduplicated and historically tracked business entities.",
    "gold": "Snapshot-specific serving datasets and authorized business aggregations.",
    "metadata": "Pipeline configuration, orchestration state, source permissions, request accounting, processing versions and operational lineage.",
    "quarantine": "Rejected records, validation failures and controlled reprocessing information.",
    "test": "Isolated fixtures, integration tests, transformation validation and failure simulations.",
}

ALLOWED_LAYERS = frozenset(SCHEMAS)  # valid logical layers for table resolution
ALLOWED_ENVIRONMENTS = frozenset({"test", "production"})

# Secret scope of the Adzuna account. The project owner creates it; code only reads it.
PLANNED_SECRET_SCOPE = "joblens"
PLANNED_SECRET_KEYS = ("adzuna_app_id", "adzuna_app_key")

# ---------------------------------------------------------------------------
# Fail-safe validation: refuse to run if mandatory configuration is broken
# ---------------------------------------------------------------------------

_MANDATORY = (
    "PROJECT_NAME",
    "CATALOG_NAME",
    "ENVIRONMENT",
    "PROCESSING_TIMEZONE",
    "SCHEDULE_TIMEZONE",
    "ALLOW_EXTERNAL_CALLS",
    "ALLOW_PUBLICATION",
    "ALLOW_PUBLIC_METRICS",
    "APPROVED_TEST_CALLS_REMAINING",
)

_IDENTIFIER_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


def validate_settings() -> None:
    """Fail closed if mandatory configuration is missing or malformed.

    Raises RuntimeError naming every problem found. A pipeline that cannot
    prove its configuration is sound must not run.
    """
    problems = []

    for key in _MANDATORY:
        if key not in globals():
            problems.append(f"missing mandatory setting: {key}")

    if not isinstance(PROJECT_NAME, str) or not PROJECT_NAME.strip():
        problems.append("PROJECT_NAME must be a non-empty string")
    if not isinstance(CATALOG_NAME, str) or not _IDENTIFIER_RE.match(CATALOG_NAME):
        problems.append(f"CATALOG_NAME is not a safe identifier: {CATALOG_NAME!r}")
    if ENVIRONMENT not in ALLOWED_ENVIRONMENTS:
        problems.append(f"ENVIRONMENT must be one of {sorted(ALLOWED_ENVIRONMENTS)}, got {ENVIRONMENT!r}")
    for flag in ("ALLOW_EXTERNAL_CALLS", "ALLOW_PUBLICATION", "ALLOW_PUBLIC_METRICS"):
        if not isinstance(globals()[flag], bool):
            problems.append(f"{flag} must be a boolean")
    if not isinstance(APPROVED_TEST_CALLS_REMAINING, int) or APPROVED_TEST_CALLS_REMAINING < 0:
        problems.append("APPROVED_TEST_CALLS_REMAINING must be a non-negative integer")
    for tz in (PROCESSING_TIMEZONE, SCHEDULE_TIMEZONE):
        if not isinstance(tz, str) or not tz.strip():
            problems.append(f"timezone setting is empty: {tz!r}")

    if problems:
        raise RuntimeError("JobLens configuration failed safe-start validation: " + "; ".join(problems))


# ---------------------------------------------------------------------------
# Table-name resolution with guardrails
# ---------------------------------------------------------------------------

def _validate_identifier(name: str, what: str) -> str:
    """Accept only plain lowercase SQL identifiers; reject everything else.

    Blocks quoting, dotted paths, whitespace, SQL injection payloads, and
    uppercase variants before they can reach a query string.
    """
    if not isinstance(name, str) or not _IDENTIFIER_RE.match(name):
        raise ValueError(f"Unsafe {what} identifier rejected: {name!r}")
    return name


def resolve_table_name(layer: str, table: str, catalog: str | None = None) -> str:
    """Resolve a logical (layer, table) pair to a fully qualified table name.

    Rules enforced here, in order:
      1. layer and table must be safe lowercase identifiers (no arbitrary SQL).
      2. layer must be one of the allowed logical layers of THIS project.
      3. If a catalog override is given, it must equal CATALOG_NAME —
         cross-project writes are impossible by construction.
      4. In test mode, the result is ALWAYS joblens.test.<layer>_<table> —
         test writes can never target production schemas.
      5. In production mode, the result is joblens.<layer>.<table>.

    Examples (test mode):
      resolve_table_name("bronze", "adzuna_jobs")    -> joblens.test.bronze_adzuna_jobs
      resolve_table_name("silver", "job_postings")   -> joblens.test.silver_job_postings
      resolve_table_name("gold", "job_explorer")     -> joblens.test.gold_job_explorer
    """
    layer = _validate_identifier(layer, "layer")
    table = _validate_identifier(table, "table")

    if layer not in ALLOWED_LAYERS:
        raise ValueError(f"Unknown logical layer {layer!r}; allowed: {sorted(ALLOWED_LAYERS)}")

    effective_catalog = CATALOG_NAME if catalog is None else _validate_identifier(catalog, "catalog")
    if catalog is not None and catalog != CATALOG_NAME:
        raise ValueError(f"Cross-project write rejected: catalog {catalog!r} != {CATALOG_NAME!r}")

    if ENVIRONMENT == "test":
        # Test isolation: layer prefix keeps origin visible inside one schema.
        return f"{effective_catalog}.test.{layer}_{table}"

    return f"{effective_catalog}.{layer}.{table}"


validate_settings()  # fail immediately on import if configuration is broken

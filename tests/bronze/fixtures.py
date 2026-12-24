"""JobLens Phase 4 deterministic test fixtures (test-only, synthetic).

Everything here is SYNTHETIC: no real job advertisement content, no real
company names, no credentials, no network. Posting ids are namespaced per test
area (1xx..8xx ranges) so posting_keys (source:country:id) never collide across
tests - the latest_payload_hash helper and Bronze history are shared tables,
and isolation by id keeps cumulative scenario expectations exact.

seed_mock_infrastructure(tag) inserts the test-only mock source identity rows
(source_config, source_permissions, country_config, api_request_budget) into
joblens.test.metadata_* idempotently (INSERT ... WHERE NOT EXISTS). Budget
identities are per-suite-execution (tag), so a second suite execution never
reuses or resets another execution's counters - no manual test-table reset
(Phase 3 META-suite limitation, fixed here). The production adzuna rows are
never touched.

Budget health rule (evaluate_request_budget is SOURCE-scoped across ALL its
identity rows): every budget row of a source used by later tests must stay
healthy. Unhealthy-by-design budgets (exhausted, unknown-limit, mid-run limit 1)
therefore live on their OWN isolated sources, never on mocksource.
"""

from pyspark.sql import SparkSession

from data_platform.shared import metadata_reader as md


MOCK_SOURCE = "mocksource"
MOCK_MIDRUN = "mocksrc_midrun"     # healthy budget, limit 1 -> exhausted MID-RUN
MOCK_DISABLED = "mocksrc_disabled"  # enabled=false
MOCK_EXHAUSTED = "mocksrc_exhausted"  # limit 1, consumed 1 -> preflight blocked
MOCK_NO_LIMIT = "mocksrc_nolimit"     # request_limit NULL -> preflight blocked
MOCK_NO_BUDGET = "mocksrc_nobudget"    # no budget rows -> preflight blocked

_ALL_SOURCES = (MOCK_SOURCE, MOCK_MIDRUN, MOCK_DISABLED,
                MOCK_EXHAUSTED, MOCK_NO_LIMIT, MOCK_NO_BUDGET)


def _spark():
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _esc(v) -> str:
    return str(v).replace("'", "''")


def _ins(table: str, cols, values_sql: str, exists_where: str):
    """Idempotent insert: skipped entirely when the business key already exists."""
    col_sql = ", ".join(cols)
    _spark().sql(
        f"INSERT INTO {table} ({col_sql}) "
        f"SELECT {values_sql} "
        f"WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE {exists_where})")


# ---------------------------------------------------------------------------
# Per-execution posting-id offset (double-execution isolation)
# ---------------------------------------------------------------------------
# Posting keys (source:country:id) live in SHARED test tables; the suite must
# run twice without any manual reset. Every execution therefore offsets all
# fixture ids into its own id block: offset = (tag % 1_000_000) * 1000. Blocks
# are 1000 wide and the fixture id namespaces (1..12, 101..103, 211..281,
# 301..350, 401..405, 500..810) never overlap inside a block, so no
# posting_key ever collides across executions and BR-01 sees fresh postings
# every time. seed_mock_infrastructure(tag) sets the offset; explicit 'id'
# overrides passed via **over are NOT re-offset (caller responsibility).

_ID_OFFSET = [0]


def set_posting_id_offset(tag) -> int:
    try:
        _ID_OFFSET[0] = (int(tag) % 1_000_000) * 1000
    except (TypeError, ValueError):
        _ID_OFFSET[0] = 0
    return _ID_OFFSET[0]


def posting_id(i) -> str:
    try:
        return str(int(i) + _ID_OFFSET[0])
    except (TypeError, ValueError):
        return str(i)


def posting_key(i, source=MOCK_SOURCE, country="GB") -> str:
    return f"{source}:{country}:{posting_id(i)}"


def id_block_where(i_from, i_to, source=MOCK_SOURCE) -> str:
    """WHERE fragment selecting this execution's Bronze rows by id block."""
    o = _ID_OFFSET[0]
    return (f"source = '{source}' AND "
            f"cast(variant_get(payload, '$.id', 'string') AS int) "
            f"BETWEEN {int(i_from) + o} AND {int(i_to) + o}")


# ---------------------------------------------------------------------------
# Synthetic postings (namespaced ids)
# ---------------------------------------------------------------------------

def posting(i: int, **over) -> dict:
    """One synthetic job posting. Deterministic in i; **over overrides fields."""
    p = {
        "id": posting_id(i),
        "title": "Data Engineer",
        "company": {"display_name": f"Mock Company {i}"},
        "salary_min": 40000 + i * 100,
        "salary_max": 60000 + i * 100,
        "location": {"area": ["London"], "country": "GB"},
        "description": f"Synthetic posting {i} - Phase 4 test fixture, not real content.",
        "created": "2026-12-20T10:00:00Z",
    }
    p.update(over)
    return p


def scenario(postings=None, pages=1, total=None, name="unnamed", **kw) -> dict:
    """Build a MockAdapter scenario dict."""
    sc = {"pages": int(pages), "name": name}
    if postings is not None:
        sc["postings"] = postings
    if total is not None:
        sc["total_available"] = int(total)
    sc.update(kw)
    return sc


# Scenario A / B / C base: ids 1..10 (role data_engineer, cumulative A-E)
def base10():
    return [posting(i) for i in range(1, 11)]


# Scenario D: 7 unchanged + 3 changed (2, 5, 8) + 2 new (11, 12) = 12 incoming
def incremental12():
    changed = {p["id"]: p for p in base10()}
    for i in (2, 5, 8):
        changed[posting_id(i)] = posting(i, title="Senior Data Engineer",
                                        salary_min=45000 + i * 100)
    out = [changed[posting_id(i)] for i in range(1, 11)]
    out.append(posting(11))
    out.append(posting(12))
    return out


# Scenario E reversion (isolated role): ids 101..103, P101 goes A -> B -> A
def reversion_base():
    return [posting(101), posting(102), posting(103)]


def reversion_changed():
    out = reversion_base()
    out[0] = posting(101, title="Lead Data Engineer", salary_min=90000)
    return out


# Scenario G partial coverage: 50 postings, source reports 100
def partial50():
    return [posting(300 + i) for i in range(1, 51)]


# F-matrix: FRESH postings per crash point (point 0 -> ids 401..405,
# point 1 -> 411..415, ... point 7 -> 471..475). Distinct ids per point are
# load-bearing: BR-29's F02..F08 recoveries must classify NEW against a helper
# that has never seen these keys - shared postings would make every recovery
# after the first classify UNCHANGED and persist nothing.
def fmatrix5(point_index: int = 0):
    return [posting(400 + 10 * int(point_index) + i) for i in range(1, 6)]


# ---------------------------------------------------------------------------
# Test-only mock infrastructure seeding (joblens.test only)
# ---------------------------------------------------------------------------

def _seed_source(source_id: str, enabled: bool):
    _ins(
        md.table("metadata", "source_config"),
        ("source_id", "source_name", "source_type", "adapter_name", "base_endpoint",
         "is_enabled", "default_page_size", "maximum_page_size",
         "default_lookback_days", "request_timeout_seconds", "configuration_version",
         "created_at", "updated_at"),
        f"'{source_id}', 'Mock source {source_id} (Phase 4 fixture)', 'REST_API', "
        f"'mock_adapter', 'mock://internal/phase4', {str(enabled).lower()}, "
        f"50, 50, 7, 30, 1, current_timestamp(), current_timestamp()",
        f"source_id = '{source_id}'")


def _seed_permission(source_id: str, permission_type: str):
    pid = f"{source_id}#{permission_type}#v1"
    _ins(
        md.table("metadata", "source_permissions"),
        ("permission_id", "source_id", "permission_type", "permission_status",
         "effective_from", "effective_to", "retention_days", "attribution_required",
         "attribution_text", "attribution_url", "evidence_reference", "permission_version",
         "created_at", "updated_at"),
        f"'{pid}', '{source_id}', '{permission_type}', 'APPROVED', "
        f"timestamp('2026-01-01 00:00:00'), NULL, NULL, false, NULL, NULL, "
        f"'phase4-mock-fixture-no-external-authorization', 1, "
        f"current_timestamp(), current_timestamp()",
        f"permission_id = '{pid}'")


def _seed_budget(source_id: str, identity: str, limit, reserved=0, consumed=0,
                 enabled=True):
    bid = f"{source_id}#{identity}#DAILY"
    limit_sql = "NULL" if limit is None else str(int(limit))
    _ins(
        md.table("metadata", "api_request_budget"),
        ("budget_id", "source_id", "budget_identity", "budget_window",
         "window_start", "window_end", "request_limit", "reserved_requests",
         "consumed_requests", "approved_test_calls_remaining", "is_enabled",
         "created_at", "updated_at"),
        f"'{bid}', '{source_id}', '{identity}', 'DAILY', "
        f"timestamp('2026-01-01 00:00:00'), timestamp('2027-12-31 00:00:00'), "
        f"{limit_sql}, {int(reserved)}, {int(consumed)}, 0, {str(enabled).lower()}, "
        f"current_timestamp(), current_timestamp()",
        f"budget_id = '{bid}'")


def seed_mock_infrastructure(tag: str) -> dict:
    """Idempotently seed all test-only mock rows; returns budget identities.

    tag must be unique per suite execution (timestamp-based) so a second
    execution gets fresh, healthy budget rows instead of inheriting counters.
    """
    set_posting_id_offset(tag)
    for source_id in _ALL_SOURCES:
        enabled = source_id != MOCK_DISABLED
        _seed_source(source_id, enabled)
        _seed_permission(source_id, "API_ACCESS")
        _seed_permission(source_id, "RAW_STORAGE")

    _ins(
        md.table("metadata", "country_config"),
        ("source_id", "country_code", "country_name", "source_country_code",
         "default_currency", "is_enabled", "created_at", "updated_at"),
        f"'{MOCK_SOURCE}', 'GB', 'United Kingdom (mock)', 'gb', 'GBP', true, "
        f"current_timestamp(), current_timestamp()",
        f"source_id = '{MOCK_SOURCE}' AND country_code = 'GB'")

    identities = {
        "main": f"mockmain-{tag}",    # generous: cumulative scenarios
        "f": f"mockf-{tag}",          # F-matrix crashes + recoveries
        "conc": f"mockconc-{tag}",    # concurrent reservation (limit 3, released)
        "replay": f"mockreplay-{tag}",  # direct reserve/release/consume tests
    }
    _seed_budget(MOCK_SOURCE, identities["main"], limit=500)
    _seed_budget(MOCK_SOURCE, identities["f"], limit=100)
    _seed_budget(MOCK_SOURCE, identities["conc"], limit=3)
    _seed_budget(MOCK_SOURCE, identities["replay"], limit=10)
    # Per-execution MID-RUN exhaustion source: a fresh limit-1 budget each
    # execution. An exhausted-by-design row must never live on a SHARED source
    # (evaluate_request_budget is source-scoped: one unhealthy row would block
    # the source for every later execution) - it gets its own source per tag.
    mid_source = f"mocksrc_mid_{tag}"
    _seed_source(mid_source, True)
    _seed_permission(mid_source, "API_ACCESS")
    _seed_permission(mid_source, "RAW_STORAGE")
    _seed_budget(mid_source, "main", limit=1)  # healthy at seed, exhausted mid-run by BR-16
    identities["mid_source"] = mid_source
    _seed_budget(MOCK_DISABLED, "main", limit=50)               # healthy at seed
    _seed_budget(MOCK_EXHAUSTED, "main", limit=1, consumed=1)   # blocked at preflight
    _seed_budget(MOCK_NO_LIMIT, "main", limit=None)             # unknown limit
    # MOCK_NO_BUDGET: deliberately NO budget rows
    # MOCK_MIDRUN: legacy shared source, no longer budgeted (superseded by the
    # per-execution mid_source above; its source_config row is harmless)
    return identities

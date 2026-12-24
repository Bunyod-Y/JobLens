"""JobLens deterministic MockAdapter (Phase 4) - the ONLY adapter in Phase 4.

Simulates the surface of a future AdzunaAdapter with ZERO network access, ZERO
credentials, ZERO external authorization. Fixtures are explicitly test-only
synthetic data: no real job advertisement content is copied; postings are synthetic
dicts with deterministic ids/titles/salaries (see tests/bronze/fixtures.py).

Determinism: identical scenario inputs produce byte-identical responses, which is
what makes recovery/replay tests meaningful at the framework level. IMPORTANT
honesty note (docs/ingestion_recovery.md): a deterministic mock response must NOT
be used to claim a REAL source response could always be reconstructed - the real
guarantee requires durable response staging in the live implementation.

Simulated behaviours (each a scenario key, see fixtures.scenario()): success, empty,
duplicate postings (within page / across pages), changed postings, unknown extra
fields, missing identifiers, null fields, invalid response structure, HTTP 401 /
403 / 429 (+Retry-After) / 500, timeout (status 0), partial pagination (source
total > retrieved). Interrupted execution is injected by the ingestion service at
boundaries F01..F08, not by the adapter.
"""

from data_platform.ingestion.base_adapter import (
    BaseAdapter, PagePlan, SourceRequest, SourceResponse)


class MockAdapter(BaseAdapter):
    """Deterministic, network-free, credential-free source simulator."""

    external = False

    def __init__(self, source_id: str, scenario: dict):
        self.source_id = source_id
        self.scenario = scenario

    def plan_pages(self, country_code: str, role_alias: str, lookback_days: int,
                    page_size: int) -> PagePlan:
        pages = int(self.scenario.get("pages", 1))
        total = self.scenario.get("total_available")
        if total is None:
            total = len(self.scenario.get("postings", []))
        return PagePlan(pages=pages, total_available=total)

    def fetch_page(self, request: SourceRequest, country_code: str,
                    role_alias: str) -> SourceResponse:
        sc = self.scenario
        request_id = request.request_id
        page, page_size = request.page, request.page_size

        # Simulated transport-level failure (status 0 - no HTTP response at all).
        if sc.get("transport_error") == "TIMEOUT":
            return SourceResponse(request_id=request_id, status=0, success=False,
                                  total_available=None, page=page, page_size=page_size,
                                  error_code="TIMEOUT")

        # Simulated HTTP statuses.
        http_status = sc.get("http_status", 200)
        if http_status != 200:
            return SourceResponse(
                request_id=request_id, status=http_status, success=False,
                total_available=None, page=page, page_size=page_size,
                error_code={401: "HTTP_401_UNAUTHORIZED",
                            403: "HTTP_403_FORBIDDEN",
                            429: "HTTP_429_RATE_LIMITED",
                            500: "HTTP_500_SERVER_ERROR"}.get(http_status, f"HTTP_{http_status}"),
                retry_after_seconds=sc.get("retry_after_seconds") if http_status == 429 else None)

        # Simulated invalid response structure (schema validation failure).
        if sc.get("response_structure") == "invalid":
            return SourceResponse(request_id=request_id, status=200, success=False,
                                  total_available=None, page=page, page_size=page_size,
                                  error_code="INVALID_RESPONSE_STRUCTURE")

        postings = sc.get("postings", [])
        total = sc.get("total_available")
        if total is None:
            total = len(postings)

        # Page slicing - deterministic, overlap-free.
        start = (page - 1) * page_size
        records = postings[start:start + page_size]

        return SourceResponse(
            request_id=request_id, status=200, success=True,
            total_available=total, page=page, page_size=page_size,
            records=records,
            coverage=sc.get("coverage_hint"),
            safe_meta={"simulated": True, "scenario": sc.get("name", "unnamed")})

    def validate_response(self, response: SourceResponse) -> tuple:
        ok, reason = super().validate_response(response)
        if ok and response.success:
            for rec in response.records:
                if not isinstance(rec, dict):
                    return False, "record_not_an_object"
        return ok, reason

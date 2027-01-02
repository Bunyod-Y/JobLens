"""JobLens source adapter interface (Phase 4).

A source adapter turns ONE PLANNED, AUDITED, BUDGETED request into a normalized
response. It never decides budgeting, never writes audit rows, never persists -
those are ingestion-service responsibilities. This keeps the future AdzunaAdapter
swappable without touching orchestration logic.

external: subclasses that perform REAL network I/O must set external=True; the
MockAdapter sets external=False, which is why mock execution is permitted while
settings.ALLOW_EXTERNAL_CALLS is False - the safety gates govern EXTERNAL network
effects only, and the mock has none.

The interface deliberately exposes safe operational context (what was asked, what
came back) and NEVER credentials, URLs with query strings, or headers. Adapters are
constructed with an already-authenticated transport handle in the live
implementation; the interface never receives or returns secret material.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field


@dataclass
class SourceRequest:
    """One planned request (page fetch) for a run - BEFORE budgeting/execution."""
    request_id: str          # stable logical request identity (deterministic)
    request_sequence: int    # 1-based position in the run's plan
    page: int
    page_size: int
    lookback_days: int


@dataclass
class SourceResponse:
    """Normalized envelope for ONE request attempt - safe to log and audit."""
    request_id: str
    status: int                    # HTTP-like status; 0 = transport failure (timeout)
    success: bool
    total_available: int | None    # source-reported total count (None if unknown)
    page: int
    page_size: int
    records: list = field(default_factory=list)  # raw source payload objects
    error_code: str | None = None  # SAFE classification only (never raw exceptions)
    retry_after_seconds: int | None = None
    coverage: str | None = None    # FULL/PARTIAL indicator from the response, if any
    safe_meta: dict = field(default_factory=dict)  # allowlisted response metadata


@dataclass
class PagePlan:
    """How many pages this source says exist for the requested search."""
    pages: int                     # planned page count (>= 1)
    total_available: int | None   # source-reported total


class BaseAdapter(ABC):
    """Interface a JobLens source adapter implements."""

    external: bool = True          # override to False only for network-free adapters
    # True when the requests were already sent, counted and stored before the pipeline started.
    replays_stored_answers: bool = False
    source_id: str = ""

    @abstractmethod
    def plan_pages(self, country_code: str, role_alias: str, lookback_days: int,
                    page_size: int) -> PagePlan:
        """Plan the request set for a scope before executing anything."""

    @abstractmethod
    def fetch_page(self, request: SourceRequest, country_code: str,
                    role_alias: str) -> SourceResponse:
        """Execute one page request and return the normalized response."""

    def validate_response(self, response: SourceResponse) -> tuple:
        """Structural validation of a response. Adapters may override to add
        source-specific rules; default checks the envelope only."""
        if not response.success:
            return True, "failure_response_well_formed"
        if not isinstance(response.records, list):
            return False, "records_not_a_list"
        if response.page < 1:
            return False, "invalid_page"
        return True, "valid"

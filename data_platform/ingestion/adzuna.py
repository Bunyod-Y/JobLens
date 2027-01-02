"""Adzuna: the live search of one night, and the adapter that replays its stored answers.

Each page is requested once and its answer is stored before the pipeline reads it. Bronze, a
retry and a recovery then work only with stored answers, so they never contact Adzuna again and
always see the same postings. The ledger (metadata.source_requests) is also the request budget:
a row is written BEFORE its request is sent, so a request with an unknown outcome counts as used.
The limits are the rows of metadata.api_request_budget. A missing or unknown limit blocks.

The live search starts only when production allows external calls and every right that the
pipeline needs is granted. Otherwise a night would fetch postings that it must not keep.
"""
from datetime import datetime, timedelta, timezone
import json
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4

from data_platform.config import settings
from data_platform.ingestion.base_adapter import BaseAdapter, PagePlan, SourceResponse
from data_platform.shared import metadata_reader as md, permissions
from data_platform.shared.permissions import epoch_micros

SOURCE = "adzuna"
ENDPOINT = "https://api.adzuna.com/v1/api/jobs/gb/search/{page}"  # United Kingdom only
PAGE_SIZE = 50  # the maximum of the API
MAX_PAGES = 40
MAX_BYTES = 5_000_000
TIMEOUT_SECONDS = 30
PAUSE_SECONDS = 3  # between two requests, or longer when the limit per minute needs it
# The number of results may move by a few while the pages are read.
MISSING_ALLOWED = 0.02
WINDOWS = {"PER_MINUTE": timedelta(minutes=1), "DAILY": timedelta(days=1),
           "WEEKLY": timedelta(days=7), "MONTHLY": timedelta(days=31)}
RIGHTS = ("API_ACCESS", "RAW_STORAGE", "INTERNAL_TRANSFORMATION", "INTERNAL_ANALYTICS",
          "HISTORICAL_RETENTION")
REFUSED_BY_SOURCE = (401, 403, 429)
COOL_DOWN = timedelta(hours=1)


class FetchRefused(RuntimeError):
    """The live search must not start or continue. No further request was sent."""


class FetchFailed(RuntimeError):
    """Adzuna gave no complete, usable answer. The message never contains a link or a key."""


# ----- one request ----------------------------------------------------------------------

class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):  # the key is in the address: never repeat it elsewhere
        return None


def send(page, role_alias, lookback_days, credentials):
    """(HTTP status, body). Status 0 means that no answer arrived."""
    app_id, app_key = credentials
    query = urlencode({"app_id": app_id, "app_key": app_key, "title_only": role_alias.lower(),
                       "max_days_old": lookback_days, "results_per_page": PAGE_SIZE, "sort_by": "date"})
    request = Request(f"{ENDPOINT.format(page=page)}?{query}",
                      headers={"Accept": "application/json", "User-Agent": "JobLens"})
    try:
        with build_opener(_NoRedirect).open(request, timeout=TIMEOUT_SECONDS) as answer:
            return answer.status, answer.read(MAX_BYTES + 1)
    except HTTPError as failure:
        return failure.code, b""
    except OSError:  # includes URLError and timeouts
        return 0, b""


def parse(status, body, app_key):
    """(reported total, postings) of one answer, or FetchFailed with a safe reason."""
    if status != 200:
        raise FetchFailed(f"HTTP_{status}" if status else "NO_ANSWER")
    if len(body) > MAX_BYTES:
        raise FetchFailed("ANSWER_TOO_LARGE")
    try:
        text = body.decode("utf-8")
        answer = json.loads(text)
        total, postings = answer["count"], answer["results"]
    except (ValueError, KeyError, TypeError):
        raise FetchFailed("INVALID_ANSWER") from None
    if (type(total) is not int or total < 0 or type(postings) is not list
            or len(postings) > PAGE_SIZE or not all(type(item) is dict for item in postings)):
        raise FetchFailed("INVALID_ANSWER")
    if app_key in text:
        raise FetchFailed("ANSWER_CONTAINS_THE_KEY")
    return total, postings


def page_count(total):
    """An empty or huge result is a fault of the search, not a market without vacancies."""
    if total < 1:
        raise FetchFailed("NO_RESULTS")
    pages = -(-total // PAGE_SIZE)
    if pages > MAX_PAGES:
        raise FetchFailed("TOO_MANY_RESULTS")
    return pages


def check_complete(total, pages):
    """Every page before the last is full, and hardly any posting is missing."""
    found = {str(item.get("id")) for page in pages for item in page}
    if any(len(page) != PAGE_SIZE for page in pages[:-1]) or len(found) < total * (1 - MISSING_ALLOWED):
        raise FetchFailed("INCOMPLETE_RESULT")


# ----- ledger and budget ------------------------------------------------------------------

class Ledger:
    """Every live request and its answer. One writer: the admission guard of the nightly job."""

    def __init__(self, spark, clock=None):
        self._spark = spark
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._name = md.table("metadata", "source_requests")

    def _sql(self, text, **args):
        return self._spark.sql(text, args=args).collect()

    def sent(self, period):
        """Requests sent within the last ``period``, whatever became of them."""
        since = epoch_micros(self._clock() - period)
        return self._sql(f"SELECT count(*) AS n FROM {self._name} WHERE source_id = '{SOURCE}' "
                         "AND unix_micros(sent_at) > :since", since=since)[0]["n"]

    def refused_lately(self):
        since = epoch_micros(self._clock() - COOL_DOWN)
        codes = ", ".join(map(str, REFUSED_BY_SOURCE))
        return self._sql(f"SELECT count(*) AS n FROM {self._name} WHERE source_id = '{SOURCE}' "
                         f"AND http_status IN ({codes}) AND unix_micros(sent_at) > :since", since=since)[0]["n"] > 0

    def begin(self, fetch_id, scope_id, logical_date, page):
        request_id = str(uuid4())
        self._sql(f"INSERT INTO {self._name} (request_id, fetch_id, source_id, scope_id, logical_date, page, "
                  f"outcome, sent_at) VALUES (:request, :fetch, '{SOURCE}', :scope, :date, :page, 'SENT', "
                  "timestamp_micros(:at))", request=request_id, fetch=fetch_id, scope=scope_id,
                  date=logical_date, page=page, at=epoch_micros(self._clock()))
        return request_id

    def finish(self, request_id, outcome, http_status, total=None, body=None):
        stored = "" if body is None else ", reported_total = :total, body = :body"
        values = {} if body is None else {"total": total, "body": body}
        self._sql(f"UPDATE {self._name} SET outcome = :outcome, http_status = :status, "
                  f"answered_at = timestamp_micros(:at){stored} WHERE request_id = :request AND outcome = 'SENT'",
                  request=request_id, outcome=outcome, status=http_status,
                  at=epoch_micros(self._clock()), **values)

    def stored(self, scope_id, logical_date):
        """The pages of the newest complete search of this night, or None."""
        rows = self._sql(f"SELECT fetch_id, page, reported_total, body, outcome, unix_micros(sent_at) AS sent_us "
                         f"FROM {self._name} WHERE scope_id = :scope AND logical_date = :date "
                         "ORDER BY sent_us DESC", scope=scope_id, date=logical_date)
        for fetch_id in dict.fromkeys(row["fetch_id"] for row in rows):
            mine = sorted((row for row in rows if row["fetch_id"] == fetch_id and row["outcome"] == "OK"),
                          key=lambda row: row["page"])
            if not mine:
                continue
            total = mine[0]["reported_total"]
            try:
                if [row["page"] for row in mine] != list(range(1, page_count(total) + 1)):
                    continue
                pages = [json.loads(row["body"]) for row in mine]
                check_complete(total, pages)
            except FetchFailed:
                continue
            return pages
        return None


def limits(spark):
    """Window -> limit of the account. Anything missing, disabled or unknown blocks."""
    rows = spark.sql(f"SELECT budget_window, request_limit, is_enabled FROM "
                     f"{md.table('metadata', 'api_request_budget')} WHERE source_id = '{SOURCE}'").collect()
    found = {row["budget_window"]: row["request_limit"] for row in rows}
    if "DAILY" not in found or len(found) != len(rows) or not set(found) <= set(WINDOWS):
        raise FetchRefused("the request limits of the account are not configured")
    if not all(row["is_enabled"] for row in rows):
        raise FetchRefused("the request budget is disabled")
    if not all(type(limit) is int and limit > 0 for limit in found.values()):
        raise FetchRefused("a request limit of the account is unknown")
    return found


def _require_room(ledger, allowed, needed):
    for window, limit in allowed.items():
        # A whole search is spread over more than a minute by the pause between its requests.
        if ledger.sent(WINDOWS[window]) + (1 if window == "PER_MINUTE" else needed) > limit:
            raise FetchRefused(f"the {window} request limit leaves no room for this search")


def require_allowed(spark, ledger):
    """Every condition for contacting Adzuna at all. Returns the request limits."""
    if settings.ENVIRONMENT != "production" or settings.ALLOW_EXTERNAL_CALLS is not True:
        raise FetchRefused("external calls are switched off")
    for name, where in (("source_config", ""), ("country_config", " AND country_code = 'GB'")):
        rows = spark.sql(f"SELECT is_enabled FROM {md.table('metadata', name)} "
                         f"WHERE source_id = '{SOURCE}'{where}").collect()
        if len(rows) != 1 or rows[0]["is_enabled"] is not True:
            raise FetchRefused(f"{name} does not enable this source")
    missing = [right for right in RIGHTS if permissions.evaluate_source_permission(
        SOURCE, right)["decision"] != permissions.GRANTED]
    if missing:
        raise FetchRefused("rights not granted: " + ", ".join(missing))
    if ledger.refused_lately():
        raise FetchRefused("Adzuna refused a request within the last hour")
    return limits(spark)


# ----- the live search --------------------------------------------------------------------

def secrets():
    from databricks.sdk.runtime import dbutils
    return tuple(dbutils.secrets.get(settings.PLANNED_SECRET_SCOPE, key) for key in settings.PLANNED_SECRET_KEYS)


def fetch(spark, scope, logical_date, *, ledger=None, credentials=secrets, sender=send, sleep=time.sleep):
    """Search all pages once, store every answer, and return nothing: read it with ``stored``."""
    ledger = ledger or Ledger(spark)
    allowed = require_allowed(spark, ledger)
    pause = max(PAUSE_SECONDS, 60 / allowed.get("PER_MINUTE", 60))
    keys, fetch_id, results, total, page, pages = credentials(), str(uuid4()), [], None, 1, 1
    _require_room(ledger, allowed, 1)
    while page <= pages:
        if page > 1:
            sleep(pause)
            _require_room(ledger, allowed, pages - page + 1)
        for attempt in (1, 2):
            request_id = ledger.begin(fetch_id, scope.scope_id, logical_date.isoformat(), page)
            status, body = sender(page, scope.role_alias, scope.lookback_days, keys)
            try:
                count, postings = parse(status, body, keys[1])
                break
            except FetchFailed as failure:
                ledger.finish(request_id, "FAILED", status)
                if attempt == 2 or not (status == 0 or status >= 500):
                    raise FetchFailed(f"page {page}: {failure}") from None
            sleep(10 * pause)
            _require_room(ledger, allowed, pages - page + 1)
        ledger.finish(request_id, "OK", status, count, json.dumps(postings, ensure_ascii=False))
        if page == 1:
            total, pages = count, page_count(count)
        results.append(postings)
        page += 1
    check_complete(total, results)


# ----- the pipeline's side ----------------------------------------------------------------

class StoredAnswers(BaseAdapter):
    """Serves the stored answers of one night. No network, no key, no request budget."""

    external = False
    replays_stored_answers = True
    source_id = SOURCE

    def __init__(self, pages):
        self._pages = pages

    def plan_pages(self, country_code, role_alias, lookback_days, page_size):
        # The plan is what was stored. ``fetch`` already compared it with Adzuna's own total.
        return PagePlan(pages=len(self._pages), total_available=sum(map(len, self._pages)))

    def fetch_page(self, request, country_code, role_alias):
        records = self._pages[request.page - 1]
        return SourceResponse(request_id=request.request_id, status=200, success=True,
                              total_available=sum(map(len, self._pages)), page=request.page,
                              page_size=request.page_size, records=records)


def adapter(spark, scope, logical_date, today, **options):
    """The adapter of one night. Searches live only if this night has no complete answers yet."""
    ledger = options.pop("ledger", None) or Ledger(spark)
    pages = ledger.stored(scope.scope_id, logical_date.isoformat())
    if pages is None:
        if logical_date not in (today, today - timedelta(days=1)):
            raise FetchRefused("an old night has no stored answers and cannot be searched again")
        fetch(spark, scope, logical_date, ledger=ledger, **options)
        pages = ledger.stored(scope.scope_id, logical_date.isoformat())
        if pages is None:
            raise FetchFailed("the stored answers cannot be read back")
    return StoredAnswers(pages)

"""Deterministic synthetic postings of one night, for the network-free MockAdapter.

The postings depend only on the logical date. Bronze recovery re-derives a
crashed night from the adapter, so the same date must always give the same
bytes. Change GENERATOR output only together with Scope.generator_version.

A posting is introduced on one night and stays listed for LISTED_DAYS nights. One
posting per introduced day changes on its second night. Consecutive nights
therefore contain new, changed and unchanged postings.
"""
from datetime import timedelta

from data_platform.ingestion.mock_adapter import MockAdapter

LISTED_DAYS = 7
PER_DAY = 3  # 21 postings: two pages at the configured page size
_KINDS = (
    # title, description, salary bounds, work place
    ("Data Engineer", "Build pipelines with SQL, Python and Apache Spark. Hybrid working.",
     (52000, 68000), "London"),
    ("Senior Data Engineer", "Own the warehouse with SQL and AWS. Fully remote.",
     (75000, 95000), "Manchester"),
    ("Office Manager", "Run the front office on site.", None, "Leeds"),  # outside the role
)


def _posting(introduced, index, revised):
    title, description, salary, city = _KINDS[index]
    job_id = f"nightly-{introduced:%Y%m%d}-{index}"
    posting = {
        "id": job_id, "title": title,
        "company": {"display_name": f"Mock Company {introduced:%j}-{index}"},
        "location": {"area": [city], "country": "GB", "city": city, "display_name": city},
        "description": f"Synthetic posting, not a real vacancy. {description}",
        # Before the earliest instant at which this night can start (19:00 UTC the day before).
        "created": f"{introduced - timedelta(days=1):%Y-%m-%d}T09:00:00Z",
        "contract_time": "full_time", "contract_type": "permanent",
        "redirect_url": f"https://example.invalid/job/{job_id}",
    }
    if salary:
        raise_by = 1000 if revised else 0
        posting.update(salary_min=salary[0] + raise_by, salary_max=salary[1] + raise_by,
                       salary_currency="GBP", salary_period="annual", salary_is_predicted=False)
    return posting


def postings(logical_date):
    return [_posting(logical_date - timedelta(days=age), index, revised=index == 0 and age >= 1)
            for age in range(LISTED_DAYS) for index in range(PER_DAY)]


def adapter(scope, logical_date):
    records = postings(logical_date)
    pages = -(-len(records) // scope.page_size)
    return MockAdapter(scope.source_id, {
        "name": f"nightly-{logical_date.isoformat()}", "pages": pages, "postings": records})

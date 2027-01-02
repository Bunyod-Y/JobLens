# Adzuna: UK Data Engineer vacancies

State: built and tested offline, and the search itself once live. Nothing is deployed. Production is
closed by four independent locks, see "Opening production".

## How it works

| Step | Rule | Code |
|---|---|---|
| Search | Country `gb`, title contains "data engineer", last 30 days, 50 per page, newest first, at most 40 pages | `data_platform/ingestion/adzuna.py` |
| Ledger | A row in `metadata.source_requests` is written before each request. A request with an unknown outcome counts as used | same |
| Budget | Limits come from `metadata.api_request_budget` and are checked against the ledger over the last minute, day, 7 and 31 days. A missing or unknown limit blocks | same |
| Counting | The stored answers are not charged again in Bronze. The attempt-owned counters in `ingestion/request_budget.py` stay the rule for every other source | `ingestion/ingestion_service.py` |
| Faults | One repeat after a server fault. None after 401, 403 or 429, and no new search for one hour | same |
| Completeness | Every page but the last is full and at most 2% of the reported postings are missing. An empty result is a fault | same |
| Replay | Bronze, retries and recovery read the stored answers. They never contact Adzuna | `StoredAnswers` |
| Role | Dictionary version 2 finds the role name inside longer titles | `config/role_aliases_v2.json` |
| Closed vacancies | A posting that the newest complete search did not return leaves the listings. An incomplete search removes nothing | `gold/gold_service.py` |
| Links | Adzuna's own link, unchanged, only on `https://www.adzuna.co.uk` | `gold/datasets.py` |
| Label | "Adzuna" on every advert, at least 116 x 23 pixels, linked to `https://www.adzuna.co.uk/` | `web/src/app/globals.css`, `publishing/authorization.py` |

If a night fails, the last snapshot expires 30 hours after its publication, so old vacancies do not stay listed.

Adzuna sends a new `adref` and new link parameters with every answer. The payload hash ignores them,
otherwise every posting would count as changed every night. The stored payload and link stay as received.
The link of an unchanged posting is therefore the one of its first night. Check during the rehearsal
that a link of about three weeks still opens.

The scope decides the environment: `adzuna:...` runs only in production, the synthetic scope only in
test. One process never sees both.

## Opening production

Each step needs the project owner's approval. Until all are done, no request is sent.

1. Rights: get Adzuna's answer on storage and history and on the public JSON files. Without
   `HISTORICAL_RETENTION` the search does not start. Without `PUBLIC_JSON_REDISTRIBUTION` nothing is published.
2. Plan and limits: the account page shows them, the API answers do not. A new account has only 25 test
   calls in total, about one night. A full search needs about 20 requests, so about
   600 a month. The owner chooses a plan that allows this. The account is shared with another project of the owner.
3. Secrets: the owner creates the scope `joblens` with the keys `adzuna_app_id` and `adzuna_app_key`.
4. Tables: `data_platform/setup/21_production_adzuna.py` prints the statements; `--apply` runs them.
5. Configuration: one row for every window the plan shows (`PER_MINUTE`, `DAILY`, `WEEKLY`, `MONTHLY`). The
   `DAILY` row is always needed. If the plan has only a monthly limit, set it to our own cap of 60, which
   leaves room for two repeated searches, and insert the plan's limit as a `MONTHLY` row:

   ```sql
   UPDATE joblens.metadata.api_request_budget
   SET request_limit = <limit of the plan, or our own cap>, is_enabled = true, updated_at = current_timestamp()
   WHERE source_id = 'adzuna' AND budget_window = 'DAILY';
   UPDATE joblens.metadata.source_config SET is_enabled = true, updated_at = current_timestamp()
   WHERE source_id = 'adzuna';
   ```

   A granted right is a new version: end the PENDING row with `effective_to`, then insert version 2 as
   `APPROVED` with its evidence. Two active rows of one right deny it. The three publication rights
   need the attribution text `Adzuna` and the address `https://www.adzuna.co.uk/`.
6. Switch: `ALLOW_EXTERNAL_CALLS` of production in `data_platform/config/settings.py`.
7. Deploy the bundle target `production`. Its job `joblens-nightly-adzuna` is paused; run one night by hand first.

## Publication

Still closed, whatever the steps above say: `APPROVED_PUBLIC_SOURCES` is empty, the snapshot contract
blocks `adzuna` in the publisher and in the website, `ALLOW_PUBLICATION` is off, and the private tables
are not public storage. So the publication task of a production night ends with a refusal. How the
website receives the data depends on Adzuna's answer about public JSON files and is decided after it.

Salaries are not shown. Adzuna requires its own label on estimated salaries and a licence for
published vacancy counts and average salaries.

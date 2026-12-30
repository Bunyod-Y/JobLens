# Phase 7 closure record

**Status 2026-12-30: accepted for test-only operation.** This is not approval for real public publication. Public storage, CDN delivery and public metrics stay disabled.

## Accepted candidate

| | |
| --- | --- |
| Commit | `734055a389429ed37aa4647a53ea078b784d9b62` |
| Tree | `4715a7f97c8d401509579f72690c41b2e13fc1c9` |
| Baseline | `9a5459b2811365e95a1fea7b87f67e464ea8cff0` |

This record is the only change made after the accepted commit.

## Scope

* Snapshot publisher: contract v1 JSON export, authorization, staged publication, rollback, revocation and recovery, on local test storage only.
* Jobs page: strict contract v1 reader and revalidation of `current.json` while the page is open.
* One budget of 2,000,000 bytes for the four snapshot files together, enforced on both sides.

Design, interfaces and operating rules: [snapshot_publisher.md](snapshot_publisher.md). Its statements that nothing has run on Databricks were written before the runtime campaign below.

## Accepted evidence

| Evidence | Result |
| --- | --- |
| Publisher regression | 531/531 PASS |
| Frontend regression | 64/64 PASS |
| Independent candidate-oracle comparison | 8/8 PASS |
| Independent publisher and frontend QA | Accepted |
| Databricks runtime, RT-01 to RT-06 | PASS, campaign `60b023dc93174dc9aa2b2b43b1dcdffd` |
| Production mutations, external API calls, public writes | None |

## Required before public publication

1. **Gold readiness for production.** Readiness is tied to test isolation and requires `ALLOW_PUBLICATION` to be off. Production needs a check that proves the same evidence on production tables and does not read that flag.
2. **An approved real source** with all three publication rights and its attribution terms. Gold accepts only synthetic sources today, and contract v1 blocks Adzuna and Remotive.
3. **A production storage and CDN adapter** with conditional writes, consistent readback, cache headers and purge, proven against the real service. Local tests do not prove cloud atomicity.
4. **A durable publication registry and publisher guard.** The Delta tables are proposed only; nothing has been applied.
5. **Operations:** a schedule for `publish` and `enforce()`, alerts on failures and pending purges, and a retention policy for old versions.

## Accepted behavior to review before production

* A snapshot expires 24 hours after publication, so one missed nightly run takes the listings offline.
* The page checks for withdrawals every 5 minutes and keeps the last confirmed listings for at most 5 minutes. One failed scheduled check therefore hides them until the next successful check.

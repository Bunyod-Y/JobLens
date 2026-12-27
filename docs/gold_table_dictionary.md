# Gold table semantics

Canonical types and nullability are in setup scripts 13 and 14. Script 15 is
the isolated test definition. The key inventory and build API are in
[Gold architecture](gold_architecture.md). All seven datasets are rebuilt for
one logical snapshot. No job row represents a cross-source deduplicated vacancy.

| Table | Sources and population | Output rules |
|---|---|---|
| job_explorer | ACTIVE current postings in the approved scope with display evidence | Strict title and company, optional location and work mode, canonical sorted skills, UTC millisecond publication and preserved approved HTTPS link. Assign zero-based IDs after filtering. |
| filter_options | Only displayable cards and effective metadata labels | Index role, country, mode and skill separately. Omit unknown modes and empty groups from the relational rows. Sort unique row IDs ascending and options by label then ID. |
| homepage_metrics | All current analytical keys in scope | Count distinct posting keys and distinct normalized company names after blank and unknown exclusion. This population can exceed the card count. |
| skill_demand | Current analytical keys published during the UTC window | One result per active skill, including unused skills. Count distinct matching keys over distinct eligible keys, including zero-skill keys. Return a fraction, NULL for an empty cohort. |
| market_trends | First Silver state per posting, pinned current publication timestamp and earliest authoritative observation | Assign scope by the first state. Restrict to first states that were ACTIVE in the role. Count each clock separately per UTC date, including complete zero days. |
| salary_statistics | Current analytical publication cohort with valid positive ordered salary bounds, known currency and period | Compute exact interpolated percentiles of distinct postings' range midpoints, grouped by currency, pay period and predicted flag. Unknown prediction classes are excluded and counted separately. Below ten observations all three quantiles are NULL. |
| source_coverage | Pinned request manifests, Bronze checkpoint, run ledger and supplied synthetic plan | Keep incomplete evidence explicit. A verified empty window is COMPLETE with reason verified_empty. Missing proof remains UNKNOWN. Only COMPLETE passes the critical gate. Data coverage refers to the declared retrieval scope, never the entire job market. |
| gold_build_inputs | One row per expected table dependency | Canonical serialized context plus digest, UTC cutoff, exact test table name and Delta version. Includes effective dictionary instant, input table identities, upstream versions and permission decisions. |

## Temporal interpretation

The period is inclusive at the start and exclusive at the end. The cutoff is
the maximum accepted observation instant. The service refuses an arbitrary
historical cutoff behind the current inputs. Skills are pinned current-state
evidence grouped by publication cohort. They are not historical requirements
as known at publication. A missing match is unknown evidence.

First-state attribution is a conservative pilot convention. A posting first
classified out of scope does not enter that role's trends on reclassification.
Silver history has no published_at column. The source publication clock comes
from the pinned current projection, which may contain corrections. It is not
an independently reconstructed historical publication date. Reuse the
original input pins to reproduce a build.

## Card boundary

Only synthetic links on example.invalid (mock and mocksource) and
publisher.example (test_publisher) with simple HTTPS paths and an optional
tracking=approved query are accepted. Path and query bytes are preserved.
Blank optional values become SQL NULL. The eventual serializer must omit
absent optional fields and construct all four facet groups, including empty
ones. No serialization or publication is performed here. Row-ID tie breaks
use the UTF-16 ordering of the browser after millisecond normalization.

## Test-only validation order

1. Confirm separate test privileges and an isolated mock scope. Verify settings,
   migrations 11 and 12 in test, UTC session, input table history access and no
   competing runs. No production access is needed.
2. After authorization provision scripts 15 and 16 in test only. Verify parity with
   13 and 14 and the existing metadata tables. Never run production scripts.
3. Prepare successful synthetic Bronze and Silver runs with all 22 checks,
   matching plans, dictionary context, mock rights and checkpoint evidence.
4. Validate each Gold table, the 13 input records and ten critical checks.
   Confirm a registry status of BUILDING and an internal ready signal only.
5. Test a race during capture, lost context, incomplete coverage, a revoked
   grant beyond ten rows, a failed DQ write, and interruption after each scoped
   MERGE. Recover using the original UUID. Compare full output sets and verify
   a different snapshot is unchanged.
6. Stop on authorization drift, namespace leakage, any unexpected request,
   missing pins, readiness without evidence, or modification of a prior build.
   Preserve the failed run and diagnose it before retrying.

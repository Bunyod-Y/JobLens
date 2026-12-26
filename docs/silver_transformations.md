# Silver Transformations (`data_platform/silver/`)

Stage-by-stage walkthrough of `run_silver_processing`
(`silver_service.py`). Every stage is a pure function of durable state; every
write is a keyed MERGE (see silver_recovery.md).

## Stage flow

1. **Run identity & eligibility.** `initialize_run` is idempotent: same
   `run_id` + RUNNING row = crashed-run recovery; terminal row = replay
   (recorded outcome returned, no work). Dictionary eligibility resolves the
   latest COMMON dictionary_version of role_aliases x skill_dictionary and
   refuses to transform on divergence.
2. **New-event selection.** Bronze runs observed after the Silver checkpoint
   watermark (minus a small overlap window for late arrivals) define
   affected posting_keys.
3. **Parse** (`parser.py`): explicit typed extraction from the Bronze VARIANT
   payload - `variant_get` + `try_cast`, wrong-typed/absent fields become
   NULL (tolerance policy: never crash on malformed payloads).
   `posting_key` is derived at read time (`source:country:source_job_id`).
   Salary fields are shape-contracted here: a non-conforming currency
   (not `^[A-Z]{3}$`), period (not an established unit) or negative bound
   becomes NULL - the posting is retained and flagged, never rejected.
4. **Standardize** (`standardization.py`): whitespace collapse; normalized
   lowercase forms for matching/hashing; work_mode from title+description
   with precedence hybrid > remote > onsite > unknown; seniority from the
   title ONLY (principal > lead > senior > junior > mid > intern; missing ->
   `unknown`, NEVER `mid`); location from explicit fields only.
5. **Classify roles** (`role_classifier.py`): metadata-driven EXACT alias
   match against `joblens.metadata.role_aliases` (broadcast-joined
   dictionary); unmatched -> `role_id` NULL + `record_status = OUT_OF_SCOPE`
   (valid data, kept in Silver, excluded from Gold).
6. **Validate salaries** (`salary_parser.py`): three-valued
   `salary_is_valid` (NULL = no evidence, false = evidence not valid,
   true = valid), `coalesce(..., false)` so partial evidence never reads as
   unknown; `salary_midpoint` only for valid salaries; `has_invalid_salary`
   drives the `INVALID_SALARY` quality flag on a retained posting.
7. **Skills** (`skill_extractor.py`): versioned word-bounded alias match
   against `joblens.metadata.skill_dictionary`; aliases of one skill
   aggregate; evidence kept in `matched_aliases`.
8. **Quarantine derivation** (`quarantine/rejection_handler.py`): six-reason
   taxonomy, one quarantine row per (run_id, payload_hash); valid keys are
   preserved so rejections reconcile with the current table.
9. **SCD2** (`scd_type2.py` + `silver_writer.py`): business-hash versions,
   idempotent keyed MERGEs into `silver_job_postings_history` /
   `silver_job_postings` (see scd_type2.md).
10. **DQ + finalize** (`quality/silver_checks.py`): 14 contract checks from
    durable state; critical failures BLOCK the checkpoint; checkpoint
    advances only on a clean run with new events.

## Design invariants

* No hardcoded taxonomies: roles and skills come from versioned metadata.
* Never guess: unknown stays unknown (seniority, work_mode, salary, currency).
* Salary problems are flags, never rejections; quarantine is for structural
  failures (missing id/title, unparseable payload, invalid key).
* Posting never altered for salary problems, but salary columns are
  shape-contracted (non-conforming tokens -> NULL at extraction).
* Dictionary divergence blocks transformation rather than silently mixing
  versions.

## Spark execution-plan analysis (as-built, Phase 5)

Verified with `EXPLAIN` against the test-layer tables on serverless
compute (Photon). Plans were inspected on fixture-scale data (hundreds of
rows); shapes are Spark's planner output, not a large-scale benchmark.

1. **VARIANT extraction (parser).** The `variant_get` projection is fully
   Photon-supported (`PhotonScan -> PhotonProject`, no Exchange: the plan
   is narrow). `variant_get` fields compile to positional struct access
   (`request_context#...0`, `payload#...0`), so extraction is columnar and
   cheap. The `(source = 'mocksource', ingested_at > ...)` predicate appears
   as DataFilters/DictionaryFilters on the Delta scan - file-level pruning
   happens before rows are read.
2. **SCD2 window (scd_type2).** `PhotonWindow` over `PhotonSort` with a
   single `PhotonShuffleExchangeSink hashpartitioning(posting_key, 1024)`
   (ENSURE_REQUIREMENTS). `row_number()` and `lag()` share one window
   operator. There is no manual repartition in the code; the one shuffle is
   the planner-required distribution for partitioned windows, and it keys
   all versions of a posting to one task - the precondition for correct
   numbering.
3. **Broadcast dictionary matching (skill_extractor).** The
   `/*+ BROADCAST(a) */` CROSS JOIN plans as
   `PhotonBroadcastNestedLoopJoin Inner, BuildRight`: the dictionary side
   shuffles to a single partition (`EXECUTOR_BROADCAST`) and joins without
   any shuffle of the postings side. The `rlike` alias patterns evaluate
   inside the nested-loop join; matching then aggregates via
   `PhotonGroupingAgg` (distinct aliases per (posting_key, skill_id)). A
   nested-loop join is the correct shape for non-equi predicates, and its
   cost is postings x aliases - fine at dictionary scale (tens of aliases),
   but it would dominate at large alias counts; keep aliases bounded or
   pre-filter candidates by skill if the dictionary grows.
4. **Delta MERGEs (silver_writer).** `EXPLAIN` shows
   `Execute MergeIntoCommandEdge` with the keyed match predicate
   ((posting_key, version_number) for history; posting_key for current)
   and the full update/insert action lists. Delta MERGE commands do not
   expose their inner physical plan in EXPLAIN (the current-table MERGE
   explains to the bare command node), so per-MERGE join strategy must be
   read from executed jobs, not the explain. Keyed match conditions keep
   the MERGE idempotent and let Delta data-skipping bound the touched
   files.
5. **Operator note - SQL string escaping.** Both whitespace-collapse
   regexes (`standardization.py`, `skill_extractor.py`) must carry a
   double backslash in the SQL text (`'\\s+'`). Spark SQL string literals
   drop the backslash of an unknown `\s` escape, silently turning the
   pattern into `s+` - which replaces every lowercase 's' with a space and
   corrupts matching text. This bit Phase 5 twice; the fix is documented
   in code comments.

Measured wall-clock (serverless, fixture scale): the full SL-01..24
transformations suite - 24 tests including multiple Bronze ingestions and
complete Silver runs - runs in roughly 14 minutes end to end.
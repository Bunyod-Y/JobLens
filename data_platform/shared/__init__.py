"""JobLens shared helpers.

Reusable, notebook-independent Python modules live here so business logic
stays testable and separate from thin Databricks entry points. Planned
members for later phases:

- canonical_json: deterministic JSON canonicalization + SHA-256 payload hashing
- run_context: logical run_id creation and propagation
- logging_setup: structured, safe (secret-free) run logging

Kept empty in Phase 2 on purpose: build a small working implementation
before introducing additional abstraction.
"""

-- 01_create_catalog.sql
-- JobLens infrastructure DDL. Executed 2026-12-24 by the project owner.
-- Idempotent: safe to rerun. Managed storage only (Free Edition, no custom storage locations).

CREATE CATALOG IF NOT EXISTS joblens
COMMENT 'JobLens is an independent data engineering platform for job discovery, employment data processing and authorized labor-market analytics.';

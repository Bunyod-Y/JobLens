-- 01_create_catalog.sql
-- JobLens infrastructure DDL. Executed 2026-12-24 by bunyodyokubov3102@gmail.com.
-- Idempotent: safe to rerun. Managed storage only (Free Edition, no custom storage locations).

CREATE CATALOG IF NOT EXISTS joblens
COMMENT 'JobLens is an independent data engineering platform for job discovery, employment data processing and authorized labor-market analytics.';

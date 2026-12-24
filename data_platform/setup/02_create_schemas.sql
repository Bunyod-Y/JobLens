-- 02_create_schemas.sql
-- JobLens project schemas. Executed 2026-12-24 by bunyodyokubov3102@gmail.com.
-- Idempotent: safe to rerun. System-generated schemas (default, information_schema) are preserved and not recreated here.

CREATE SCHEMA IF NOT EXISTS joblens.bronze
COMMENT 'Raw source-level ingestion records, flexible source payloads and ingestion lineage.';

CREATE SCHEMA IF NOT EXISTS joblens.silver
COMMENT 'Validated, standardized, deduplicated and historically tracked business entities.';

CREATE SCHEMA IF NOT EXISTS joblens.gold
COMMENT 'Snapshot-specific serving datasets and authorized business aggregations.';

CREATE SCHEMA IF NOT EXISTS joblens.metadata
COMMENT 'Pipeline configuration, orchestration state, source permissions, request accounting, processing versions and operational lineage.';

CREATE SCHEMA IF NOT EXISTS joblens.quarantine
COMMENT 'Rejected records, validation failures and controlled reprocessing information.';

CREATE SCHEMA IF NOT EXISTS joblens.test
COMMENT 'Isolated fixtures, integration tests, transformation validation and failure simulations.';

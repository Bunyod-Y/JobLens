-- Provisioning definition only. Generate test twins with the repository's
-- prefix substitution convention. Never run canonical statements in mock mode.
CREATE TABLE IF NOT EXISTS joblens.gold.job_explorer (
  snapshot_id STRING NOT NULL,
  row_id BIGINT NOT NULL,
  posting_key STRING NOT NULL,
  title STRING NOT NULL,
  company STRING NOT NULL,
  location STRING,
  country STRING NOT NULL,
  role_id STRING NOT NULL,
  mode STRING,
  published_at TIMESTAMP NOT NULL,
  skill_ids ARRAY<STRING> NOT NULL,
  source STRING NOT NULL,
  source_url STRING NOT NULL
) USING DELTA;

CREATE TABLE IF NOT EXISTS joblens.gold.filter_options (
  snapshot_id STRING NOT NULL,
  facet STRING NOT NULL,
  value STRING NOT NULL,
  label STRING NOT NULL,
  sort_order INT NOT NULL,
  translation_key STRING,
  row_ids ARRAY<BIGINT> NOT NULL
) USING DELTA;

CREATE TABLE IF NOT EXISTS joblens.gold.homepage_metrics (
  snapshot_id STRING NOT NULL,
  scope_id STRING NOT NULL,
  country_code STRING NOT NULL,
  role_id STRING NOT NULL,
  posting_count BIGINT NOT NULL,
  company_count BIGINT NOT NULL
) USING DELTA;

CREATE TABLE IF NOT EXISTS joblens.gold.skill_demand (
  snapshot_id STRING NOT NULL,
  period_start DATE NOT NULL,
  period_end DATE NOT NULL,
  country_code STRING NOT NULL,
  role_id STRING NOT NULL,
  skill_id STRING NOT NULL,
  posting_count_with_skill BIGINT NOT NULL,
  eligible_posting_count BIGINT NOT NULL,
  demand_ratio DECIMAL(12,8),
  dictionary_version INT NOT NULL
) USING DELTA;

CREATE TABLE IF NOT EXISTS joblens.gold.market_trends (
  snapshot_id STRING NOT NULL,
  metric_date DATE NOT NULL,
  country_code STRING NOT NULL,
  role_id STRING NOT NULL,
  published_posting_count BIGINT,
  first_observed_posting_count BIGINT,
  coverage_complete BOOLEAN NOT NULL
) USING DELTA;

CREATE TABLE IF NOT EXISTS joblens.gold.salary_statistics (
  snapshot_id STRING NOT NULL,
  period_start DATE NOT NULL,
  period_end DATE NOT NULL,
  country_code STRING NOT NULL,
  role_id STRING NOT NULL,
  salary_currency STRING NOT NULL,
  salary_period STRING NOT NULL,
  salary_is_predicted BOOLEAN NOT NULL,
  valid_observation_count BIGINT NOT NULL,
  salary_p25 DECIMAL(18,2),
  salary_median DECIMAL(18,2),
  salary_p75 DECIMAL(18,2),
  is_suppressed BOOLEAN NOT NULL
) USING DELTA;

CREATE TABLE IF NOT EXISTS joblens.gold.source_coverage (
  snapshot_id STRING NOT NULL,
  source_id STRING NOT NULL,
  scope_id STRING NOT NULL,
  country_code STRING NOT NULL,
  role_id STRING NOT NULL,
  bronze_run_id STRING NOT NULL,
  silver_run_id STRING NOT NULL,
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  last_complete_at TIMESTAMP,
  planned_pages INT,
  completed_pages INT,
  source_reported_total BIGINT,
  retrieved_records BIGINT,
  coverage_status STRING NOT NULL,
  coverage_complete BOOLEAN NOT NULL,
  reason_code STRING
) USING DELTA;

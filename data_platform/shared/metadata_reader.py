"""JobLens reusable metadata access layer - RUNTIME PIPELINE EXECUTION (mode B).

Reads and writes flow through config.settings.resolve_table_name(): in the current
default ENVIRONMENT='test' every target resolves to joblens.test.metadata_<table>,
so runtime code can never address production metadata by accident. There is NO escape
hatch in this module - provisioning (mode A) lives in setup/05_seed_metadata.py.

Design rules:
  * Thin functions over Spark SQL on the resolved table - no ORM, no caching layer.
  * All lookups are bounded (LIMIT) - configuration tables are small by contract.
  * Business-critical ambiguity FAILS SAFELY: missing configuration raises
    MetadataConfigurationError; duplicates raise MetadataDuplicateError.
  * Writers are minimal, append-style and idempotent by key, for Phase 4+ tasks.

Typical use (a pipeline task):
    from data_platform.shared import metadata_reader as md
    cfg = md.get_source_config('adzuna')
    allowed, reasons = is_ingestion_allowed('adzuna')  # permissions.py
"""

import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession


def _bootstrap_settings():
    """Load config/settings.py without requiring a package install (repo layout)."""
    import importlib.util
    from pathlib import Path

    settings_path = Path(__file__).resolve().parent.parent / "config" / "settings.py"
    spec = importlib.util.spec_from_file_location("jl_settings", settings_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)  # runs fail-closed validate_settings()
    return module


_settings = _bootstrap_settings()


class MetadataConfigurationError(Exception):
    """Missing or unusable configuration - business-critical, fails safely."""


class MetadataDuplicateError(MetadataConfigurationError):
    """More than one row for a key that must be unique - ambiguity is an error."""


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def table(layer: str, name: str) -> str:
    """Resolve a metadata table via the environment-aware resolver (test-safe)."""
    return _settings.resolve_table_name(layer, name)


def _single_row(df: DataFrame, what: str):
    """Enforce exactly-one-or-error on a bounded lookup."""
    rows = df.limit(2).collect()
    if len(rows) == 0:
        raise MetadataConfigurationError(f"Missing configuration: {what}")
    if len(rows) > 1:
        raise MetadataDuplicateError(f"Duplicate configuration for {what} - refusing to guess")
    return rows[0]


# ---------------------------------------------------------------------------
# Configuration readers (bounded lookups)
# ---------------------------------------------------------------------------

def get_source_config(source_id: str):
    """Exactly one row from source_config. Missing -> error; duplicate -> error."""
    df = _spark().sql(
        f"SELECT * FROM {table('metadata', 'source_config')} "
        f"WHERE source_id = '{_esc(source_id)}' LIMIT 2"
    )
    return _single_row(df, f"source_config for {source_id!r}")


def get_country_config(source_id: str, country_code: str):
    df = _spark().sql(
        f"SELECT * FROM {table('metadata', 'country_config')} "
        f"WHERE source_id = '{_esc(source_id)}' "
        f"AND country_code = '{_esc(country_code)}' LIMIT 2"
    )
    return _single_row(df, f"country_config for {source_id}/{country_code}")


def get_active_role_aliases(dictionary_version: int = None):
    """Enabled, currently effective role aliases (bounded by dictionary size).

    Pass dictionary_version=None for the latest version - resolved via MAX().
    Returns a list of Rows (small, bounded by design of the dictionary).
    """
    t = table("metadata", "role_aliases")
    if dictionary_version is None:
        dictionary_version = _spark().sql(
            f"SELECT MAX(dictionary_version) AS v FROM {t}"
        ).first()["v"]
        if dictionary_version is None:
            raise MetadataConfigurationError("role_aliases dictionary is empty")
    return _spark().sql(
        f"SELECT * FROM {t} WHERE dictionary_version = {int(dictionary_version)} "
        f"AND is_enabled = true "
        f"AND effective_from <= current_timestamp() "
        f"AND (effective_to IS NULL OR effective_to > current_timestamp())"
    ).collect()


def get_active_skill_dictionary(dictionary_version: int = None):
    """Enabled, currently effective skill aliases (bounded by dictionary size)."""
    t = table("metadata", "skill_dictionary")
    if dictionary_version is None:
        dictionary_version = _spark().sql(
            f"SELECT MAX(dictionary_version) AS v FROM {t}"
        ).first()["v"]
        if dictionary_version is None:
            raise MetadataConfigurationError("skill_dictionary is empty")
    return _spark().sql(
        f"SELECT * FROM {t} WHERE dictionary_version = {int(dictionary_version)} "
        f"AND is_enabled = true "
        f"AND effective_from <= current_timestamp() "
        f"AND (effective_to IS NULL OR effective_to > current_timestamp())"
    ).collect()


def get_request_budget(source_id: str):
    """All budget rows for a source (one per identity+window). Missing -> error;
    call sites decide per window (permissions.evaluate_request_budget)."""
    df = _spark().sql(
        f"SELECT * FROM {table('metadata', 'api_request_budget')} "
        f"WHERE source_id = '{_esc(source_id)}' LIMIT 10"
    )
    rows = df.collect()
    if not rows:
        raise MetadataConfigurationError(
            f"No budget record for source {source_id!r} - unknown budget blocks requests"
        )
    return rows


def get_checkpoint(source_id: str, country_code: str, role_id: str):
    """Checkpoint for a scope, or None. A missing checkpoint is a VALID state
    (first run / full reprocess); it is not an error by itself."""
    df = _spark().sql(
        f"SELECT * FROM {table('metadata', 'checkpoints')} "
        f"WHERE source_id = '{_esc(source_id)}' "
        f"AND country_code = '{_esc(country_code)}' "
        f"AND role_id = '{_esc(role_id)}' LIMIT 2"
    )
    rows = df.collect()
    if len(rows) > 1:
        raise MetadataDuplicateError(
            f"Duplicate checkpoints for {source_id}/{country_code}/{role_id}"
        )
    return rows[0] if rows else None


def get_pipeline_run(run_id: str):
    df = _spark().sql(
        f"SELECT * FROM {table('metadata', 'pipeline_runs')} "
        f"WHERE run_id = '{_esc(run_id)}' LIMIT 2"
    )
    return _single_row(df, f"pipeline_run {run_id!r}")


# ---------------------------------------------------------------------------
# Runtime writers (resolver-gated; in test mode they CANNOT leave joblens.test)
# ---------------------------------------------------------------------------

def start_pipeline_run(pipeline_name: str, run_mode: str, source_id: str,
                        country_code: str, role_id: str, run_id: str = None) -> str:
    """Register a logical run (CREATED). Retries reuse run_id -> single row."""
    run_id = run_id or str(uuid.uuid4())
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    env = _settings.ENVIRONMENT
    scope_id = f"{source_id}:{country_code}:{role_id}"
    df = _spark().createDataFrame(
        [(run_id, pipeline_name, env, run_mode, source_id, country_code, role_id,
          scope_id, "CREATED", now, None, None, None, None, None, None, None,
          None, None, None, None, None, now, now)],
        schema="run_id STRING, pipeline_name STRING, environment STRING, run_mode STRING, "
               "source_id STRING, country_code STRING, role_id STRING, scope_id STRING, "
               "status STRING, started_at TIMESTAMP, completed_at TIMESTAMP, duration_ms BIGINT, "
               "requests_attempted INT, records_received INT, records_inserted INT, "
               "records_updated INT, records_unchanged INT, records_quarantined INT, "
               "snapshot_id STRING, transformation_version INT, dictionary_version INT, "
               "error_code STRING, created_at TIMESTAMP, updated_at TIMESTAMP",
    )
    # Idempotent by run_id: retry of the same logical run must not duplicate the row.
    df.createOrReplaceTempView("jl_new_run")
    t = table("metadata", "pipeline_runs")
    _spark().sql(
        f"MERGE INTO {t} AS tgt USING jl_new_run AS src ON tgt.run_id = src.run_id "
        f"WHEN NOT MATCHED THEN INSERT *"
    )
    return run_id


def record_query_attempt(request_id: str, run_id: str, source_id: str,
                         request_sequence: int, attempt_number: int,
                         request_status: str, request_started_at: datetime,
                         scope_id: str = None, retry_of_request_id: str = None,
                         request_params: dict = None, request_completed_at: datetime = None,
                         http_status: int = None, records_received: int = None,
                         duration_ms: int = None, error_code: str = None,
                         retry_after_seconds: int = None) -> None:
    """Append one HTTP attempt row (append-only; retries are new rows)."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    started = _naive(request_started_at)
    completed = _naive(request_completed_at)
    completed_lit = f"timestamp('{completed}')" if completed else "NULL"
    params_json = _to_json(request_params or {})
    df = _spark().sql(
        f"SELECT '{_esc(request_id)}' AS request_id, '{_esc(run_id)}' AS run_id, "
        f"'{_esc(source_id)}' AS source_id, {_lit(scope_id)} AS scope_id, "
        f"{int(request_sequence)} AS request_sequence, {int(attempt_number)} AS attempt_number, "
        f"{_lit(retry_of_request_id)} AS retry_of_request_id, "
        f"parse_json('{_esc(params_json)}') AS request_params, "
        f"timestamp('{started}') AS request_started_at, "
        f"{completed_lit} AS request_completed_at, "
        f"{int(http_status) if http_status else 'NULL'} AS http_status, "
        f"'{_esc(request_status)}' AS request_status, "
        f"{int(records_received) if records_received is not None else 'NULL'} AS records_received, "
        f"{int(duration_ms) if duration_ms is not None else 'NULL'} AS duration_ms, "
        f"{_lit(error_code)} AS error_code, "
        f"{int(retry_after_seconds) if retry_after_seconds is not None else 'NULL'} AS retry_after_seconds, "
        f"timestamp('{now}') AS created_at"
    )
    df.write.mode("append").saveAsTable(table("metadata", "query_manifests"))


def record_posting_observation(run_id: str, posting_key: str, source_id: str,
                               observed_payload_hash: str, observation_status: str,
                               request_id: str = None) -> None:
    """One observation per (run_id, posting_key); duplicate returns in the same run
    collapse via insert-only MERGE (first writer wins, no duplicates)."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    df = _spark().sql(
        f"SELECT '{_esc(run_id)}' AS run_id, '{_esc(posting_key)}' AS posting_key, "
        f"'{_esc(source_id)}' AS source_id, timestamp('{now}') AS observed_at, "
        f"{_lit(observed_payload_hash)} AS observed_payload_hash, "
        f"'{_esc(observation_status)}' AS observation_status, "
        f"{_lit(request_id)} AS request_id, timestamp('{now}') AS created_at"
    )
    df.createOrReplaceTempView("jl_new_obs")
    t = table("metadata", "posting_observations")
    _spark().sql(
        f"MERGE INTO {t} AS tgt USING jl_new_obs AS src "
        f"ON tgt.run_id = src.run_id AND tgt.posting_key = src.posting_key "
        f"WHEN NOT MATCHED THEN INSERT *"
    )


def record_data_quality_result(run_id: str, layer: str, table_name: str,
                               check_id: str, check_name: str, severity: str,
                               result_status: str, checked_at: datetime = None,
                               expected_value: str = None, actual_value: str = None,
                               failed_record_count: int = None,
                               error_code: str = None) -> None:
    """Append one DQ check evidence row (no raw records, ever)."""
    checked_at = checked_at or datetime.now(timezone.utc).replace(tzinfo=None)
    quality_result_id = f"{run_id}#{check_id}#{table_name}"
    df = _spark().sql(
        f"SELECT '{_esc(quality_result_id)}' AS quality_result_id, '{_esc(run_id)}' AS run_id, "
        f"'{_esc(layer)}' AS layer, '{_esc(table_name)}' AS table_name, "
        f"'{_esc(check_id)}' AS check_id, '{_esc(check_name)}' AS check_name, "
        f"'{_esc(severity)}' AS severity, {_lit(expected_value)} AS expected_value, "
        f"{_lit(actual_value)} AS actual_value, "
        f"{int(failed_record_count) if failed_record_count is not None else 'NULL'} AS failed_record_count, "
        f"'{_esc(result_status)}' AS result_status, timestamp('{checked_at}') AS checked_at, "
        f"{_lit(error_code)} AS error_code, timestamp('{datetime.now(timezone.utc).replace(tzinfo=None)}') AS created_at"
    )
    df.write.mode("append").saveAsTable(table("metadata", "data_quality_results"))


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _esc(value: str) -> str:
    """Minimal SQL string escaping for internal identifiers and enum values."""
    return str(value).replace("'", "''")


def _naive(dt):
    """Normalize an aware datetime to naive UTC (persisted-timestamp convention)."""
    if dt is None:
        return None
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _lit(value) -> str:
    return "NULL" if value is None else f"'{_esc(value)}'"


def _to_json(obj) -> str:
    import json
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))

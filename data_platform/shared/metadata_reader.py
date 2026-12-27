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


_DICTIONARY_TABLES = ("role_aliases", "skill_dictionary")


def _normalize_reference_time(reference_time) -> datetime:
    """Normalize an explicit UTC reference time for deterministic dictionary reads.

    Aware datetimes are converted to UTC and stripped; naive datetimes follow the
    persisted-timestamp convention and are treated as UTC. None means now UTC.
    ISO-8601 strings are accepted so run configuration can carry an explicit time.
    """
    if reference_time is None:
        return datetime.now(timezone.utc).replace(tzinfo=None)
    if isinstance(reference_time, str):
        text = reference_time.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            reference_time = datetime.fromisoformat(text)
        except ValueError as exc:
            raise MetadataConfigurationError(
                f"invalid dictionary reference_time {reference_time!r}") from exc
    if not isinstance(reference_time, datetime):
        raise MetadataConfigurationError(
            f"invalid dictionary reference_time {reference_time!r}: expected datetime or ISO-8601")
    return _naive(reference_time)


def _utc_text(dt: datetime) -> str:
    return _naive(dt).strftime("%Y-%m-%d %H:%M:%S.%f")


def _epoch_micros(dt: datetime) -> int:
    """Exact UTC epoch microseconds for a naive-UTC datetime (no float math)."""
    utc = _naive(dt)
    delta = utc - datetime(1970, 1, 1)
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def _effective_alias_predicate(reference_time: datetime) -> str:
    """SQL predicate: enabled and active at the explicit UTC reference time.

    Uses a half-open interval [effective_from, effective_to), matching the
    permission evaluator. The instant is an absolute UTC epoch-microsecond
    value, so results never depend on the Spark session clock or timezone.
    """
    ref = f"timestamp_micros({_epoch_micros(reference_time)})"
    return (f"is_enabled = true AND effective_from <= {ref} "
            f"AND (effective_to IS NULL OR effective_to > {ref})")


def _dictionary_version_arg(dictionary_version) -> int:
    if isinstance(dictionary_version, bool):
        raise MetadataConfigurationError("dictionary_version must be a positive integer")
    try:
        value = int(dictionary_version)
    except (TypeError, ValueError) as exc:
        raise MetadataConfigurationError(
            f"dictionary_version must be a positive integer, got {dictionary_version!r}") from exc
    if value <= 0 or (isinstance(dictionary_version, float)
                      and not dictionary_version.is_integer()):
        raise MetadataConfigurationError(
            f"dictionary_version must be a positive integer, got {dictionary_version!r}")
    return value


def _resolve_dictionary_version(dictionary: str, reference_time: datetime,
                                dictionary_version=None) -> int:
    if dictionary not in _DICTIONARY_TABLES:
        raise MetadataConfigurationError(f"unknown dictionary table {dictionary!r}")
    t = table("metadata", dictionary)
    eff = _effective_alias_predicate(reference_time)
    when = _utc_text(reference_time)
    if dictionary_version is not None:
        version = _dictionary_version_arg(dictionary_version)
        present = _spark().sql(
            f"SELECT dictionary_version FROM {t} "
            f"WHERE dictionary_version = {version} AND {eff} LIMIT 1"
        ).first()
        if present is None:
            raise MetadataConfigurationError(
                f"Missing configuration: {dictionary} version {version} "
                f"is not effective at {when} UTC")
        return version
    row = _spark().sql(
        f"SELECT MAX(dictionary_version) AS v FROM {t} WHERE {eff}"
    ).first()
    if row is None or row["v"] is None:
        raise MetadataConfigurationError(
            f"Missing configuration: no enabled {dictionary} dictionary "
            f"version is effective at {when} UTC")
    return int(row["v"])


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


def get_active_role_aliases(dictionary_version: int = None,
                            reference_time: datetime = None):
    """Enabled role aliases effective at an explicit UTC reference time.

    dictionary_version=None resolves the latest version having an enabled row
    effective at reference_time. A pinned version is validated at the same
    reference_time - expired, future or missing versions raise explicitly
    instead of returning an empty dictionary. reference_time=None defaults to
    now UTC; historical replay must pass the original reference time.
    """
    ref = _normalize_reference_time(reference_time)
    version = _resolve_dictionary_version("role_aliases", ref, dictionary_version)
    t = table("metadata", "role_aliases")
    rows = _spark().sql(
        f"SELECT * FROM {t} WHERE dictionary_version = {version} "
        f"AND {_effective_alias_predicate(ref)} "
        f"ORDER BY role_id, alias, match_type, matching_priority"
    ).collect()
    if not rows:
        raise MetadataConfigurationError(
            f"Missing configuration: role_aliases version {version} has no "
            f"enabled aliases effective at {_utc_text(ref)} UTC")
    return rows


def get_active_skill_dictionary(dictionary_version: int = None,
                                reference_time: datetime = None):
    """Enabled skill aliases effective at an explicit UTC reference time."""
    ref = _normalize_reference_time(reference_time)
    version = _resolve_dictionary_version("skill_dictionary", ref, dictionary_version)
    t = table("metadata", "skill_dictionary")
    rows = _spark().sql(
        f"SELECT * FROM {t} WHERE dictionary_version = {version} "
        f"AND {_effective_alias_predicate(ref)} "
        f"ORDER BY skill_id, alias, matching_priority"
    ).collect()
    if not rows:
        raise MetadataConfigurationError(
            f"Missing configuration: skill_dictionary version {version} has no "
            f"enabled aliases effective at {_utc_text(ref)} UTC")
    return rows


def resolve_dictionary_version(dictionary: str, reference_time: datetime = None) -> int:
    """Latest eligible version of role_aliases/skill_dictionary at reference_time."""
    ref = _normalize_reference_time(reference_time)
    return _resolve_dictionary_version(dictionary, ref)


def resolve_common_dictionary_version(reference_time: datetime = None,
                                      dictionary_version: int = None) -> int:
    """Role/skill aligned dictionary version at an explicit UTC reference time.

    Without a pin, returns the highest version that has enabled aliases
    effective at reference_time in BOTH dictionaries. With a pin, validates
    that exact version at the same reference_time in both. Unavailable -> raise.
    """
    ref = _normalize_reference_time(reference_time)
    if dictionary_version is not None:
        version = _dictionary_version_arg(dictionary_version)
        for name in _DICTIONARY_TABLES:
            _resolve_dictionary_version(name, ref, version)
        return version
    eff = _effective_alias_predicate(ref)
    role_t = table("metadata", "role_aliases")
    skill_t = table("metadata", "skill_dictionary")
    row = _spark().sql(
        f"SELECT MAX(v) AS v FROM ("
        f"  SELECT DISTINCT dictionary_version AS v FROM {role_t} WHERE {eff} "
        f"  INTERSECT "
        f"  SELECT DISTINCT dictionary_version AS v FROM {skill_t} WHERE {eff})"
    ).first()
    if row is None or row["v"] is None:
        raise MetadataConfigurationError(
            f"Missing configuration: no common role/skill dictionary version "
            f"is effective at {_utc_text(ref)} UTC")
    return int(row["v"])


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


def get_checkpoint(source_id: str, country_code: str, role_id: str, *,
                   include_watermark_micros: bool = False):
    """Checkpoint for a scope, or None. A missing checkpoint is a VALID state
    (first run / full reprocess). Silver requests an absolute watermark for
    comparisons that must be independent of the Spark client timezone."""
    cols = ("*, unix_micros(last_successful_watermark) AS watermark_micros"
            if include_watermark_micros else "*")
    df = _spark().sql(
        f"SELECT {cols} FROM {table('metadata', 'checkpoints')} "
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
    columns = df.columns
    values = ", ".join(f"src.{name}" for name in columns)
    _spark().sql(
        f"MERGE INTO {t} AS tgt USING jl_new_run AS src ON tgt.run_id = src.run_id "
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({values})"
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
        f"WHEN NOT MATCHED THEN INSERT (run_id, posting_key, source_id, observed_at, "
        f"observed_payload_hash, observation_status, request_id, created_at) VALUES "
        f"(src.run_id, src.posting_key, src.source_id, src.observed_at, "
        f"src.observed_payload_hash, src.observation_status, src.request_id, src.created_at)"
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

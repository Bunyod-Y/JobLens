"""Delta contention and SQL compatibility probes for Phase 9 package A.

Every write goes to tables named after one campaign, ``joblens.test.pub9_<campaign>_*``,
created from reviewed setup script 19. Shared tables are only read. Nothing is dropped,
and no job, service, or public publication is started here.
Procedure: docs/phase_9_runtime_manifest.md
"""
from base64 import b64encode
from contextlib import redirect_stderr
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import io
import logging
from pathlib import Path
import re
import threading
from time import monotonic, sleep
import traceback
from uuid import UUID, uuid4

from data_platform.gold import inputs
from data_platform.gold.inputs import require
from data_platform.publishing import delta_adapters as da
from data_platform.publishing.canonical import sha256_hex
from data_platform.publishing.errors import (
    ObjectExists,
    ObjectNotFound,
    OwnershipLost,
    PreconditionFailed,
    PublisherBusy,
    RegistryConflict,
    StorageError,
)
from data_platform.publishing.guard import TERMINATION_CONFIRMED
from data_platform.publishing.registry import PUBLISHED, VALIDATING, PublicationRecord
from data_platform.publishing.storage import POINTER_CACHE, immutable_cache
from data_platform.shared.sql_utils import split_statements

SETUP = Path(__file__).resolve().parents[2] / "data_platform" / "setup"
REVIEWED = {
    "19_publication_test.sql": "8ecb07a0524af65a220593959762d2b8941693e5fad76dbdc226041402582b6f",
}
# Verified automatically when Package B (monitoring) is integrated alongside Package A.
OPTIONAL_REVIEWED = {
    "20_operational_health_test.sql": "147ed9eb051ad0f55565aef162389ac5371288d9bfb3c2aacf78899ef00444d3",
}
# Six line terminators before which Java's regex "$" still matches (spark RLIKE rule).
TRAILING_LINE_BREAKS = ("\n", "\r", "\r\n", "\u0085", "\u2028", "\u2029")
OWN = ("publication_objects", "publication_registry", "publisher_guard")
AUX = ("barrier", "guard_damage")
EXPECTED_CONSTRAINTS = {
    "publication_objects": ("valid_publication_content", "valid_publication_object"),
    "publication_registry": ("valid_publication_record",),
    "publisher_guard": ("valid_publisher_guard", "valid_publisher_owner"),
}
RACES = (
    "create_object",
    "replace_pointer",
    "delete_vs_replace",
    "create_record",
    "update_revision",
    "acquire_guard",
)
MAX_FILE_BYTES = 2_000_000
SLOW_ROWS = 200_000_000_000  # keeps the interrupted statement busy until it is stopped
WAIT_SECONDS, POLL_SECONDS = 180, 2

_POINTER_KEY = "data/current.json"
_FIXED_TIME = datetime(2026, 12, 31, 12, 0, 0, tzinfo=timezone.utc)


def ready(spark):
    """Refuse to run unless safety switches are closed and session time zone is UTC."""
    inputs.isolated()
    require(spark.conf.get("spark.sql.session.timeZone") == "UTC", "Set the session time zone to UTC")


def reviewed(name):
    """Load a reviewed setup script after verifying its LF-normalized SHA-256."""
    expected = REVIEWED.get(name) or OPTIONAL_REVIEWED.get(name)
    require(expected is not None, f"Unknown setup script: {name}")
    path = SETUP / name
    require(path.is_file(), f"Setup script missing: {name}")
    text = path.read_text(encoding="utf-8").replace("\r\n", "\n")
    digest = sha256(text.encode("utf-8")).hexdigest()
    require(digest == expected, f"Setup script differs from reviewed digest: {name}")
    return split_statements(text)


def script_digest(name):
    """Return the verified LF-normalized SHA-256 of a reviewed setup script."""
    reviewed(name)
    return REVIEWED.get(name) or OPTIONAL_REVIEWED[name]


def available_script_digests():
    """Return verified digests for all required scripts and any integrated optional scripts."""
    digests = {name: script_digest(name) for name in sorted(REVIEWED)}
    for name in sorted(OPTIONAL_REVIEWED):
        if (SETUP / name).is_file():
            digests[name] = script_digest(name)
    return digests


def allocate():
    """Allocate a fresh 32-hex campaign identifier."""
    return uuid4().hex


def name_of(campaign, key):
    """Build a validated campaign-isolated Delta table name inside joblens.test."""
    require(
        isinstance(campaign, str) and re.fullmatch(r"[0-9a-f]{32}", campaign) is not None
        and UUID(campaign).hex == campaign and key in (*OWN, *AUX),
        "Invalid probe table",
    )
    return f"joblens.test.pub9_{campaign}_{key}"


class UnlistedConflict(StorageError):
    """Delta refused a statement with a condition name the adapters do not know."""

    def __init__(self, names):
        self.names = sorted(set(names))
        super().__init__(f"Unlisted Delta conflict condition observed: {self.names}")


def _extract_condition(exc):
    try:
        cond = exc.getCondition()
    except Exception:
        return None
    return cond if type(cond) is str else None


def _quoted_name(exc):
    """The condition name at the start of a message, for the record only. Nothing depends on it."""
    found = re.match(r"\s*(?:\([\w.]+\)\s*)?\[(DELTA_[A-Z_]+(?:\.[A-Z_]+)?)\]", str(exc))
    return found[1] if found else "no name"


class _CampaignTableMixin:
    """Redirect a real Delta adapter to a campaign probe table and record observed conflicts."""

    def __init__(self, spark, campaign, key, clock=None, gate=None, observed=None, unlisted=None):
        self._campaign = campaign
        self._table_key = key
        self._gate = gate
        self._observed = observed if observed is not None else []
        self._unlisted = unlisted if unlisted is not None else []
        self._target_name = name_of(campaign, key)
        # Initialize parent _DeltaTable against campaign table without touching shared tables.
        from data_platform.config import settings
        from data_platform.shared import metadata_reader
        if any(copy.ENVIRONMENT != "test" for copy in (settings, metadata_reader._settings)):
            raise StorageError("the Delta publication tables are for the test environment only")
        self._spark = spark
        self._name = self._target_name
        self._clock = clock or (lambda: _FIXED_TIME)
        try:
            rows = self._query(f"DESCRIBE DETAIL {self._name}")
        except self.unreadable as failure:
            raise StorageError(str(failure)) from None
        if (len(rows) != 1 or rows[0]["format"] != "delta"
                or dict(rows[0]["properties"] or {}).get("delta.isolationLevel") != "Serializable"):
            raise StorageError(f"{self._name} is not a Serializable Delta table")

    def _write(self, text, **args):
        if self._gate is not None:
            gate, self._gate = self._gate, None
            gate()  # both sessions have read; now both write
        try:
            with da._unlogged():
                self._spark.sql(text, args=args).collect()
        except Exception as exc:
            refusal = da._refusal(exc)  # the decision of the adapter itself
            if refusal is not None:
                self._observed.append(refusal if _extract_condition(exc) else f"{refusal} ({_quoted_name(exc)})")
                return False
            cond = _extract_condition(exc)
            if cond is not None:
                self._unlisted.append(cond)
                raise self._failed(StorageError, "unlisted conflict condition", exc) from None
            raise self._failed(StorageError, "write has no known outcome", exc) from None
        return True


class ProbeStorage(_CampaignTableMixin, da.DeltaSnapshotStorage):
    def __init__(self, spark, campaign, clock=None, gate=None, observed=None, unlisted=None):
        super().__init__(spark, campaign, "publication_objects", clock, gate, observed, unlisted)


class ProbeRegistry(_CampaignTableMixin, da.DeltaPublicationRegistry):
    def __init__(self, spark, campaign, clock=None, gate=None, observed=None, unlisted=None):
        super().__init__(spark, campaign, "publication_registry", clock, gate, observed, unlisted)


class ProbeGuard(_CampaignTableMixin, da.DeltaPublisherGuard):
    def __init__(self, spark, campaign, key="publisher_guard", clock=None, gate=None, observed=None, unlisted=None):
        super().__init__(spark, campaign, key, clock, gate, observed, unlisted)


def open_probe_control(spark, campaign, clock=None, gate=None):
    """Open all three adapters bound exclusively to one campaign's probe tables."""
    observed, unlisted = [], []
    return (
        ProbeStorage(spark, campaign, clock, gate, observed, unlisted),
        ProbeRegistry(spark, campaign, clock, gate, observed, unlisted),
        ProbeGuard(spark, campaign, "publisher_guard", clock, gate, observed, unlisted),
        observed,
        unlisted,
    )


# ----- provisioning and preflight ----------------------------------------------------

def _rewrite_ddl(statement, campaign):
    for key in OWN:
        statement = statement.replace(f"joblens.test.metadata_{key} ", f"{name_of(campaign, key)} ")
        statement = statement.replace(f"joblens.test.metadata_{key}\n", f"{name_of(campaign, key)}\n")
    require("joblens.test.metadata_" not in statement, "A statement still names a shared table")
    return statement


def provision(spark, campaign):
    """Create campaign probe tables from reviewed script 19, plus barrier and guard_damage tables."""
    ready(spark)
    statements = reviewed("19_publication_test.sql")
    for statement in statements:
        spark.sql(_rewrite_ddl(statement, campaign)).collect()
    # Isolated guard table strictly for testing missing/duplicate guard rows without resetting the main guard.
    for statement in statements:
        if "joblens.test.metadata_publisher_guard" in statement:
            dmg_stmt = statement.replace(
                "joblens.test.metadata_publisher_guard", name_of(campaign, "guard_damage")
            )
            require("joblens.test.metadata_" not in dmg_stmt, "Damage table still names a shared table")
            spark.sql(dmg_stmt).collect()
    barrier = name_of(campaign, "barrier")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {barrier} (race STRING, worker STRING) USING DELTA").collect()
    return describe(spark, campaign)


def describe(spark, campaign):
    """Verify format, Serializable isolation level, exact constraint names, and initial guard row."""
    found = {}
    for key in OWN:
        detail = spark.sql(f"DESCRIBE DETAIL {name_of(campaign, key)}").collect()[0]
        properties = dict(detail["properties"] or {})
        require(
            detail["format"] == "delta" and properties.get("delta.isolationLevel") == "Serializable",
            f"Not a Serializable Delta table: {key}",
        )
        constraints = tuple(sorted(
            name.split(".")[-1] for name in properties if name.startswith("delta.constraints.")
        ))
        require(constraints == EXPECTED_CONSTRAINTS[key], f"Unexpected constraints on {key}: {constraints}")
        found[key] = {"id": detail["id"], "constraints": list(constraints)}
    guard_rows = spark.sql(
        f"SELECT resource, generation, owner, holder, acquired_at FROM {name_of(campaign, 'publisher_guard')} LIMIT 2"
    ).collect()
    require(
        len(guard_rows) == 1 and guard_rows[0]["resource"] == "publisher"
        and guard_rows[0]["generation"] == 0 and guard_rows[0]["owner"] is None,
        "Campaign publisher_guard did not start free at generation 0",
    )
    return found


def preflight(spark):
    """Read-only checks against shared test tables without modifying anything."""
    ready(spark)
    facts = {}
    for key in ("pipeline_executions", "orchestration_guard", "snapshot_registry"):
        full = inputs.table("metadata", key)
        facts[f"{key}.exists"] = bool(spark.catalog.tableExists(full)) if hasattr(spark, "catalog") else True
    return facts


def shared_reads(spark):
    """Read shared test tables through existing read-only paths; confirms zero writes."""
    ready(spark)
    out = {}
    for key in ("publication_objects", "publication_registry", "publisher_guard"):
        full = inputs.table("metadata", key)
        try:
            rows = spark.sql(f"SELECT COUNT(*) AS n FROM {full}").collect()
            out[key] = {"exists": True, "count": int(rows[0]["n"])}
        except Exception as exc:
            out[key] = {"exists": False, "reason": _extract_condition(exc) or type(exc).__name__}
    return out


# ----- compatibility -----------------------------------------------------------------

def sample_record(snapshot_id, run_id="11111111-1111-4111-8111-111111111111", *, status=VALIDATING,
                  marker="a", published_at="2026-12-31T12:00:00.000Z",
                  expires_at="2027-01-01T18:00:00.000Z"):
    """Build a valid synthetic PublicationRecord with no real evidence or posting content."""
    manifest_path = f"/data/v/{snapshot_id}/manifest.json"
    return PublicationRecord(
        snapshot_id=snapshot_id,
        run_id=run_id,
        channel="test",
        format_id="json-v1",
        schema_version=1,
        status=status,
        published_at=published_at,
        expires_at=expires_at,
        scope={"source_id": "mock", "country_code": "GB", "role_id": "data_engineer"},
        sources=[{"id": "mock", "label": "Synthetic"}],
        gold={"marker": marker, "inventory_sha256": "0" * 64},
        artifacts={manifest_path: {"bytes": 2, "sha256": sha256_hex(b"{}")}},
        manifest_path=manifest_path,
        manifest_sha256=sha256_hex(b"{}"),
        record_count=0,
        total_bytes=2,
        authorizations=[{"phase": "intent", "digest": sha256_hex(marker.encode("utf-8"))}],
        history=[{"from": None, "to": VALIDATING, "at": published_at, "reason": f"probe-{marker}"}],
        created_at=published_at,
        updated_at=published_at,
    )


def _advance(record, to_status, reason, *, at="2026-12-31T12:05:00.000Z"):
    return replace(
        record,
        status=to_status,
        updated_at=at,
        history=[*record.history, {"from": record.status, "to": to_status, "at": at, "reason": reason}],
    )


def _refused(exc_type, action, *args, **kwargs):
    try:
        action(*args, **kwargs)
    except exc_type:
        return True
    return False


def violates(exc):
    """Exact Delta constraint violation check."""
    return (_extract_condition(exc) or "").startswith("DELTA_VIOLATE_CONSTRAINT")


BAD_ROWS = {
    "publication_objects": (
        "object_key = 'data/other.txt'",
        "object_key = 'data/v/x/Jobs.json'",
        "byte_count = 3",
        "content_sha256 = 'x'",
        "version = '1'",
        "content = CAST(NULL AS BINARY)",
    ),
    "publication_registry": (
        "status = 'LIVE'",
        "channel = 'public'",
        "revision = 0",
        "expires_at = published_at",
        "write_token = 'x'",
    ),
    "publisher_guard": (
        "resource = 'gold'",
        "generation = -1",
        "owner = 'a'",
        "holder = 'h'",
        "acquired_at = timestamp_micros(1)",
    ),
}


def check_damaged_guard(spark, campaign):
    """Verify missing and duplicate guard rows raise OwnershipLost on the isolated guard_damage table."""
    table = name_of(campaign, "guard_damage")
    guard = ProbeGuard(spark, campaign, key="guard_damage")
    passed = []

    def check(name, ok):
        require(ok, f"Failed: {name}")
        passed.append(name)

    # Initial valid row
    check("damage guard starts free at generation 0", guard.inspect()["generation"] == 0)

    # Missing row
    spark.sql(f"DELETE FROM {table}").collect()
    check("missing guard row raises OwnershipLost on inspect", _refused(OwnershipLost, guard.inspect))
    check("missing guard row raises OwnershipLost on acquire", _refused(OwnershipLost, guard.acquire, "probe-a"))

    # Two rows
    spark.sql(
        f"INSERT INTO {table} VALUES ('publisher', 0, NULL, NULL, NULL)"
    ).collect()
    spark.sql(
        f"INSERT INTO {table} VALUES ('publisher', 1, NULL, NULL, NULL)"
    ).collect()
    check("duplicate guard rows raise OwnershipLost on inspect", _refused(OwnershipLost, guard.inspect))
    check("duplicate guard rows raise OwnershipLost on acquire", _refused(OwnershipLost, guard.acquire, "probe-a"))
    return passed


def compatibility(spark, campaign, violation=violates):
    """Exercise every statement, constraint, 2,000,000-byte payload, and guard damage path."""
    ready(spark)
    storage, registry, guard, _, _ = open_probe_control(spark, campaign)
    passed = []

    def check(name, ok):
        require(ok, f"Failed: {name}")
        passed.append(name)

    # Guard statements
    state0 = guard.inspect()
    check("guard starts free at generation 0", state0["owner"] is None and state0["generation"] == 0)
    claim = guard.acquire("compat-a")
    check("guard acquire confirmed", claim.generation == 1 and claim.holder == "compat-a")
    guard.check(claim)
    check("guard check accepts owner", True)
    check("guard refuses second acquire", _refused(PublisherBusy, guard.acquire, "compat-b"))
    check("guard check refuses stale claim",
          _refused(OwnershipLost, guard.check, replace(claim, token="0" * 32)))
    check("guard force_release requires confirmation",
          _refused(OwnershipLost, guard.force_release, generation=claim.generation,
                   token=claim.token, holder=claim.holder, confirmation="wrong"))
    guard.release(claim)
    check("guard release frees ownership", guard.inspect()["owner"] is None)
    claim2 = guard.acquire("compat-b")
    guard.force_release(generation=claim2.generation, token=claim2.token,
                        holder=claim2.holder, confirmation=TERMINATION_CONFIRMED)
    check("guard force_release frees exact owner", guard.inspect()["owner"] is None
          and guard.inspect()["generation"] == 2)

    # Storage statements + immutable refusal + deterministic delete-after-replace
    obj_key = f"data/v/compat_{campaign[:8]}/jobs.json"
    v1 = storage.create(obj_key, b'{"a":1}', cache_control=immutable_cache(60))
    check("storage create returns 32-hex version", bool(re.fullmatch(r"[0-9a-f]{32}", v1)))
    check("storage read returns exact bytes", storage.read(obj_key).data == b'{"a":1}')
    check("storage create refuses duplicate key",
          _refused(ObjectExists, storage.create, obj_key, b'{"a":2}', cache_control=immutable_cache(60)))
    check("storage replace refuses immutable version folder",
          _refused(StorageError, storage.replace, obj_key, b'{"a":2}', expected_version=v1,
                   cache_control=immutable_cache(60)))

    pv1 = storage.replace(_POINTER_KEY, b'{"v":1}', expected_version=None, cache_control=POINTER_CACHE)
    check("pointer replace with None fails when key exists",
          _refused(PreconditionFailed, storage.replace, _POINTER_KEY, b'{"v":2}',
                   expected_version=None, cache_control=POINTER_CACHE))
    pv2 = storage.replace(_POINTER_KEY, b'{"v":2}', expected_version=pv1, cache_control=POINTER_CACHE)
    check("pointer replace returns new version", pv2 != pv1 and storage.read(_POINTER_KEY).data == b'{"v":2}')
    check("stale pointer replace fails",
          _refused(PreconditionFailed, storage.replace, _POINTER_KEY, b'{"v":3}',
                   expected_version=pv1, cache_control=POINTER_CACHE))
    check("losing delete after replace reports PreconditionFailed and preserves new object",
          _refused(PreconditionFailed, storage.delete, _POINTER_KEY, expected_version=pv1)
          and storage.read(_POINTER_KEY).version == pv2
          and storage.read(_POINTER_KEY).data == b'{"v":2}')
    storage.delete(_POINTER_KEY, expected_version=pv2)
    check("pointer delete removes object", _refused(ObjectNotFound, storage.read, _POINTER_KEY))
    check("delete of missing object raises ObjectNotFound",
          _refused(ObjectNotFound, storage.delete, _POINTER_KEY, expected_version=pv2))

    # 2,000,000-byte payload round-trip
    big_key = f"data/v/big_{campaign[:8]}/jobs.json"
    big_payload = b"{" + b'"x":"' + b"a" * (MAX_FILE_BYTES - 8) + b'"}'
    require(len(big_payload) == MAX_FILE_BYTES, "Payload must be exactly 2,000,000 bytes")
    bv = storage.create(big_key, big_payload, cache_control=immutable_cache(60))
    got = storage.read(big_key)
    check("2,000,000-byte payload round-trips with exact length and digest",
          len(got.data) == MAX_FILE_BYTES and sha256_hex(got.data) == sha256_hex(big_payload))
    storage.delete(big_key, expected_version=bv)
    check("2,000,000-byte payload deletes cleanly", _refused(ObjectNotFound, storage.read, big_key))

    # Registry statements
    snap_id = f"compat_{campaign[:12]}"
    rec = sample_record(snap_id)
    check("registry get returns None for unknown snapshot", registry.get(snap_id) is None)
    created = registry.create(rec)
    check("registry create assigns revision 1", created.revision == 1 and created.status == VALIDATING)
    check("registry create refuses duplicate snapshot", _refused(RegistryConflict, registry.create, rec))
    updated = registry.update(_advance(created, "VALIDATED", "compat"), expected_revision=1)
    check("registry update increments revision", updated.revision == 2 and updated.status == "VALIDATED")
    # Pass a legally valid transition from `updated` with stale expected_revision=1 so only revision CAS blocks it.
    check("registry update refuses stale revision",
          _refused(RegistryConflict, registry.update,
                   _advance(updated, "FAILED", "stale", at="2026-12-31T12:06:00.000Z"),
                   expected_revision=1))
    check("registry list returns created record",
          [r.snapshot_id for r in registry.list()] == [snap_id])

    # Constraints: every BAD_ROWS update must fail with violation(exc)
    for key, changes in BAD_ROWS.items():
        table = name_of(campaign, key)
        for change in changes:
            try:
                spark.sql(f"UPDATE {table} SET {change}").collect()
            except Exception as exc:
                check(f"{key} rejects {change}", violation(exc))
            else:
                require(False, f"{key} accepted {change}")
    # Object-key constraint: valid keys accepted, all six trailing line breaks rejected by adapter and SQL.
    obj_table = name_of(campaign, "publication_objects")
    ptr_key = "data/current.json"
    ptr_ver = storage.replace(ptr_key, b'{"k":1}', expected_version=None, cache_control=POINTER_CACHE)
    try:
        for valid_key in (ptr_key, obj_key):
            check(f"adapter accepts valid key {valid_key}", bool(da._KEY.fullmatch(valid_key)))
            for term in TRAILING_LINE_BREAKS:
                bad_key = valid_key + term
                label = repr(term)
                check(f"adapter rejects {valid_key} with trailing {label}",
                      not da._KEY.fullmatch(bad_key))
                try:
                    spark.sql(
                        f"UPDATE {obj_table} SET object_key = :bad WHERE object_key = :cur",
                        args={"bad": bad_key, "cur": valid_key},
                    ).collect()
                except Exception as exc:
                    check(f"publication_objects rejects {valid_key} with trailing {label}", violation(exc))
                else:
                    require(False, f"publication_objects accepted {valid_key!r} with trailing {label}")
    finally:
        if storage._version(ptr_key) == ptr_ver:
            storage.delete(ptr_key, expected_version=ptr_ver)
    check("rejected constraint updates changed nothing",
          storage.read(obj_key).data == b'{"a":1}'
          and registry.get(snap_id) == updated
          and guard.inspect()["owner"] is None)

    # Damaged/missing guard rows on isolated guard_damage table
    passed.extend(check_damaged_guard(spark, campaign))
    return passed


# ----- logger hygiene and unknown outcomes ----------------------------------------------

def logger_hygiene(spark, campaign):
    """Statements that fail analysis, from two threads at once, leave no parameter in any log.

    ``control_logged`` says whether PySpark logs the same failure without the adapter. When it
    does not, the check passes but proves little on this runtime.
    """
    ready(spark)
    storage, secret = ProbeStorage(spark, campaign), f"hygiene-{uuid4().hex}"
    text = f"UPDATE {storage._name} SET version = :secret WHERE no_such_column = :secret"
    seen, failures = [], []

    class Listener(logging.Handler):
        def emit(self, item):
            seen.append(f"{item.getMessage()} {item.__dict__}")

    def fail(call):
        try:
            call(text, secret=secret)
        except StorageError as failure:
            failures.append("".join(traceback.format_exception(failure)))

    listener, output = Listener(), io.StringIO()
    loggers = [logging.getLogger(), *da._Silence._loggers()]
    for logger in loggers:
        logger.addHandler(listener)
    try:
        with redirect_stderr(output):
            threads = [threading.Thread(target=fail, args=(call,)) for call in (storage._write, storage._query)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(120)
            quiet = secret not in "".join([*seen, *failures, output.getvalue()])
            try:
                spark.sql(text, args={"secret": secret}).collect()
            except Exception:
                pass
        control = secret in "".join([*seen, output.getvalue()])
    finally:
        for logger in loggers:
            logger.removeHandler(listener)
    require(len(failures) == 2, "Both statements must fail with a storage error")
    require(quiet, "A statement parameter reached a log or a message")
    return {"failed_statements": len(failures), "control_logged": control}


def unknown_outcome(spark, other, campaign, interrupted, pause=sleep, checks=12):
    """Interrupt a running pointer write from outside and watch what becomes of it.

    ``interrupted(action)`` runs the action in the session ``spark``, interrupts it and returns
    its exception (None when it finished first) and whether a running statement was really
    interrupted. A statement that failed on its own proves nothing and fails the probe. Whether
    the statement lands is recorded. In both cases it must count as unknown, and it must not
    change anything written after it.
    """
    ready(spark)
    writer, watcher = ProbeStorage(spark, campaign), ProbeStorage(other, campaign)
    version = watcher._version(_POINTER_KEY)
    version = watcher.replace(_POINTER_KEY, b'{"seed":true}', expected_version=version, cache_control=POINTER_CACHE)
    token, late = uuid4().hex, b'{"late":true}'
    failure, stopped = interrupted(lambda: writer._write(
        f"UPDATE {writer._name} SET content = unbase64(:content), byte_count = :bytes, content_sha256 = :sha, "
        f"version = :token WHERE object_key = :key AND version = :expected "
        f"AND (SELECT COUNT(*) FROM range(0, {SLOW_ROWS})) > 0",
        content=b64encode(late).decode("ascii"), bytes=len(late), sha=sha256_hex(late), token=token,
        key=_POINTER_KEY, expected=version))
    if failure is None:
        return {"interrupted": False, "landed": watcher._version(_POINTER_KEY) == token}
    require(stopped is True, "The statement failed before it was interrupted")
    require(type(failure) is StorageError, f"Not an unknown outcome: {type(failure).__name__}")
    require(not writer._observed, "An interrupted statement was taken for a conflict")
    landed = False
    for _ in range(checks):
        landed = watcher._version(_POINTER_KEY) == token
        if landed:
            break
        pause(5)
    newer = b'{"newer":true}'
    current = watcher.replace(_POINTER_KEY, newer, expected_version=watcher._version(_POINTER_KEY),
                              cache_control=POINTER_CACHE)
    for _ in range(checks):  # a statement that lands now finds its version gone
        pause(5)
        require(watcher._version(_POINTER_KEY) == current, "A late statement changed a newer pointer")
    require(watcher.read(_POINTER_KEY).data == newer, "A late statement changed a newer pointer")
    return {"interrupted": True, "landed": landed, "condition": (writer._unlisted or [None])[-1]}


# ----- contention: strictly one race at a time ---------------------------------------

def _barrier_table(campaign):
    return name_of(campaign, "barrier")


def _active_race(spark, campaign):
    table = _barrier_table(campaign)
    rows = spark.sql(f"SELECT race, worker FROM {table}").collect()
    armed_races = [r["race"] for r in rows if r["worker"] == "__ARMED__"]
    judged_races = {r["race"] for r in rows if r["worker"] == "__JUDGED__"}
    open_races = [r for r in armed_races if r not in judged_races]
    return open_races


def arm(spark, campaign, kind):
    """Prepare one race. Refuses if the guard is held or a previous race is still open."""
    ready(spark)
    require(kind in RACES, f"Unknown race: {kind}")
    open_races = _active_race(spark, campaign)
    require(not open_races, f"Finish open race before arming another: {open_races}")

    storage, registry, guard, _, _ = open_probe_control(spark, campaign)
    gstate = guard.inspect()
    require(gstate["owner"] is None, "The campaign publisher guard is held")

    race = f"{kind}-{uuid4().hex}"
    armed = {"campaign": campaign, "race": race, "kind": kind}

    if kind == "create_object":
        key = f"data/v/race_{race[-12:]}/jobs.json"
        require(_refused(ObjectNotFound, storage.read, key), "Object target already exists")
        armed["object_key"] = key
    elif kind in ("replace_pointer", "delete_vs_replace"):
        data = b'{"seed":true}'
        try:
            existing = storage.read(_POINTER_KEY)
            version = storage.replace(_POINTER_KEY, data, expected_version=existing.version,
                                      cache_control=POINTER_CACHE)
        except ObjectNotFound:
            version = storage.replace(_POINTER_KEY, data, expected_version=None,
                                      cache_control=POINTER_CACHE)
        armed["expected_version"] = version
        armed["object_key"] = _POINTER_KEY
    elif kind == "create_record":
        snap_id = f"race_{race[-12:]}"
        require(registry.get(snap_id) is None, "Registry target already exists")
        armed["snapshot_id"] = snap_id
    elif kind == "update_revision":
        snap_id = f"race_{race[-12:]}"
        require(registry.get(snap_id) is None, "Registry target already exists")
        rec = registry.create(sample_record(snap_id, marker="seed"))
        armed["snapshot_id"] = snap_id
        armed["expected_revision"] = rec.revision
    elif kind == "acquire_guard":
        armed["generation"] = gstate["generation"]

    spark.sql(
        f"INSERT INTO {_barrier_table(campaign)} VALUES (:race, '__ARMED__')",
        args={"race": race},
    ).collect()
    return armed


def _barrier(spark, armed, worker):
    table = _barrier_table(armed["campaign"])
    spark.sql(
        f"INSERT INTO {table} VALUES (:race, :worker)",
        args={"race": armed["race"], "worker": worker},
    ).collect()
    deadline = monotonic() + WAIT_SECONDS
    while monotonic() < deadline:
        here = [
            row["worker"] for row in spark.sql(
                f"SELECT worker FROM {table} WHERE race = :race AND worker IN ('A', 'B')",
                args={"race": armed["race"]},
            ).collect()
        ]
        if sorted(here) == ["A", "B"]:
            return
        require(len(here) < 2, "A worker joined twice")
        sleep(POLL_SECONDS)
    raise RuntimeError("The other session did not arrive")


def _expected_loser_error(kind):
    return {
        "create_object": ObjectExists,
        "replace_pointer": PreconditionFailed,
        "delete_vs_replace": PreconditionFailed,
        "create_record": RegistryConflict,
        "update_revision": RegistryConflict,
        "acquire_guard": PublisherBusy,
    }[kind]


def _check_target_before_start(armed, storage, registry, guard):
    """Refuse to start a race whose target state no longer matches what was armed."""
    kind = armed["kind"]
    if kind == "create_object":
        require(_refused(ObjectNotFound, storage.read, armed["object_key"]),
                "Target object already exists before race start")
    elif kind in ("replace_pointer", "delete_vs_replace"):
        cur = storage.read(armed["object_key"])
        require(cur.version == armed["expected_version"],
                "Target pointer version changed before race start")
    elif kind == "create_record":
        require(registry.get(armed["snapshot_id"]) is None,
                "Target registry record already exists before race start")
    elif kind == "update_revision":
        cur = registry.get(armed["snapshot_id"])
        require(cur is not None and cur.revision == armed["expected_revision"],
                "Target registry revision changed before race start")
    elif kind == "acquire_guard":
        cur = guard.inspect()
        require(cur["owner"] is None and cur["generation"] == armed["generation"],
                "Target guard state changed before race start")


def contend(spark, armed, worker, execution):
    """Run one worker's side of an armed race. Never retries; reports unlisted conflicts."""
    ready(spark)
    require(worker in ("A", "B") and isinstance(execution, str) and execution.strip(),
            "Worker and execution required")
    kind = armed["kind"]
    require(kind in RACES, f"Unknown race: {kind}")

    # Pre-check BEFORE installing the barrier so refused races never touch the barrier or write.
    plain_storage, plain_registry, plain_guard, _, _ = open_probe_control(spark, armed["campaign"])
    _check_target_before_start(armed, plain_storage, plain_registry, plain_guard)

    gate = lambda: _barrier(spark, armed, worker)
    storage, registry, guard, observed, unlisted = open_probe_control(spark, armed["campaign"], gate=gate)
    expected_loser = _expected_loser_error(kind)

    try:
        if kind == "create_object":
            storage.create(armed["object_key"], f'{{"worker":"{worker}"}}'.encode("utf-8"),
                           cache_control=immutable_cache(60))
        elif kind == "replace_pointer":
            storage.replace(armed["object_key"], f'{{"worker":"{worker}"}}'.encode("utf-8"),
                            expected_version=armed["expected_version"], cache_control=POINTER_CACHE)
        elif kind == "delete_vs_replace":
            if worker == "A":
                storage.delete(armed["object_key"], expected_version=armed["expected_version"])
            else:
                storage.replace(armed["object_key"], b'{"worker":"B"}',
                                expected_version=armed["expected_version"], cache_control=POINTER_CACHE)
        elif kind == "create_record":
            registry.create(sample_record(armed["snapshot_id"], marker=worker))
        elif kind == "update_revision":
            cur = registry.get(armed["snapshot_id"])
            registry.update(_advance(cur, "VALIDATED", f"race-{worker}"),
                            expected_revision=armed["expected_revision"])
        elif kind == "acquire_guard":
            guard.acquire(f"race-{worker}")
    except Exception as exc:
        if unlisted:
            # Never swallow an unlisted Delta conflict name: surface it as a finding.
            raise UnlistedConflict(unlisted) from exc
        if not isinstance(exc, expected_loser):
            raise  # outage or unexpected refusal is not a lost race
        return {
            "worker": worker,
            "execution": execution,
            "won": False,
            "error_code": exc.code,
            "error_type": type(exc).__name__,
            "conflicts": list(observed),
            "unlisted_conflicts": list(unlisted),
        }

    return {
        "worker": worker,
        "execution": execution,
        "won": True,
        "error_code": None,
        "error_type": None,
        "conflicts": list(observed),
        "unlisted_conflicts": list(unlisted),
    }


def judge(spark, armed, outcomes):
    """Verify exactly one winner, exactly one effect, and mark the race judged."""
    ready(spark)
    require(
        sorted(o["worker"] for o in outcomes) == ["A", "B"]
        and len({o["execution"] for o in outcomes}) == 2,
        "Two independent executions are required",
    )
    unlisted = sorted({c for o in outcomes for c in o.get("unlisted_conflicts", ())})
    require(not unlisted, f"Unlisted Delta conflict condition(s): {unlisted}")

    winners = [o["worker"] for o in outcomes if o["won"]]
    require(len(winners) == 1, f"Expected one winner, got {winners}")
    winner = winners[0]
    loser = next(o for o in outcomes if not o["won"])

    storage, registry, guard, _, _ = open_probe_control(spark, armed["campaign"])
    kind = armed["kind"]
    detail = None

    if kind == "create_object":
        obj = storage.read(armed["object_key"])
        require(obj.data == f'{{"worker":"{winner}"}}'.encode("utf-8"),
                "Stored object does not match winner")
    elif kind == "replace_pointer":
        obj = storage.read(armed["object_key"])
        require(obj.version != armed["expected_version"]
                and obj.data == f'{{"worker":"{winner}"}}'.encode("utf-8"),
                "Pointer replacement does not match winner")
    elif kind == "delete_vs_replace":
        require(loser["error_type"] == "PreconditionFailed",
                f"Loser must report PreconditionFailed, got {loser['error_type']}")
        if winner == "B":
            obj = storage.read(armed["object_key"])
            require(obj.version != armed["expected_version"] and obj.data == b'{"worker":"B"}',
                    "Losing delete did not leave the new object intact")
            detail = "replace_won_delete_refused"
        else:
            require(_refused(ObjectNotFound, storage.read, armed["object_key"]),
                    "Winning delete did not remove the object")
            detail = "delete_won_replace_refused"
    elif kind == "create_record":
        rec = registry.get(armed["snapshot_id"])
        require(rec is not None and rec.revision == 1 and rec.gold["marker"] == winner,
                "Stored registry record does not match winner")
    elif kind == "update_revision":
        rec = registry.get(armed["snapshot_id"])
        require(rec is not None and rec.revision == armed["expected_revision"] + 1
                and rec.history[-1]["reason"] == f"race-{winner}",
                "Registry update does not match winner")
    elif kind == "acquire_guard":
        state = guard.inspect()
        owner = state["owner"]
        require(
            owner is not None and state["generation"] == armed["generation"] + 1
            and owner["holder"] == f"race-{winner}",
            "Guard does not reflect single acquisition by winner",
        )
        guard.force_release(generation=state["generation"], token=owner["token"],
                            holder=owner["holder"], confirmation=TERMINATION_CONFIRMED)

    spark.sql(
        f"INSERT INTO {_barrier_table(armed['campaign'])} VALUES (:race, '__JUDGED__')",
        args={"race": armed["race"]},
    ).collect()

    return {
        "race": armed["race"],
        "kind": kind,
        "winner": winner,
        "loser_error": loser["error_type"],
        "loser_conflicts": sorted(set(loser.get("conflicts", ()))),
        "unlisted_conflicts": unlisted,
        "detail": detail,
    }

"""Explicit, ordered, resumable runtime campaign driver for Phase 9.

Every step writes one immutable JSON receipt and stops on the first failure.
Refuses to start from uncommitted files, against any schema other than
``joblens.test``, with an open safety switch, or without explicit campaign
approval text and CLI profile arguments.

Procedure: docs/phase_9_runtime_manifest.md
"""
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
from time import monotonic
import traceback
from typing import Any, Callable

from tests.publishing_runtime import probes

REQUIRED_SCHEMA = "joblens.test"
PHASE_8_NIGHT_SECONDS = 1080  # ~18 minutes observed in RT04 (17.89m, 17.35m)

_CAMPAIGN_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_PROFILE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
_FORBIDDEN_KEY_PARTS = (
    "evidence_reference",
    "evidence_ref",
    "token",
    "secret",
    "password",
    "api_key",
    "authorization",
    "email",
    "address",
    "posting_body",
    "raw_payload",
    "description",
    "salary",
    "job_title",
    "write_token",
)
_FORBIDDEN_VALUE_PATTERNS = (
    re.compile(r"dapi[a-f0-9]{16,}"),
    re.compile(r"Bearer\s+\S+"),
    re.compile(r"eyJ[A-Za-z0-9_-]{10,}"),
    re.compile(r"https?://\S+"),
    re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+"),
)


class CampaignRefused(RuntimeError):
    """Raised before executing steps when safety or provenance checks fail."""


class CampaignHalted(RuntimeError):
    """Raised when resuming a campaign whose recorded receipt already failed or is inconsistent."""


class StepBlocked(RuntimeError):
    """Raised by a step handler when a stop rule triggers (e.g. unlisted Delta conflict)."""

    def __init__(self, code: str, *, unlisted_conflicts=(), summary=None, not_checked=()):
        super().__init__(code)
        self.code = code
        self.unlisted_conflicts = tuple(unlisted_conflicts)
        self.summary = summary or {}
        self.not_checked = tuple(not_checked)


class StepPaused(RuntimeError):
    """The operator has to do something first. No receipt is written, so the same command
    continues with this step."""


@dataclass(frozen=True)
class StepSpec:
    order: int
    name: str
    max_duration_seconds: int
    leaves_behind: str
    description: str


STEPS = (
    StepSpec(1, "preflight", 180, "Nothing (read-only)",
             "Verify schema isolation, safety switches, script digests, and production baseline"),
    StepSpec(2, "apply_scripts", 180,
             "Three durable publication tables (script 19) and operational health table/volume (script 20) in joblens.test",
             "Apply reviewed setup scripts 19 and 20 to joblens.test only"),
    StepSpec(3, "probes_provision", 180,
             "Campaign tables joblens.test.pub9_<campaign>_* (3 core, barrier, guard_damage)",
             "Provision isolated probe tables from script 19 and verify Serializable + 5 constraints"),
    StepSpec(4, "probes_compatibility", 300,
             "Compatibility rows inside joblens.test.pub9_<campaign>_* only",
             "Run adapter statements, constraints, 2,000,000-byte payload, and damaged guard checks"),
    StepSpec(5, "probes_contention", 1200,
             "Race rows and barrier markers inside joblens.test.pub9_<campaign>_* only",
             "Run 6 two-session races x 3 rounds strictly one at a time; flag unlisted conflict names"),
    StepSpec(6, "probes_unknown_outcome", 420,
             "Pointer row inside joblens.test.pub9_<campaign>_* only",
             "Interrupt a running pointer write, watch whether it lands, and prove it cannot undo a newer write"),
    StepSpec(7, "night_one", 1800,
             "Snapshot S1 PUBLISHED in registry, pointer and version rows in objects, guard free",
             "Run first complete nightly job; read batched MERGE, Gold sweep and log evidence from its history"),
    StepSpec(8, "failed_night", 1800,
             "FAILED execution and publication record, one conflicting object; S1 remains live",
             "Run a night whose publication meets a conflicting object and verify S1 stays live byte for byte"),
    StepSpec(9, "cancelled_takeover", 2700,
             "Cancelled night plus either a complete night that took it over or a safe refusal",
             "Cancel a night in Silver and let another job run take it over"),
    StepSpec(10, "night_two", 1800,
             "Snapshot S2 PUBLISHED, S1 SUPERSEDED, pointer moved to S2, guard free",
             "Verify the second complete night. Uses the takeover night; repairs the cancelled run only if it was refused"),
    StepSpec(11, "rollback", 300,
             "S1 PUBLISHED again, S2 SUPERSEDED, pointer restored byte-for-byte to S1",
             "Execute explicit rollback from S2 to S1"),
    StepSpec(12, "revocation", 300,
             "S1 REVOKED, pointer absent, S1 version rows deleted, purge obligation still pending",
             "Execute takedown revocation on S1 and verify purge_pending remains true"),
    StepSpec(13, "integration_scripts", 18000,  # 120 to 165 minutes expected, see the manifest
             "Rows of the synthetic mocksource suites in shared joblens.test tables",
             "Run the five deferred Bronze and Silver integration scripts against the campaign commit"),
    StepSpec(14, "test_alert", 120,
             "Nothing (uses the failed night)",
             "Confirm the notification configuration and that the alert of the failed night arrived"),
    StepSpec(15, "status_checker", 120,
             "Nothing (local read-only check without compute)",
             "Run local tools/ops_status.py check and record sanitized status summary"),
    StepSpec(16, "compare_phase_8", 180,
             "Nothing (read-only comparison)",
             "Compare statement counts and timings against Phase 8 baseline and confirm 21 production targets unchanged"),
)


@dataclass(frozen=True)
class CampaignConfig:
    campaign_id: str
    receipts_dir: Path
    target_schema: str
    profile: str
    approval_text: str
    repo_root: Path


@dataclass(frozen=True)
class CampaignReport:
    campaign_id: str
    commit: str
    status: str  # "PASS" | "FAIL" | "BLOCKED" | "PAUSED"
    executed_steps: tuple
    skipped_steps: tuple
    stopped_at: str | None
    receipt_paths: tuple
    pause_reason: str | None = None


def _utc_now():
    return datetime.now(timezone.utc)


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def approval_phrase(campaign_id: str) -> str:
    """Canonical approval text binding an explicit test-only authorization to one campaign."""
    return f"APPROVE_PHASE_9_TEST_ONLY:{campaign_id}"


def _check_safety_switches():
    from data_platform.config import settings
    from data_platform.shared import metadata_reader
    for copy_name, copy in (("settings", settings), ("metadata_reader._settings", metadata_reader._settings)):
        if copy.ENVIRONMENT != "test":
            raise CampaignRefused(f"{copy_name}.ENVIRONMENT must be 'test'")
        if copy.ALLOW_PUBLICATION is not False:
            raise CampaignRefused(f"{copy_name}.ALLOW_PUBLICATION must be False")
        if copy.ALLOW_EXTERNAL_CALLS is not False:
            raise CampaignRefused(f"{copy_name}.ALLOW_EXTERNAL_CALLS must be False")
        if copy.ALLOW_PUBLIC_METRICS is not False:
            raise CampaignRefused(f"{copy_name}.ALLOW_PUBLIC_METRICS must be False")
        if copy.APPROVED_TEST_CALLS_REMAINING != 0:
            raise CampaignRefused(f"{copy_name}.APPROVED_TEST_CALLS_REMAINING must be 0")


def _check_git_clean(repo_root: Path) -> str:
    try:
        status = subprocess.check_output(
            ["git", "-C", str(repo_root), "status", "--porcelain"],
            text=True,
            stderr=subprocess.DEVNULL,
        )
    except (OSError, subprocess.CalledProcessError) as exc:
        raise CampaignRefused("Cannot verify git working tree cleanliness") from exc
    if status.strip():
        raise CampaignRefused("Refusing to run from uncommitted or untracked files")
    try:
        commit = subprocess.check_output(
            ["git", "-C", str(repo_root), "rev-parse", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError) as exc:
        raise CampaignRefused("Cannot determine git HEAD commit") from exc
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise CampaignRefused("Invalid git HEAD commit hash")
    return commit


def _script_digests() -> dict:
    return probes.available_script_digests()


def check_receipt_safe(value: Any, path: str = "receipt") -> None:
    """Reject receipts carrying evidence references, tokens, addresses, or posting content."""
    if isinstance(value, dict):
        for k, v in value.items():
            key_l = str(k).lower()
            for part in _FORBIDDEN_KEY_PARTS:
                if part in key_l:
                    raise CampaignRefused(f"Receipt contains forbidden field: {path}.{k}")
            check_receipt_safe(v, f"{path}.{k}")
    elif isinstance(value, (list, tuple)):
        for idx, item in enumerate(value):
            check_receipt_safe(item, f"{path}[{idx}]")
    elif isinstance(value, str):
        for pat in _FORBIDDEN_VALUE_PATTERNS:
            if pat.search(value):
                raise CampaignRefused(f"Receipt contains forbidden sensitive value at: {path}")


def validate_start(config: CampaignConfig) -> tuple[str, dict]:
    """Validate every start precondition before executing any step."""
    if not isinstance(config.campaign_id, str) or not _CAMPAIGN_ID_RE.fullmatch(config.campaign_id):
        raise CampaignRefused("campaign_id must be a 32-character lowercase hex string")
    if config.target_schema != REQUIRED_SCHEMA:
        raise CampaignRefused(f"Only {REQUIRED_SCHEMA} is permitted; got {config.target_schema!r}")
    if not isinstance(config.profile, str) or not _PROFILE_RE.fullmatch(config.profile):
        raise CampaignRefused("An explicit, valid Databricks CLI profile argument is required")
    if (not isinstance(config.approval_text, str)
            or not config.approval_text.strip()
            or config.approval_text.strip() != approval_phrase(config.campaign_id)):
        raise CampaignRefused(
            f"Explicit campaign approval text required: {approval_phrase(config.campaign_id)}"
        )
    _check_safety_switches()
    digests = _script_digests()
    commit = _check_git_clean(Path(config.repo_root))
    return commit, digests


def receipt_path(receipts_dir: Path, campaign_id: str, spec: StepSpec) -> Path:
    return Path(receipts_dir) / f"{campaign_id}_{spec.order:02d}_{spec.name}.json"


def _write_receipt_exclusive(path: Path, payload: dict) -> None:
    check_receipt_safe(payload)
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, sort_keys=True, indent=2) + "\n"
    try:
        with open(path, "x", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
    except FileExistsError as exc:
        raise CampaignRefused(f"Refusing to overwrite existing receipt: {path.name}") from exc


def remember(config: CampaignConfig, commit: str, name: str, make: Callable[[], dict]) -> dict:
    """The value of the first call, also after the process ended in the middle of a step.

    A step that starts a job run or changes something stores what a repetition needs. Without
    it a resumed step would start another run and judge the wrong state.
    """
    path = Path(config.receipts_dir) / f"{config.campaign_id}_state_{name}.json"
    if not path.exists():
        value = {"campaign_id": config.campaign_id, "commit": commit, "value": make()}
        check_receipt_safe(value)
        path.parent.mkdir(parents=True, exist_ok=True)
        draft = path.with_suffix(".draft")
        draft.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n", encoding="utf-8", newline="\n")
        draft.replace(path)  # complete or absent, never cut off
    try:
        found = json.loads(path.read_text(encoding="utf-8"))
        if (found["campaign_id"], found["commit"]) != (config.campaign_id, commit):
            raise CampaignHalted(f"Stored state of another campaign or commit: {path.name}")
        return found["value"]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise CampaignHalted(f"Stored state unreadable: {path.name}") from exc


def _safe_payload(payload: dict) -> dict:
    """The payload, or, when a check refuses it, the same receipt as a failure without content.
    A step that ran must leave a receipt, or a repetition would run it a second time."""
    try:
        check_receipt_safe(payload)
        return payload
    except CampaignRefused:
        names = [name for name in payload["unlisted_conflicts"]
                 if isinstance(name, str) and re.fullmatch(r"[A-Z0-9_.]{1,120}", name)]
        return {**payload, "result": "FAIL", "error_code": "RECEIPT_REFUSED", "summary": {},
                "unlisted_conflicts": names, "not_checked": [f"original result {payload['result']}"]}


def _load_existing_prefix(config: CampaignConfig, commit: str) -> list[str]:
    """Return contiguous completed PASS step names; refuse gaps, commit drift, or prior failures."""
    completed = []
    seen_gap = False
    for spec in STEPS:
        path = receipt_path(config.receipts_dir, config.campaign_id, spec)
        if not path.exists():
            seen_gap = True
            continue
        if seen_gap:
            raise CampaignHalted(f"Receipt gap detected before step {spec.order:02d}_{spec.name}")
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise CampaignHalted(f"Existing receipt unreadable: {path.name}") from exc
        if data.get("campaign_id") != config.campaign_id or data.get("step_name") != spec.name:
            raise CampaignHalted(f"Existing receipt identity mismatch: {path.name}")
        if data.get("commit") != commit:
            raise CampaignHalted(f"Existing receipt commit mismatch on {spec.name}")
        if data.get("result") != "PASS":
            raise CampaignHalted(
                f"Campaign previously stopped with {data.get('result')} at {spec.order:02d}_{spec.name}"
            )
        completed.append(spec.name)
    return completed


def read_summary(config: CampaignConfig, name: str) -> dict:
    """Summary of an earlier step. State between steps, also of a resumed campaign, lives in receipts."""
    spec = next(spec for spec in STEPS if spec.name == name)
    data = json.loads(receipt_path(config.receipts_dir, config.campaign_id, spec).read_text(encoding="utf-8"))
    if data.get("result") != "PASS" or data.get("campaign_id") != config.campaign_id:
        raise CampaignHalted(f"No usable receipt of {name}")
    return data["summary"]


def _safe_error_code(exc: Exception) -> str:
    code = getattr(exc, "code", None)
    if isinstance(code, str) and re.fullmatch(r"[A-Z0-9_]{1,64}", code):
        return code
    return re.sub(r"[^A-Za-z0-9_]", "_", type(exc).__name__)[:64]


def _failure_facts(exc: BaseException) -> dict:
    """Class and place of a failure. Both come from code, so neither can hold private data.
    The message is left out: it can quote statements, addresses or content."""
    known, detail = exc, None
    while known is not None and detail is None:
        detail, known = getattr(known, "detail", None), known.__cause__
    if not (isinstance(detail, str) and re.fullmatch(r"[A-Za-z0-9_.]{1,160}", detail)):
        detail = f"{type(exc).__module__}.{type(exc).__qualname__}"
    root, place = Path(__file__).resolve().parents[2], None
    for frame in traceback.extract_tb(exc.__traceback__):
        path = Path(frame.filename)
        if frame.name != "require" and path.is_absolute() and path.resolve().is_relative_to(root):
            place = f"{path.resolve().relative_to(root).as_posix()}:{frame.lineno}"
    return {"type": detail, "place": place}


def run_campaign(
    config: CampaignConfig,
    handlers: dict[str, Callable[[StepSpec], dict]],
    *,
    clock: Callable[[], datetime] = _utc_now,
    timer: Callable[[], float] = monotonic,
    steps: tuple[StepSpec, ...] = STEPS,
    stop_after: str | None = None,
) -> CampaignReport:
    """Execute ordered campaign steps, writing one immutable receipt per step.

    ``stop_after`` ends the session after a passed step, also when it passed in an earlier call.
    A handler that waits for a job run reports ``elapsed_seconds`` of the run itself: the local
    clock also counts the time in which this computer slept.
    """
    commit, digests = validate_start(config)
    missing = [spec.name for spec in steps if spec.name not in handlers]
    if missing:
        raise CampaignRefused(f"Missing step handler(s): {missing}")

    if steps is not STEPS:
        # Custom step lists still validate prefix/exclusivity using the provided sequence.
        completed = _load_existing_for_steps(config, commit, steps)
    else:
        completed = _load_existing_prefix(config, commit)

    executed, written_paths = [], []
    stopped_at = pause_reason = None
    overall = "PASS"

    for spec in () if stop_after in completed else steps:
        if spec.name in completed:
            continue
        rpath = receipt_path(config.receipts_dir, config.campaign_id, spec)
        started_dt = clock()
        t0 = timer()
        result = "PASS"
        summary = {}
        unlisted_conflicts = []
        not_checked = []
        error_code = failure = None

        try:
            outcome = handlers[spec.name](spec)
            if not isinstance(outcome, dict):
                raise ValueError("Step handler must return a dict")
            summary = outcome.get("summary", {})
            unlisted_conflicts = list(outcome.get("unlisted_conflicts", ()))
            not_checked = list(outcome.get("not_checked", ()))
            elapsed = max(0.0, outcome.get("elapsed_seconds", timer() - t0))
            if unlisted_conflicts:
                result = "BLOCKED"
                error_code = "UNLISTED_DELTA_CONFLICT"
            elif elapsed > spec.max_duration_seconds:
                result = "FAIL"
                error_code = "STEP_TIMEOUT_EXCEEDED"
        except StepPaused as exc:
            overall, stopped_at, pause_reason = "PAUSED", spec.name, str(exc)
            break
        except StepBlocked as exc:
            elapsed = max(0.0, timer() - t0)
            result = "BLOCKED"
            error_code = exc.code
            summary = exc.summary
            unlisted_conflicts = list(exc.unlisted_conflicts)
            not_checked = list(exc.not_checked)
        except Exception as exc:
            elapsed = max(0.0, timer() - t0)
            result = "FAIL"
            error_code, failure = _safe_error_code(exc), _failure_facts(exc)
            summary = getattr(exc, "summary", None) or {}
            not_checked = ["subsequent steps skipped after failure"]

        ended_dt = clock()
        payload = {
            "campaign_id": config.campaign_id,
            "step_order": spec.order,
            "step_name": spec.name,
            "commit": commit,
            "script_digests": digests,
            "started_at_utc": _iso_utc(started_dt),
            "ended_at_utc": _iso_utc(ended_dt),
            "elapsed_seconds": round(elapsed, 3),
            "max_duration_seconds": spec.max_duration_seconds,
            "leaves_behind": spec.leaves_behind,
            "result": result,
            "summary": summary,
            "unlisted_conflicts": sorted(set(unlisted_conflicts)),
            "not_checked": not_checked,
            "error_code": error_code,
            "failure": failure,
        }
        payload = _safe_payload(payload)
        result = payload["result"]
        _write_receipt_exclusive(rpath, payload)
        executed.append(spec.name)
        written_paths.append(rpath)

        if result != "PASS":
            overall = result
            stopped_at = spec.name
            break
        if spec.name == stop_after:
            break

    return CampaignReport(
        campaign_id=config.campaign_id,
        commit=commit,
        status=overall,
        executed_steps=tuple(executed),
        skipped_steps=tuple(completed),
        stopped_at=stopped_at,
        receipt_paths=tuple(written_paths),
        pause_reason=pause_reason,
    )


def _load_existing_for_steps(config: CampaignConfig, commit: str, steps: tuple[StepSpec, ...]) -> list[str]:
    completed = []
    seen_gap = False
    for spec in steps:
        path = receipt_path(config.receipts_dir, config.campaign_id, spec)
        if not path.exists():
            seen_gap = True
            continue
        if seen_gap:
            raise CampaignHalted(f"Receipt gap detected before step {spec.order:02d}_{spec.name}")
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("campaign_id") != config.campaign_id or data.get("step_name") != spec.name:
            raise CampaignHalted(f"Existing receipt identity mismatch: {path.name}")
        if data.get("commit") != commit:
            raise CampaignHalted(f"Existing receipt commit mismatch on {spec.name}")
        if data.get("result") != "PASS":
            raise CampaignHalted(
                f"Campaign previously stopped with {data.get('result')} at {spec.order:02d}_{spec.name}"
            )
        completed.append(spec.name)
    return completed

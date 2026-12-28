"""Append-only-by-convention receipts on an operator-approved restricted test volume."""
from hashlib import sha256
import json
from pathlib import Path
import re
from uuid import UUID, uuid4

from data_platform.gold import gold_service as svc
from data_platform.gold.inputs import require


def clock_us():
    return svc._session().sql("SELECT unix_micros(current_timestamp()) AS t").first().t


def allocate():
    campaign = uuid4().hex
    keys = ("empty", "A", "B", "blocked", "race", "FAILED", "PARTIAL", "UNKNOWN", "NO_DATA",
            *(f"G-F{i:02d}" for i in range(1, 8)))
    return dict(campaign=campaign, runs={key: str(uuid4()) for key in keys},
                postings={k: f"jl6hd_{campaign}_{k}" for k in ("late", "flip", "resolved")})


def _file(volume, campaign, label):
    require(re.fullmatch("[A-Za-z0-9_]+", volume) and UUID(campaign).hex == campaign
            and re.fullmatch("[A-Za-z0-9_-]+", label), "Invalid receipt path")
    return Path("/Volumes/joblens/test") / volume / f"{campaign}_{label}.json"


def save(volume, campaign, label, value):
    svc._session()
    path = _file(volume, campaign, label)
    data = json.dumps(value, sort_keys=True, allow_nan=False).encode()
    with path.open("xb") as stream:
        stream.write(data)
    require(path.read_bytes() == data, "Evidence readback mismatch")
    return sha256(data).hexdigest()


def load(volume, campaign, label, digest):
    svc._session()
    data = _file(volume, campaign, label).read_bytes()
    require(sha256(data).hexdigest() == digest, "Evidence digest mismatch")
    return json.loads(data)

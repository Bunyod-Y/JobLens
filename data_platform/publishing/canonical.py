"""Deterministic JSON bytes, strict JSON parsing and exact UTC text.

Serialization follows the repository canonical JSON convention
(bronze/payload_hash.py): recursively sorted keys, compact separators, UTF-8
without escapes, no non-finite numbers. Two equal values always produce the
same bytes, so checksums are reproducible across rebuilds and retries.
"""
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re

from .errors import ContractViolation

MAX_SAFE_INTEGER = 9007199254740991
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_UTC_TEXT = re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{3}))?Z", re.ASCII)
# Exactly what ECMAScript String.prototype.trim removes (WhiteSpace + LineTerminator).
_JS_WHITESPACE = frozenset(
    "\t\n\v\f\r \u00a0\u1680\u2028\u2029\u202f\u205f\u3000\ufeff"
    + "".join(chr(code) for code in range(0x2000, 0x200B)))


def _check(value, path, js_safe=True):
    if value is None or type(value) is bool:
        return
    if type(value) is int:
        if js_safe and not -MAX_SAFE_INTEGER <= value <= MAX_SAFE_INTEGER:
            raise ContractViolation(f"{path}: integer outside the safe range")
    elif type(value) is str:
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise ContractViolation(f"{path}: text is not valid Unicode") from None
    elif type(value) in (list, tuple):
        for index, item in enumerate(value):
            _check(item, f"{path}[{index}]", js_safe)
    elif type(value) is dict:
        for key, item in value.items():
            if type(key) is not str:
                raise ContractViolation(f"{path}: object key is not text")
            _check(key, path)
            _check(item, f"{path}.{key}", js_safe)
    else:
        raise ContractViolation(f"{path}: unsupported value type {type(value).__name__}")


def canonical_bytes(value, *, js_safe=True) -> bytes:
    """Canonical UTF-8 JSON. Floats and any non-JSON type are refused, never coerced.

    Public artifacts keep integers inside the range JavaScript represents
    exactly. Private records pass js_safe=False: an instant after the year
    2255 does not fit that range in microseconds.
    """
    try:
        _check(value, "$", js_safe)
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                          allow_nan=False).encode("utf-8")
    except RecursionError:
        raise ContractViolation("$: value is nested too deeply") from None


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _pairs(pairs):
    body = {}
    for key, value in pairs:
        if key in body:
            raise ValueError("duplicate key")
        body[key] = value
    return body


def _refuse(_token):
    raise ValueError("non-integer number")


def _integer(token):
    if token == "-0":
        raise ValueError("negative zero")
    return int(token)


def strict_loads(data: bytes, *, js_safe=True):
    """Parse JSON the way a strict consumer must: no ambiguity is tolerated."""
    try:
        text = data.decode("utf-8")
        if text.startswith("\ufeff"):
            raise ValueError("byte order mark")
        value = json.loads(text, object_pairs_hook=_pairs, parse_float=_refuse,
                           parse_constant=_refuse, parse_int=_integer)
        _check(value, "$", js_safe)  # also: an escaped lone surrogate is not valid text
        return value
    except (ValueError, RecursionError, AttributeError, TypeError, ContractViolation):
        raise ContractViolation("artifact is not strict UTF-8 JSON") from None


def epoch_micros(at: datetime) -> int:
    """UTC epoch microseconds. Naive values follow the repository UTC convention."""
    instant = at.replace(tzinfo=timezone.utc) if at.utcoffset() is None else at.astimezone(timezone.utc)
    delta = instant - _EPOCH
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def utc_text(micros: int) -> str:
    """Millisecond UTC text identical to JavaScript Date.toISOString(). Never rounds."""
    if type(micros) is not int or micros % 1000:
        raise ContractViolation("timestamp is not an exact millisecond")
    try:
        instant = _EPOCH + timedelta(microseconds=micros)
    except OverflowError:
        raise ContractViolation("timestamp outside the supported range") from None
    # strftime("%Y") pads differently per platform; format the fields explicitly.
    return (f"{instant.year:04d}-{instant.month:02d}-{instant.day:02d}T{instant.hour:02d}:"
            f"{instant.minute:02d}:{instant.second:02d}.{instant.microsecond // 1000:03d}Z")


def utc_micros(text) -> int:
    """Strict inverse of utc_text; also accepts the whole-second form of the contract."""
    match = _UTC_TEXT.fullmatch(text) if type(text) is str else None
    if not match:
        raise ContractViolation("timestamp is not contract UTC text")
    year, month, day, hour, minute, second = (int(part) for part in match.groups()[:6])
    try:
        instant = datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc)
    except ValueError:
        raise ContractViolation("timestamp is not a real instant") from None
    return epoch_micros(instant) + int(match.group(7) or 0) * 1000


def utf16_length(text: str) -> int:
    """Length as a browser counts it (UTF-16 code units)."""
    return len(text.encode("utf-16-le", "surrogatepass")) // 2


def js_trimmed(text: str) -> bool:
    """True when JavaScript trim() would leave the text unchanged."""
    return not text or (text[0] not in _JS_WHITESPACE and text[-1] not in _JS_WHITESPACE)

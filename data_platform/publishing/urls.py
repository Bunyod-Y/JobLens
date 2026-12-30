"""Safe HTTPS URL handling for public links.

Only a strict subset of URL syntax is accepted: one on which this parser and
the browser's URL parser agree about scheme, credentials, host, port and
origin. Anything outside the subset is refused rather than normalized, so a
link can never resolve to a different origin in the browser than the one that
was approved here. Accepted link text is preserved byte for byte.
"""
from dataclasses import dataclass
import re
from urllib.parse import unquote_to_bytes

from .canonical import js_trimmed, utf16_length
from .errors import ContractViolation

MAX_URL_LENGTH = 2048
_ALLOWED = re.compile(r"[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]+", re.ASCII)
_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
# The last label starts with a letter: numeric-looking hosts are reinterpreted as IPv4 by browsers.
_AUTHORITY = re.compile(rf"((?:{_LABEL}\.)*[a-z](?:[a-z0-9-]{{0,61}}[a-z0-9])?)(?::([1-9][0-9]{{0,4}}))?", re.ASCII)
_BAD_ESCAPE = re.compile(r"%(?![0-9A-Fa-f]{2})")
# Parameter names that carry credentials, as rejected by the browser reader.
PRIVATE_PARAMETER = re.compile(
    r"(?:api[_-]?key|token|secret|password|signature|credential|authorization|^app[_-]?id$)",
    re.IGNORECASE | re.ASCII)


@dataclass(frozen=True)
class SafeUrl:
    original: str
    origin: str
    query: str | None
    fragment: str | None


def parse_https_url(text) -> SafeUrl:
    if type(text) is not str or not js_trimmed(text) or not 1 <= utf16_length(text) <= MAX_URL_LENGTH:
        raise ContractViolation("link is not bounded trimmed text")
    if not _ALLOWED.fullmatch(text) or _BAD_ESCAPE.search(text):
        raise ContractViolation("link contains characters outside the safe URL subset")
    if not text.startswith("https://"):
        raise ContractViolation("link is not lowercase https")
    rest = text[len("https://"):]
    end = min((rest.index(mark) for mark in "/?#" if mark in rest), default=len(rest))
    authority, tail = rest[:end], rest[end:]
    match = _AUTHORITY.fullmatch(authority)
    if not match or len(match.group(1)) > 253 or any(
            label.startswith("xn--") for label in match.group(1).split(".")):
        # Browsers validate punycode labels and may refuse them; keep them out of the subset.
        raise ContractViolation("link host is not a plain lowercase DNS name")
    host, port = match.group(1), match.group(2)
    if port is not None and int(port) > 65535:
        raise ContractViolation("link port is out of range")
    origin = "https://" + host + ("" if port in (None, "443") else ":" + port)
    body, mark, fragment = tail.partition("#")
    _, question, query = body.partition("?")
    return SafeUrl(text, origin, query if question else None, fragment if mark else None)


def is_bare_origin(text) -> bool:
    """True for the canonical origin form: no path, no default port, no trailing slash."""
    try:
        return parse_https_url(text).origin == text
    except ContractViolation:
        return False


def _keys(component):
    for part in component.split("&"):
        if part:
            name = part.split("=", 1)[0].replace("+", " ")
            yield unquote_to_bytes(name).decode("utf-8", "replace")


def private_parameter_keys(url: SafeUrl) -> tuple:
    """Query and fragment parameter names that look like credentials."""
    fragment = url.fragment or ""
    if fragment.startswith("?"):  # URLSearchParams drops one leading '?'
        fragment = fragment[1:]
    names = [*_keys(url.query or ""), *_keys(fragment)]
    return tuple(name for name in names if PRIVATE_PARAMETER.search(name))

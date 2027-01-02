"""JobLens deterministic payload hashing: canonical JSON + SHA-256 (Phase 4).

CANONICALIZATION SPECIFICATION (authoritative for every payload_hash value):

1. Input is the parsed source payload object (dict/list/scalar as returned by the
   adapter). The hash is computed over the CANONICAL JSON serialization:
       json.dumps(obj, sort_keys=True, separators=(',', ':'),
                  ensure_ascii=False, allow_nan=False)
2. Object key ordering: RECURSIVELY SORTED by code point (json sort_keys). Two
   logically identical objects with different key order produce identical hashes
   (BR-11). Nested objects are covered by the same rule (BR-12).
3. Array order: PRESERVED as-is. Source-declared ordering is semantically
   significant data, never sorted.
4. Unicode: ensure_ascii=False - characters serialize as themselves (UTF-8 when
   encoded), never as \\uXXXX escapes. The hash is taken over UTF-8 bytes of the
   canonical string.
5. Null values: an explicit null serializes as null. A MISSING field is absent
   from the canonical form - missing and explicit-null are DIFFERENT payloads and
   hash differently. No field is ever added or dropped by the platform (Phase 4
   rule: do not exclude source fields arbitrarily). The one documented exception is
   _without_request_noise(): per-request values of Adzuna are not hashed.
6. Booleans: JSON true/false (lowercase) - distinct from 1/0.
7. Numbers: integers serialize as-is. Floats use Python's shortest round-trip
   repr (json module default). int 1 and float 1.0 therefore hash differently
   ("1" vs "1.0") - a deliberate, documented choice: the platform never guesses
   whether the source considered them equal.
8. Non-finite floats (NaN, Infinity): REJECTED before storage - allow_nan=False
   raises ValueError. The record is treated as an invalid response, never hashed
   to a fabricated value.
9. The hash NEVER covers ingestion-generated metadata (run_id, request_context,
   ingested_at) - only the source payload object itself.

Why driver-side computation is correct here: adapter responses are page-bounded
(<= maximum_page_size, 50 in the pilot), so hashing a page of payloads is an
O(page) bounded operation - no Python UDFs, no shuffle, no variant round-trip
ambiguity. For future bulk-loads a Spark-side canonicalizer would be introduced
deliberately; converting VARIANT back to JSON is NOT assumed to be deterministic
(that assumption is explicitly tested in BR-11/BR-12 via storage round-trips).

The ORIGINAL payload is persisted independently of its canonical form: bronze stores
the payload VARIANT parsed from the payload's own JSON text (field order as received),
while payload_hash stores the SHA-256 of the canonical form. Neither derives from the
other at rest; BR-DQ-03 verifies they agree by recomputation.
"""

import hashlib
import json


def canonical_json(obj) -> str:
    """Canonical JSON text of a parsed payload object (see module specification)."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False)


def _without_request_noise(obj):
    """Adzuna issues a new ``adref`` and new link parameters with every answer. Hashing them would
    turn every posting into a changed one every night. Only the hash ignores them: the stored
    payload, and so the published link, stays exactly as received."""
    link = obj.get("redirect_url") if type(obj) is dict else None
    if not isinstance(link, str) or not link.startswith("https://www.adzuna.co.uk/"):
        return obj
    return {**{key: value for key, value in obj.items() if key != "adref"},
            "redirect_url": link.partition("?")[0]}


def payload_hash(obj) -> str:
    """SHA-256 hex digest over the canonical JSON form of the payload object."""
    return hashlib.sha256(canonical_json(_without_request_noise(obj)).encode("utf-8")).hexdigest()


def original_json(obj) -> str:
    """Compact JSON text of the payload as received (field order preserved, NOT sorted).

    This is what bronze.payload stores (parsed to VARIANT). Deliberately independent of
    the canonical form used for hashing.
    """
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def recompute_hash_from_stored(payload_variant_json: str) -> str:
    """Recompute the canonical hash from a JSON string read back from storage
    (VARIANT -> to_json round-trip). Used by BR-DQ-03 to verify stored hashes.

    The round-trip parses the stored text back into a Python object and applies the
    same canonicalization - so the check proves storage preserved the payload object
    exactly, without assuming to_json output is itself canonical.
    """
    return payload_hash(json.loads(payload_variant_json))


def hash_matches_stored(obj, stored_hash: str) -> bool:
    """True when the canonical hash of obj equals a stored hash value."""
    return payload_hash(obj) == stored_hash

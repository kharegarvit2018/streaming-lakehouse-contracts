"""PII tokenization, IP subnet masking, PAN detection, allow-list payload redaction for AegisPay Global Clearing.

Key management: the HMAC key is read from the `LAKECTL_PAN_KEY` environment variable. With no key configured a
random per-process key is generated and every output is marked `ephemeral-demo` (tokens are then not stable across
runs and must never be joined against production data). There is no built-in constant key; trivially weak keys are
rejected and keys never appear in `repr()`.

PAN detection (one detector shared by the contract gate, the DLQ redactor and the S-07 scanner): within any string,
digits separated only by spaces, `-`, `.`, `_` or `/` are joined into one run (letters or other text adjacent to the
run do not hide it); a run of 13-19 digits that passes the Luhn checksum is a PAN, and for runs of 20+ digits every
13-19 digit window is tested. Luhn filtering keeps ordinary identifiers (`PAY-000123456789012`, UUID tails, hex
digests) from being flagged. Limits: letters interleaved *between* the digits of a PAN are not joined.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import ipaddress
import math
import os
import re
import secrets
import unicodedata
from dataclasses import dataclass
from collections.abc import Iterable, Iterator, Mapping
from typing import Any

PAN_KEY_ENV = "LAKECTL_PAN_KEY"
MIN_KEY_CHARS = 16
MIN_DISTINCT_KEY_CHARS = 8
TOKEN_HEX_CHARS = 32  # 128-bit truncation of HMAC-SHA256
REDACTED = "[REDACTED]"
REDACTED_PAN = "[REDACTED_PAN]"
REDACTED_NUMBER = "[REDACTED_NUMBER]"
MIN_PAN_DIGITS, MAX_PAN_DIGITS = 13, 19
MAX_REDACTED_STRING = 256
MAX_UNKNOWN_FIELDS_LISTED = 20
MAX_NUMBER = 10_000_000_000  # mirrors the contract ceiling for amount_minor; larger numbers are masked in quarantine

# Contract field names. Everything else is "unknown" and is never copied verbatim into a persistent sink.
EVENT_FIELDS: frozenset[str] = frozenset(
    {
        "payment_id", "event_ts", "merchant_id", "card_pan", "amount_minor", "currency", "corridor", "status",
        "client_ip", "sca_3ds_status", "device_risk_score",
    }
)
SANITIZED_FIELDS: frozenset[str] = (EVENT_FIELDS - {"card_pan", "client_ip"}) | {"card_token", "client_ip_subnet"}

_DIGIT_SEQUENCE = re.compile(r"\d(?:[ \-._/]{0,8}\d)*")
# Binary files: contiguous digits or 3+-digit groups joined by one space/dash, not glued to letters/underscore
# (hex digests and packed integers in Parquet/DuckDB bytes would otherwise produce chance Luhn hits).
_STRICT_DIGIT_SEQUENCE = re.compile(r"(?<![0-9A-Za-z_])\d{3,}(?:[ \-]\d{3,})*(?![0-9A-Za-z_])")
_TOKEN_PATTERN = re.compile(rf"^tok_[0-9a-f]{{{TOKEN_HEX_CHARS}}}$")
_SYSTEM_ID = re.compile(
    rf"tok_[0-9a-f]{{{TOKEN_HEX_CHARS}}}|\b[0-9a-f]{{64}}\b|\b[0-9a-f]{{32}}\b|"
    r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b|"
    r"\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})?"
)
_ENCODED_TOKEN = re.compile(r"[A-Za-z0-9+/_=-]{16,}")
_ephemeral_key: str | None = None

HARD_STRING_CAP = 256  # every string field is length-capped BEFORE any normalisation or regex
MAX_PROJECTION_CHARS = 4096
MAX_PROJECTION_DIGITS = 4096
MAX_IDENTIFIER_DIGITS = 12  # payment_id + merchant_id + corridor together cannot hold a 13-digit PAN


@dataclass(frozen=True)
class FormatRule:
    """Strict, ASCII-only shape of an identifier-like field (bounded length and bounded digit runs)."""

    pattern: re.Pattern[str]
    max_len: int
    description: str


NAMED_FORMATS: dict[str, FormatRule] = {
    "payment_id": FormatRule(
        re.compile(r"(?!.*[0-9]{9})[A-Z][A-Z0-9]{0,7}(?:-[A-Z0-9]{1,12}){1,2}"),
        32,
        "1-3 hyphen-separated upper-case alphanumeric segments (e.g. PAY-000123), at most 8 consecutive digits",
    ),
    "merchant_id": FormatRule(re.compile(r"[A-Z]{1,4}-[0-9]{1,8}"), 13, "1-4 letters, a hyphen and up to 8 digits (e.g. M-001)"),
    "corridor": FormatRule(re.compile(r"[A-Z]{2,3}-[A-Z]{2,6}"), 10, "two upper-case codes joined by a hyphen (e.g. EU-SEPA)"),
}
_TIMESTAMP_SAFE = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})?")
_SAFE_PATTERNS: dict[str, re.Pattern[str]] = {
    "payment_id": NAMED_FORMATS["payment_id"].pattern,
    "merchant_id": NAMED_FORMATS["merchant_id"].pattern,
    "corridor": NAMED_FORMATS["corridor"].pattern,
    "currency": re.compile(r"[A-Z]{3}"),
    "status": re.compile(r"[A-Z_]{1,24}"),
    "sca_3ds_status": re.compile(r"[A-Z_]{1,24}"),
    "event_ts": _TIMESTAMP_SAFE,
    "card_token": re.compile(rf"tok_[0-9a-f]{{{TOKEN_HEX_CHARS}}}"),
    "client_ip_subnet": re.compile(r"[0-9a-fA-F:.]{2,45}/[0-9]{1,3}"),
}
_FIELD_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,31}")


class InvalidKeyError(ValueError):
    """The configured tokenization key is unusable (too short or trivially weak)."""


class Secret(str):
    """A string that never reveals itself through `repr()`/`str()`/f-strings (the value is still usable as a key)."""

    def __repr__(self) -> str:
        return "<redacted>"

    def __str__(self) -> str:
        return "<redacted>"

    def __format__(self, spec: str) -> str:
        return "<redacted>"


def resolve_pan_key(explicit: str | None = None) -> tuple[Secret, str]:
    """Return `(key, source)` where source is `explicit`, `env`, or `ephemeral-demo`."""
    global _ephemeral_key
    if explicit is not None:
        candidate, source = str.__str__(explicit), "explicit"
    elif os.environ.get(PAN_KEY_ENV):
        candidate, source = os.environ[PAN_KEY_ENV], "env"
    else:
        if _ephemeral_key is None:
            _ephemeral_key = secrets.token_hex(32)
        return Secret(_ephemeral_key), "ephemeral-demo"
    if len(candidate) < MIN_KEY_CHARS:
        raise InvalidKeyError(f"{PAN_KEY_ENV} / HMAC key must be at least {MIN_KEY_CHARS} characters")
    if len(set(candidate)) < MIN_DISTINCT_KEY_CHARS:
        raise InvalidKeyError(
            f"{PAN_KEY_ENV} / HMAC key is too weak: use at least {MIN_DISTINCT_KEY_CHARS} distinct characters"
        )
    return Secret(candidate), source


def key_check_value(key: str) -> str:
    """Non-reversible fingerprint of a key, used to detect a changed key on restart."""
    return hmac.new(key.encode("utf-8"), b"lakectl-key-check", hashlib.sha256).hexdigest()[:16]


def luhn_valid(card_pan: str) -> bool:
    """Return True if the digits of `card_pan` (spaces and hyphens ignored) pass the Luhn checksum."""
    digits = card_pan.replace(" ", "").replace("-", "")
    if not digits.isascii() or not digits.isdigit():
        return False
    total = 0
    for idx, ch in enumerate(reversed(digits)):
        n = int(ch)
        if idx % 2 == 1:
            n = n * 2 - 9 if n > 4 else n * 2
        total += n
    return total % 10 == 0


def normalize_text(value: str) -> str:
    """NFKC-normalise and drop invisible format characters (category Cf: zero-width joiners, BOMs, ...)."""
    return "".join(ch for ch in unicodedata.normalize("NFKC", value) if unicodedata.category(ch) != "Cf")


def digit_projection(text: str) -> str:
    """Digits of `text` as ASCII (any Unicode decimal digit mapped), with every other character removed."""
    out: list[str] = []
    for ch in text[:MAX_PROJECTION_CHARS]:
        if ch.isascii():
            if "0" <= ch <= "9":
                out.append(ch)
        else:
            d = unicodedata.decimal(ch, None)
            if d is not None:
                out.append(str(d))
    return "".join(out)


def _luhn_windows(digits: str) -> list[str]:
    """All 13-19 digit windows of `digits` that pass Luhn, found in O(len) with prefix sums (capped length)."""
    digits = digits[:MAX_PROJECTION_DIGITS]
    n = len(digits)
    if n < MIN_PAN_DIGITS:
        return []
    plain = [int(c) for c in digits]
    doubled = [x * 2 - 9 if x > 4 else x * 2 for x in plain]
    pre_plain = [[0] * (n + 1), [0] * (n + 1)]
    pre_dbl = [[0] * (n + 1), [0] * (n + 1)]
    for j in range(n):
        for par in (0, 1):
            pre_plain[par][j + 1] = pre_plain[par][j] + (plain[j] if j % 2 == par else 0)
            pre_dbl[par][j + 1] = pre_dbl[par][j] + (doubled[j] if j % 2 == par else 0)
    hits: list[str] = []
    for length in range(MIN_PAN_DIGITS, MAX_PAN_DIGITS + 1):
        for i in range(n - length + 1):
            end_par = (i + length - 1) % 2
            total = (pre_plain[end_par][i + length] - pre_plain[end_par][i]) + (
                pre_dbl[1 - end_par][i + length] - pre_dbl[1 - end_par][i]
            )
            if total % 10 == 0:
                hits.append(digits[i : i + length])
                if len(hits) >= 5:
                    return hits
    return hits


def _decoded_views(text: str) -> Iterator[str]:
    """Plausible base64 / hex decodings of long alphanumeric tokens (the 4 base64 alignments are tried)."""
    for match in _ENCODED_TOKEN.finditer(text[:MAX_PROJECTION_CHARS]):
        token = match.group().strip("=")
        for shift in range(4):
            chunk = token[shift:]
            for decoder in (base64.b64decode, base64.urlsafe_b64decode):
                try:
                    yield decoder(chunk + "=" * (-len(chunk) % 4)).decode("latin-1")
                except (binascii.Error, ValueError):
                    continue
        if len(token) % 2 == 0 and all(c in "0123456789abcdefABCDEF" for c in token):
            try:
                yield bytes.fromhex(token).decode("latin-1")
            except ValueError:
                pass


def _pan_spans(text: str, allow_system_ids: bool = False, strict: bool = False) -> Iterator[tuple[int, int, str]]:
    """Yield `(start, end, digits)` for every separator-joined PAN-like run (used for long text and binary views)."""
    if allow_system_ids:
        text = _SYSTEM_ID.sub(lambda m: " " * len(m.group()), text)
    for match in (_STRICT_DIGIT_SEQUENCE if strict else _DIGIT_SEQUENCE).finditer(text):
        digits = re.sub(r"\D", "", match.group())
        if strict:
            if MIN_PAN_DIGITS <= len(digits) <= MAX_PAN_DIGITS and luhn_valid(digits):
                yield match.start(), match.end(), digits
        elif _luhn_windows(digits) if len(digits) > MAX_PAN_DIGITS else (len(digits) >= MIN_PAN_DIGITS and luhn_valid(digits)):
            yield match.start(), match.end(), digits


def _string_hits(text: str, allow_system_ids: bool, strict: bool, projection: bool = True) -> list[str]:
    if strict or not projection or len(text) > MAX_PROJECTION_CHARS:
        return [d for _, _, d in _pan_spans(text, allow_system_ids, strict)]
    original = normalize_text(text)
    cleaned = normalize_text(_SYSTEM_ID.sub(" ", text)) if allow_system_ids else original
    hits = _luhn_windows(digit_projection(cleaned))
    if not hits and len(original) >= 16:
        # decodings are tried on the ORIGINAL text: a hex string shaped like a digest may be an encoded PAN
        for view in _decoded_views(original):
            hits = _luhn_windows(digit_projection(view))
            if hits:
                break
    return hits


def contains_pan(text: str) -> bool:
    """True if `text` hides a Luhn-valid 13-19 digit PAN: separators, letters, Unicode digits, zero-width characters,
    base64 and hex encodings are all looked through (digit projection of the NFKC-normalised string). Heuristic."""
    return bool(_string_hits(text, False, False))


def find_pans(
    value: Any,
    numbers: bool = True,
    allow_system_ids: bool = False,
    strict: bool = False,
    projection: bool = True,
) -> list[str]:
    """Return PAN-like digit strings found anywhere inside `value` (strings, bytes, ints, nested containers, keys).

    `numbers=False` skips int/float values (typed numeric columns); `allow_system_ids` ignores tokens, SHA/MD5
    digests, UUIDs and ISO timestamps generated by this system (used when scanning our own persisted files).
    `strict` is for binary files (Parquet/DuckDB bytes): only contiguous runs or 3+-digit groups joined by one
    space/dash that are not glued to letters are considered; `projection=False` limits text to separator-joined runs
    (used for whole-file text views). This is a heuristic audit, not a proof of absence.
    """
    hits: list[str] = []
    stack: list[Any] = [value]
    seen = 0
    while stack:
        item = stack.pop()
        seen += 1
        if seen > 200_000:  # scanning must terminate on hostile input too
            break
        if isinstance(item, str):
            hits.extend(_string_hits(item, allow_system_ids, strict, projection))
        elif isinstance(item, (bytes, bytearray)):
            hits.extend(_string_hits(bytes(item).decode("latin-1"), allow_system_ids, strict, projection))
        elif isinstance(item, bool):
            continue
        elif isinstance(item, (int, float)):
            if numbers and (isinstance(item, int) or math.isfinite(item)):
                hits.extend(_string_hits(str(int(item)), False, False))
        elif isinstance(item, Mapping):
            for k, v in item.items():
                if k == "card_pan" and v is not None:
                    hits.append(str(v))
                    continue
                stack.append(k)
                stack.append(v)
        elif isinstance(item, (list, tuple, set, frozenset)):
            stack.extend(item)
    return hits


def scan_for_raw_pan(records_or_values: Iterable[Any]) -> list[str]:
    """Scan strings, bytes, numbers, mappings and sequences (recursively) for PANs or `card_pan` keys.

    Our own tokens/digests/UUIDs/timestamps are exempt; everything else, including numbers, is checked.
    """
    hits: list[str] = []
    for item in records_or_values:
        hits.extend(find_pans(item, allow_system_ids=True))
    return hits


def scrub_pan_text(text: str) -> str:
    """Return `text` capped to HARD_STRING_CAP*2 characters, or `[REDACTED_PAN]` if it hides a PAN. Linear time."""
    clipped = text[: HARD_STRING_CAP * 2]
    return REDACTED_PAN if contains_pan(clipped) else clipped


def tokenize_pan(card_pan: str, key: str | None = None) -> str:
    """Deterministically tokenize a raw card PAN with keyed HMAC-SHA256 (`tok_<32hex>`, 128 bits)."""
    if not isinstance(card_pan, str):
        raise ValueError("card_pan must be a string")
    normalized = card_pan.replace(" ", "").replace("-", "").strip()
    if not normalized:
        raise ValueError("card_pan must not be empty")
    if key is not None and not key:
        raise ValueError("HMAC key must not be empty")
    secret, _ = resolve_pan_key(key)
    digest = hmac.new(secret.encode("utf-8"), normalized.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"tok_{digest[:TOKEN_HEX_CHARS]}"


def is_valid_card_token(value: Any) -> bool:
    """Return True if value conforms to the `tok_<32hex>` tokenized format."""
    return isinstance(value, str) and bool(_TOKEN_PATTERN.match(value))


def mask_ip_subnet(ip_addr: str | None) -> str | None:
    """Mask an IPv4 address to its /24 network (`a.b.c.0/24`) and an IPv6 address to its /48 prefix."""
    if ip_addr is None or ip_addr == "":
        return None
    if not isinstance(ip_addr, str):
        raise ValueError("ip_addr must be a string or None")
    parsed = ipaddress.ip_address(ip_addr.strip())
    prefix = 24 if parsed.version == 4 else 48
    return str(ipaddress.ip_network(f"{parsed}/{prefix}", strict=False))


mask_ipv4_subnet = mask_ip_subnet  # backward-compatible name


def sanitize_payment_event(
    event: Mapping[str, Any],
    key: str | None = None,
) -> dict[str, Any]:
    """Produce a Silver-safe copy: `card_pan` tokenized, `client_ip` masked, unknown fields dropped.

    Already-sanitized events (carrying `card_token`) pass through the same allow-list.
    """
    if "card_pan" not in event and "card_token" in event:
        return {k: v for k, v in event.items() if k in SANITIZED_FIELDS}
    raw_pan = event.get("card_pan")
    if not isinstance(raw_pan, str) or not raw_pan.strip():
        raise ValueError("Cannot sanitize payment event without non-empty card_pan")

    sanitized: dict[str, Any] = {k: v for k, v in event.items() if k in EVENT_FIELDS and k not in ("card_pan", "client_ip")}
    sanitized["card_token"] = tokenize_pan(raw_pan, key=key)
    sanitized["client_ip_subnet"] = mask_ip_subnet(event.get("client_ip"))
    return sanitized


def _unknown_marker(value: Any) -> str:
    if isinstance(value, str):
        return f"<str {len(value)}>"
    if isinstance(value, (bytes, bytearray)):
        return f"<bytes {len(value)}>"
    if isinstance(value, Mapping):
        return f"<dict {len(value)}>"
    if isinstance(value, (list, tuple, set, frozenset)):
        return f"<list {len(value)}>"
    return f"<{type(value).__name__}>"


def safe_text(name: str, value: Any) -> str:
    """Store a known string field only if it fits that field's strict ASCII format; otherwise a length marker."""
    if not isinstance(value, str):
        return _unknown_marker(value)
    if len(value) > HARD_STRING_CAP:  # length cap first: no normalisation or regex runs on oversize input
        return f"<str {len(value)}>"
    cleaned = normalize_text(value).strip()
    if name == "payment_id":
        cleaned = cleaned.upper()
    rule = _SAFE_PATTERNS.get(name)
    if rule is None or not cleaned.isascii() or not rule.fullmatch(cleaned):
        return f"<invalid str {len(value)}>"
    if name in ("payment_id", "merchant_id", "corridor") and sum(c.isdigit() for c in cleaned) > MAX_IDENTIFIER_DIGITS:
        return f"<invalid str {len(value)}>"
    return cleaned


def _safe_number(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, int):
        if abs(value) < 10**MAX_IDENTIFIER_DIGITS:  # at most 12 digits cannot be a PAN: keep the exact amount
            return value
        digest = hashlib.sha256(str(value).encode("ascii")).hexdigest()[:16]
        return f"<int {len(str(abs(value)))} digits #{digest}>"
    if isinstance(value, float):
        return value if math.isfinite(value) and abs(value) < 1e9 else REDACTED_NUMBER
    return _unknown_marker(value)


def redact_payload(
    payload: Mapping[str, Any],
    key: str | None = None,
    withhold: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    """Return a persistence-safe copy of an arbitrary (possibly hostile) payload. Never recurses.

    Only contract fields are kept, and a string is stored only if it fits that field's strict ASCII format
    (`safe_text`); anything else becomes `<invalid str n>` / `<bytes n>` / `<dict n>` (field name and length only).
    `card_pan` becomes `card_token` (or `[REDACTED]`), `client_ip` becomes `client_ip_subnet` (or None). Numbers
    with 12 or fewer digits are kept exactly (amounts stay reconcilable); larger ones become a digit count plus a
    SHA-256 digest. Fields named in `withhold` are never stored. Unknown fields appear only as a bounded, safe
    key name with a length marker under `_unknown_fields`.
    """
    withhold = withhold or {}
    out: dict[str, Any] = {}
    unknown: dict[str, str] = {}
    unknown_total = 0
    for raw_key, val in payload.items():
        name = raw_key if isinstance(raw_key, str) else None
        if name in withhold:
            out[{"card_pan": "card_token", "client_ip": "client_ip_subnet"}.get(name, name)] = f"<withheld {withhold[name]}>"
        elif name == "card_pan":
            token: str = REDACTED
            if isinstance(val, str) and val.strip() and len(val) <= 64:
                try:
                    token = tokenize_pan(normalize_text(val), key=key)
                except ValueError:
                    token = REDACTED
            out["card_token"] = token
        elif name == "client_ip":
            try:
                out["client_ip_subnet"] = (
                    mask_ip_subnet(normalize_text(val)) if isinstance(val, str) and len(val) < 64 else None
                )
            except ValueError:
                out["client_ip_subnet"] = None
        elif name in ("amount_minor", "device_risk_score"):
            out[name] = _safe_number(val)
        elif name is not None and name in SANITIZED_FIELDS:
            out[name] = safe_text(name, val)
        else:
            unknown_total += 1
            if len(unknown) < MAX_UNKNOWN_FIELDS_LISTED:
                label = name if name is not None and len(name) <= 32 and _FIELD_NAME.fullmatch(name) else "<invalid name>"
                unknown_name = label if sum(c.isdigit() for c in label) <= 8 else "<invalid name>"
                unknown[unknown_name] = _unknown_marker(val)
    if unknown:
        out["_unknown_fields"] = unknown
        if unknown_total > len(unknown):
            out["_unknown_fields_omitted"] = unknown_total - len(unknown)
    return out

"""PII tokenization, subnet masking, and raw-PAN leakage auditing for AegisPay Global Clearing."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import re
from collections.abc import Iterable, Mapping
from typing import Any

DEFAULT_PII_SALT = "aegispay-clearing-vault-v1"
_RAW_PAN_PATTERN = re.compile(r"\b\d{12,19}\b")
_TOKEN_PATTERN = re.compile(r"^tok_[0-9a-f]{16}$")


def tokenize_pan(card_pan: str, salt: str = DEFAULT_PII_SALT) -> str:
    """Deterministically tokenize a raw card PAN using salted HMAC-SHA256 (`tok_<16hex>`)."""
    if not isinstance(card_pan, str):
        raise ValueError("card_pan must be a string")
    normalized = card_pan.replace(" ", "").replace("-", "").strip()
    if not normalized:
        raise ValueError("card_pan must not be empty")
    if not salt:
        raise ValueError("HMAC salt must not be empty")
    digest = hmac.new(
        salt.encode("utf-8"),
        normalized.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()[:16]
    return f"tok_{digest}"


def is_valid_card_token(value: Any) -> bool:
    """Return True if value conforms to the `tok_<16hex>` tokenized format."""
    return isinstance(value, str) and bool(_TOKEN_PATTERN.match(value))


def mask_ipv4_subnet(ip_addr: str | None) -> str | None:
    """Mask an IPv4 address to its /24 network prefix (`a.b.c.0/24`)."""
    if ip_addr is None or ip_addr == "":
        return None
    if not isinstance(ip_addr, str):
        raise ValueError("ip_addr must be a string or None")
    parsed = ipaddress.IPv4Address(ip_addr.strip())
    octets = str(parsed).split(".")
    return f"{octets[0]}.{octets[1]}.{octets[2]}.0/24"


def sanitize_payment_event(
    event: Mapping[str, Any],
    salt: str = DEFAULT_PII_SALT,
) -> dict[str, Any]:
    """Produce a Silver-safe copy with `card_pan` tokenized and `client_ip` masked to /24."""
    raw_pan = event.get("card_pan")
    if not isinstance(raw_pan, str) or not raw_pan.strip():
        raise ValueError("Cannot sanitize payment event without non-empty card_pan")

    sanitized: dict[str, Any] = {}
    for key, val in event.items():
        if key in ("card_pan", "client_ip"):
            continue
        sanitized[key] = val

    sanitized["card_token"] = tokenize_pan(raw_pan, salt=salt)
    sanitized["client_ip_subnet"] = mask_ipv4_subnet(event.get("client_ip"))
    return sanitized


def scan_for_raw_pan(records_or_values: Iterable[Any]) -> list[str]:
    """Scan strings, mappings, or tuples for 12-19 digit raw PAN sequences."""
    hits: list[str] = []
    for item in records_or_values:
        if isinstance(item, Mapping):
            for key, val in item.items():
                if key == "card_pan" and val is not None:
                    hits.append(str(val))
                elif isinstance(val, str):
                    hits.extend(_RAW_PAN_PATTERN.findall(val))
        elif isinstance(item, (list, tuple)):
            for val in item:
                if isinstance(val, str):
                    hits.extend(_RAW_PAN_PATTERN.findall(val))
        elif isinstance(item, str):
            hits.extend(_RAW_PAN_PATTERN.findall(item))
    return hits

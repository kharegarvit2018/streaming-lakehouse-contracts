"""YAML data contracts, schema evolution registry, and Dead-Letter Queue (DLQ) contract gate."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

from lakectl.pii import (
    HARD_STRING_CAP,
    MAX_IDENTIFIER_DIGITS,
    NAMED_FORMATS,
    _TIMESTAMP_SAFE,
    contains_pan,
    luhn_valid,
    mask_ip_subnet,
    normalize_text,
    redact_payload,
    resolve_pan_key,
    scrub_pan_text,
)

MAX_AMOUNT_MINOR = 10_000_000_000  # 1e8 major units; keeps minor-unit products in BIGINT and the bound below 12 digits
MAX_PAYLOAD_DEPTH = 8  # contract events are flat; 8 levels is generous and bounds every recursive consumer
MAX_PAYLOAD_NODES = 2_000
MAX_PAYLOAD_BYTES = 64 * 1024  # characters/bytes across all keys and string values
IDENTIFIER_FIELDS: frozenset[str] = frozenset({"payment_id", "merchant_id", "corridor"})
SUPPORTED_CURRENCIES: frozenset[str] = frozenset({"AED", "INR", "EUR", "GBP", "USD", "SGD"})
VALID_COMPATIBILITY_MODES: frozenset[str] = frozenset({"BACKWARD", "FORWARD", "FULL"})


def parse_iso_utc(ts_value: str) -> datetime:
    """Parse an ISO-8601 timestamp string into a timezone-aware UTC datetime."""
    if not isinstance(ts_value, str) or not ts_value.strip():
        raise ValueError("Timestamp must be a non-empty string")
    normalized = ts_value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    try:
        return dt.astimezone(timezone.utc)
    except OverflowError as exc:
        raise ValueError(f"Timestamp out of supported range: {exc}") from exc


def inspect_payload(payload: Any) -> str | None:
    """Iteratively check nesting depth, node count and total size; return a reject code or None. Never recurses."""
    stack: list[tuple[Any, int]] = [(payload, 1)]
    nodes = size = 0
    while stack:
        node, depth = stack.pop()
        if depth > MAX_PAYLOAD_DEPTH:
            return "PAYLOAD_TOO_DEEP"
        nodes += 1
        if nodes > MAX_PAYLOAD_NODES:
            return "PAYLOAD_TOO_LARGE"
        if isinstance(node, Mapping):
            for key, val in node.items():
                size += len(key) if isinstance(key, (str, bytes)) else 8
                stack.append((val, depth + 1))
        elif isinstance(node, (list, tuple, set, frozenset)):
            stack.extend((item, depth + 1) for item in node)
        elif isinstance(node, (str, bytes, bytearray)):
            size += len(node)
        if size > MAX_PAYLOAD_BYTES:
            return "PAYLOAD_TOO_LARGE"
    return None


def format_iso_utc(dt: datetime) -> str:
    """Canonical `YYYY-MM-DDTHH:MM:SS[.ffffff]Z` rendering of an aware UTC datetime."""
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class FieldSpec:
    """Column specification within a declarative YAML data contract."""

    name: str
    field_type: str
    required: bool = True
    non_empty: bool = False
    pii: bool = False
    min_value: float | int | None = None
    max_value: float | int | None = None
    min_length: int | None = None
    max_length: int | None = None
    enum: tuple[str, ...] | None = None
    default: Any = None
    has_default: bool = False
    description: str = ""
    luhn: bool = False
    format: str | None = None
    min_ts: str | None = None
    max_ts: str | None = None
    max_future_skew_sec: int | None = None
    max_age_sec: int | None = None


@dataclass(frozen=True)
class DataContract:
    """Versioned schema and semantic SLA contract for a streaming dataset."""

    name: str
    domain: str
    version: int
    compatibility: str
    owner: str
    sla: dict[str, Any]
    fields: tuple[FieldSpec, ...]

    @property
    def field_map(self) -> dict[str, FieldSpec]:
        return {spec.name: spec for spec in self.fields}


@dataclass(frozen=True)
class CompatibilityResult:
    """Outcome of checking schema compatibility between two contract versions."""

    compatible: bool
    mode: str
    old_version: int
    new_version: int
    violations: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class DLQRecord:
    """Quarantined record emitted when an incoming event breaches a data contract."""

    payment_id: str | None
    error_code: str
    rule: str
    reason: str
    raw_payload: dict[str, Any]
    quarantined_at: str


@dataclass(frozen=True)
class ValidationResult:
    """Result returned by `ContractGate.validate`."""

    valid: bool
    event: dict[str, Any] | None = None
    dlq_record: DLQRecord | None = None


def default_contracts_dir() -> Path:
    """Locate the repository `contracts/` directory relative to the package root."""
    return Path(__file__).resolve().parents[2] / "contracts"


def load_contract(path: str | Path) -> DataContract:
    """Load and validate a YAML data contract file."""
    contract_path = Path(path)
    raw = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or "contract" not in raw:
        raise ValueError(f"Malformed contract file: {contract_path}")

    body = raw["contract"]
    specs: list[FieldSpec] = []
    for item in body.get("fields", []):
        has_default = "default" in item
        enum_vals = tuple(str(v) for v in item["enum"]) if "enum" in item else None
        specs.append(
            FieldSpec(
                name=str(item["name"]),
                field_type=str(item["type"]).lower(),
                required=bool(item.get("required", True)),
                non_empty=bool(item.get("non_empty", False)),
                pii=bool(item.get("pii", False)),
                min_value=item.get("min"),
                max_value=item.get("max"),
                min_length=item.get("min_length"),
                max_length=item.get("max_length"),
                enum=enum_vals,
                default=item.get("default"),
                has_default=has_default,
                description=str(item.get("description", "")),
                luhn=bool(item.get("luhn", False)),
                format=str(item["format"]).lower() if "format" in item else None,
                min_ts=str(item["min_ts"]) if "min_ts" in item else None,
                max_ts=str(item["max_ts"]) if "max_ts" in item else None,
                max_future_skew_sec=item.get("max_future_skew_sec"),
                max_age_sec=item.get("max_age_sec"),
            )
        )

    return DataContract(
        name=str(body["name"]),
        domain=str(body.get("domain", "AegisPay Global Clearing")),
        version=int(body["version"]),
        compatibility=str(body.get("compatibility", "BACKWARD")).upper(),
        owner=str(body.get("owner", "clearing-platform")),
        sla=dict(body.get("sla", {})),
        fields=tuple(specs),
    )


def _is_widening_compatible(old_type: str, new_type: str) -> bool:
    if old_type == new_type:
        return True
    return old_type == "int" and new_type == "float"


class SchemaRegistry:
    """Local schema evolution registry enforcing BACKWARD, FORWARD, and FULL compatibility."""

    def __init__(self) -> None:
        self._contracts: dict[tuple[str, int], DataContract] = {}

    def register(self, contract: DataContract, enforce_compatibility: bool = True) -> CompatibilityResult | None:
        """Register a contract version, optionally validating compatibility against the latest prior version."""
        prior_versions = sorted(
            ver for (name, ver) in self._contracts if name == contract.name and ver < contract.version
        )
        result: CompatibilityResult | None = None
        if enforce_compatibility and prior_versions:
            prev_contract = self._contracts[(contract.name, prior_versions[-1])]
            result = self.check_compatibility(prev_contract, contract, mode=contract.compatibility)
            if not result.compatible:
                joined = "; ".join(result.violations)
                raise ValueError(
                    f"Contract {contract.name} v{contract.version} violates {contract.compatibility} "
                    f"compatibility with v{prev_contract.version}: {joined}"
                )
        self._contracts[(contract.name, contract.version)] = contract
        return result

    def get(self, name: str, version: int) -> DataContract:
        key = (name, version)
        if key not in self._contracts:
            raise KeyError(f"Contract {name} v{version} is not registered")
        return self._contracts[key]

    @classmethod
    def from_directory(cls, contracts_dir: str | Path | None = None) -> dict[str, DataContract]:
        """Load all YAML contracts in a directory keyed by file stem (e.g. `payment_event.v1`)."""
        directory = Path(contracts_dir) if contracts_dir is not None else default_contracts_dir()
        loaded: dict[str, DataContract] = {}
        for yaml_file in sorted(directory.glob("*.yaml")):
            loaded[yaml_file.stem] = load_contract(yaml_file)
        return loaded

    @staticmethod
    def check_compatibility(
        old_contract: DataContract,
        new_contract: DataContract,
        mode: str = "BACKWARD",
    ) -> CompatibilityResult:
        """Verify schema evolution compatibility between `old_contract` and `new_contract`."""
        normalized_mode = mode.upper()
        if normalized_mode not in VALID_COMPATIBILITY_MODES:
            raise ValueError(f"Unsupported compatibility mode: {mode}")

        violations: list[str] = []
        old_fields = old_contract.field_map
        new_fields = new_contract.field_map

        check_backward = normalized_mode in ("BACKWARD", "FULL")
        check_forward = normalized_mode in ("FORWARD", "FULL")

        if check_backward:
            for name, old_spec in old_fields.items():
                if name not in new_fields:
                    violations.append(
                        f"FIELD_REMOVED: Field '{name}' from v{old_contract.version} was dropped or renamed "
                        f"in v{new_contract.version}"
                    )
                    continue
                new_spec = new_fields[name]
                if not _is_widening_compatible(old_spec.field_type, new_spec.field_type):
                    violations.append(
                        f"TYPE_CHANGED: Field '{name}' changed from '{old_spec.field_type}' "
                        f"to incompatible '{new_spec.field_type}'"
                    )
                if not old_spec.required and new_spec.required and not new_spec.has_default:
                    violations.append(
                        f"NULLABILITY_NARROWED: Optional field '{name}' promoted to required without default"
                    )
                if old_spec.enum is not None and new_spec.enum is not None:
                    removed_symbols = set(old_spec.enum) - set(new_spec.enum)
                    if removed_symbols:
                        violations.append(
                            f"ENUM_NARROWED: Field '{name}' removed enum symbols {sorted(removed_symbols)}"
                        )

            for name, new_spec in new_fields.items():
                if name not in old_fields and new_spec.required and not new_spec.has_default:
                    violations.append(
                        f"REQUIRED_FIELD_ADDED: Field '{name}' added as required without default "
                        f"in v{new_contract.version}"
                    )

        if check_forward:
            for name, old_spec in old_fields.items():
                if name not in new_fields and old_spec.required and not old_spec.has_default:
                    violations.append(
                        f"REQUIRED_FIELD_REMOVED_FORWARD: Required field '{name}' cannot be dropped in {normalized_mode} mode"
                    )
            for name, new_spec in new_fields.items():
                if name in old_fields:
                    old_spec = old_fields[name]
                    if new_spec.enum is not None and old_spec.enum is not None:
                        added_symbols = set(new_spec.enum) - set(old_spec.enum)
                        if added_symbols:
                            violations.append(
                                f"ENUM_EXPANDED_FORWARD: Field '{name}' added enum symbols {sorted(added_symbols)}"
                            )

        return CompatibilityResult(
            compatible=len(violations) == 0,
            mode=normalized_mode,
            old_version=old_contract.version,
            new_version=new_contract.version,
            violations=violations,
        )


def _fmt_number(value: Any) -> str:
    """Render a number for a reason string without ever printing a long digit run."""
    text = str(value)
    return text if len(text) <= MAX_IDENTIFIER_DIGITS + 1 else f"<{len(text.lstrip('-'))}-digit number>"


class ContractGate:
    """Ingress gate validating schema + business invariants; breaches are quarantined with PAN-safe payloads.

    Structural PAN defence: every identifier-like field has a strict ASCII format (`NAMED_FORMATS`) that cannot hold
    a card number, the identifier fields together hold at most 12 digits, strings are length-capped before any
    normalisation, NFKC-normalised with invisible characters removed, and undeclared fields reject the whole event.
    A Luhn check on the digit projection remains as a second layer for fields without a format.

    `clock` is the processing clock (wall clock by default, injectable); relative `event_ts` bounds are always
    enforced against it. `backfill_max_age_sec` relaxes only the *age* bound for replaying old data; the future
    bound stays.
    """

    def __init__(
        self,
        pii_key: str | None = None,
        clock: Callable[[], datetime] | None = None,
        backfill_max_age_sec: int | None = None,
    ) -> None:
        self.dlq: list[DLQRecord] = []
        self._pii_key, self.pii_key_source = resolve_pan_key(pii_key)
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._backfill_max_age_sec = backfill_max_age_sec

    def validate(
        self,
        event: Mapping[str, Any],
        contract: DataContract,
        now: datetime | None = None,
    ) -> ValidationResult:
        """Validate `event` against `contract`; quarantine violations as `DLQRecord`.

        `now` overrides the gate's clock. Payloads that are too deep or too large are rejected first, then events
        with undeclared fields (UNKNOWN_FIELD). A rejected value is never copied into the DLQ unless it fits its
        field's strict format (otherwise only the field name and length are kept).
        """
        now = now if now is not None else self._clock()
        oversize = inspect_payload(event)
        if oversize is not None:
            return self._reject(
                event=event if isinstance(event, Mapping) else {},
                error_code=oversize,
                rule="payload:limits",
                reason=f"Payload exceeds limits (depth {MAX_PAYLOAD_DEPTH}, {MAX_PAYLOAD_NODES} nodes, {MAX_PAYLOAD_BYTES} bytes)",
            )
        if not isinstance(event, Mapping):
            return self._reject(
                event={},
                error_code="INVALID_PAYLOAD",
                rule="payload:mapping",
                reason="Event payload must be a JSON object/mapping",
            )

        known = contract.field_map
        unknown = [k for k in event if k not in known]
        if unknown:
            return self._reject(
                event=event,
                error_code="UNKNOWN_FIELD",
                rule="payload:undeclared_fields",
                reason=f"{len(unknown)} field(s) not declared in contract v{contract.version}",
            )

        normalized: dict[str, Any] = {}
        for spec in contract.fields:
            present = spec.name in event and event[spec.name] is not None
            if not present:
                if spec.required:
                    if spec.has_default:
                        normalized[spec.name] = spec.default
                        continue
                    return self._reject(
                        event=event,
                        error_code="MISSING_REQUIRED_FIELD",
                        rule=f"{spec.name}:required",
                        reason=f"Required field '{spec.name}' is missing or null",
                    )
                continue

            value = event[spec.name]
            normalized[spec.name] = value
            raw_len = len(value) if isinstance(value, (str, bytes, bytearray)) else 0
            type_err = self._validate_type(spec, value)
            if type_err is not None:
                code, reason = type_err
                return self._reject(
                    event=event, error_code=code, rule=f"{spec.name}:type={spec.field_type}", reason=reason,
                    withhold={spec.name: raw_len} if isinstance(value, str) else None,
                )

            if spec.field_type == "float" and isinstance(value, int) and not isinstance(value, bool):
                value = float(value)
                normalized[spec.name] = value

            if spec.field_type == "string":
                err = self._check_string(spec, value, normalized)
                if err is not None:
                    return self._reject(
                        event=event, error_code=err[0], rule=err[1], reason=err[2], withhold={spec.name: raw_len}
                    )
                value = normalized[spec.name]

            if spec.field_type == "timestamp":
                err = self._check_timestamp(spec, value, now, normalized)
                if err is not None:
                    return self._reject(
                        event=event, error_code=err[0], rule=err[1], reason=err[2], withhold={spec.name: raw_len}
                    )

            if spec.name == "currency" and value not in SUPPORTED_CURRENCIES:
                return self._reject(
                    event=event,
                    error_code="INVALID_CURRENCY",
                    rule="currency:iso4217",
                    reason="Unsupported ISO-4217 clearing currency",
                )

            if spec.enum is not None and value not in spec.enum:
                err_code = "INVALID_CURRENCY" if spec.name == "currency" else "INVALID_ENUM"
                return self._reject(
                    event=event,
                    error_code=err_code,
                    rule=f"{spec.name}:enum",
                    reason=f"Value for '{spec.name}' not in allowed set {list(spec.enum)}",
                )

            if spec.min_value is not None and isinstance(value, (int, float)) and value < spec.min_value:
                return self._reject(
                    event=event,
                    error_code="VALUE_OUT_OF_RANGE",
                    rule=f"{spec.name}:min={spec.min_value}",
                    reason=f"Field '{spec.name}' value {_fmt_number(value)} violates minimum {spec.min_value}",
                )

            if spec.max_value is not None and isinstance(value, (int, float)) and value > spec.max_value:
                return self._reject(
                    event=event,
                    error_code="VALUE_OUT_OF_RANGE",
                    rule=f"{spec.name}:max={spec.max_value}",
                    reason=f"Field '{spec.name}' value {_fmt_number(value)} violates maximum {spec.max_value}",
                )

        digits = sum(ch.isdigit() for name in IDENTIFIER_FIELDS for ch in str(normalized.get(name, "")))
        if digits > MAX_IDENTIFIER_DIGITS:
            return self._reject(
                event=event,
                error_code="INVALID_FORMAT",
                rule="identifiers:digit_budget",
                reason=f"INVALID_FORMAT: identifier fields together hold {digits} digits (limit {MAX_IDENTIFIER_DIGITS})",
                withhold={name: len(str(normalized.get(name, ""))) for name in IDENTIFIER_FIELDS},
            )
        return ValidationResult(valid=True, event=normalized, dlq_record=None)

    @staticmethod
    def _check_string(spec: FieldSpec, value: str, normalized: dict[str, Any]) -> tuple[str, str, str] | None:
        if len(value) > HARD_STRING_CAP:  # first: no normalisation or regex ever runs on an oversize string
            return (
                "STRING_LENGTH_VIOLATION",
                f"{spec.name}:hard_cap={HARD_STRING_CAP}",
                f"Field '{spec.name}' length {len(value)} > {HARD_STRING_CAP}",
            )
        cleaned = normalize_text(value)
        if not cleaned.isascii():
            return (
                "INVALID_FORMAT",
                f"{spec.name}:ascii",
                f"INVALID_FORMAT:{spec.name} contains non-ASCII characters after normalisation (length {len(value)})",
            )
        stripped = cleaned.strip()
        if (spec.non_empty or spec.name in IDENTIFIER_FIELDS) and not stripped:
            return ("EMPTY_IDENTIFIER", f"{spec.name}:non_empty", f"String field '{spec.name}' must not be empty or whitespace")
        if spec.min_length is not None and len(stripped) < spec.min_length:
            return (
                "STRING_LENGTH_VIOLATION",
                f"{spec.name}:min_length={spec.min_length}",
                f"Field '{spec.name}' length {len(stripped)} < {spec.min_length}",
            )
        if spec.max_length is not None and len(stripped) > spec.max_length:
            return (
                "STRING_LENGTH_VIOLATION",
                f"{spec.name}:max_length={spec.max_length}",
                f"Field '{spec.name}' length {len(stripped)} > {spec.max_length}",
            )
        if spec.name in IDENTIFIER_FIELDS:
            # Identifier policy: surrounding whitespace is stripped; payment ids are case-insensitive (upper-cased).
            stripped = stripped.upper() if spec.name == "payment_id" else stripped
        rule = NAMED_FORMATS.get(spec.format or "")
        if rule is not None:
            if len(stripped) > rule.max_len or not rule.pattern.fullmatch(stripped):
                return (
                    "INVALID_FORMAT",
                    f"{spec.name}:format={spec.format}",
                    f"INVALID_FORMAT:{spec.name} must be {rule.description} (length {len(value)})",
                )
        elif spec.luhn:
            compact = stripped.replace(" ", "").replace("-", "")
            if not (compact.isascii() and compact.isdigit()):
                return ("INVALID_PAN_FORMAT", f"{spec.name}:digits", f"Field '{spec.name}' must contain digits only")
            if not luhn_valid(compact):
                return ("PAN_LUHN_FAIL", f"{spec.name}:luhn", f"Field '{spec.name}' fails the Luhn checksum")
        elif spec.format == "ip":
            try:
                mask_ip_subnet(stripped)
            except ValueError:
                return ("INVALID_IP", f"{spec.name}:format=ip", f"Field '{spec.name}' is not a valid IPv4/IPv6 address")
        elif spec.enum is None and contains_pan(stripped):
            return ("PAN_LIKE_VALUE", f"{spec.name}:no_pan_like", f"Field '{spec.name}' hides a Luhn-valid PAN-like digit run")
        normalized[spec.name] = stripped
        return None

    def _check_timestamp(
        self,
        spec: FieldSpec,
        value: str,
        now: datetime,
        normalized: dict[str, Any],
    ) -> tuple[str, str, str] | None:
        dt = parse_iso_utc(normalize_text(value).strip())
        normalized[spec.name] = format_iso_utc(dt)
        if spec.min_ts is not None and dt < parse_iso_utc(spec.min_ts):
            return ("EVENT_TS_OUT_OF_RANGE", f"{spec.name}:min_ts={spec.min_ts}", f"Field '{spec.name}' is before {spec.min_ts}")
        if spec.max_ts is not None and dt > parse_iso_utc(spec.max_ts):
            return ("EVENT_TS_OUT_OF_RANGE", f"{spec.name}:max_ts={spec.max_ts}", f"Field '{spec.name}' is after {spec.max_ts}")
        if spec.max_future_skew_sec is not None and dt > now + timedelta(seconds=spec.max_future_skew_sec):
            return (
                "EVENT_TS_IMPLAUSIBLE",
                f"{spec.name}:max_future_skew_sec={spec.max_future_skew_sec}",
                f"Field '{spec.name}' is more than {spec.max_future_skew_sec}s ahead of the processing clock",
            )
        max_age = self._backfill_max_age_sec if self._backfill_max_age_sec is not None else spec.max_age_sec
        if max_age is not None and dt < now - timedelta(seconds=max_age):
            return (
                "EVENT_TS_IMPLAUSIBLE",
                f"{spec.name}:max_age_sec={max_age}",
                f"Field '{spec.name}' is more than {max_age}s older than the processing clock",
            )
        return None

    @staticmethod
    def _validate_type(spec: FieldSpec, value: Any) -> tuple[str, str] | None:
        ftype = spec.field_type
        if ftype == "string":
            if not isinstance(value, str):
                return ("INVALID_TYPE", f"Field '{spec.name}' expected string, got {type(value).__name__}")
        elif ftype == "int":
            if not isinstance(value, int) or isinstance(value, bool):
                return ("INVALID_TYPE", f"Field '{spec.name}' expected int, got {type(value).__name__}")
        elif ftype == "float":
            if not isinstance(value, (int, float)) or isinstance(value, bool) or not math.isfinite(float(value)):
                return ("INVALID_TYPE", f"Field '{spec.name}' expected a finite float, got {type(value).__name__}")
        elif ftype == "bool":
            if not isinstance(value, bool):
                return ("INVALID_TYPE", f"Field '{spec.name}' expected bool, got {type(value).__name__}")
        elif ftype == "timestamp":
            bad = f"Field '{spec.name}' is not a valid ISO-8601 timestamp"
            if not isinstance(value, str) or len(value) > 40:
                return ("INVALID_TIMESTAMP", bad)
            cleaned = normalize_text(value).strip()
            if not (cleaned.isascii() and _TIMESTAMP_SAFE.fullmatch(cleaned)):
                return ("INVALID_TIMESTAMP", bad)
            try:
                parse_iso_utc(cleaned)
            except (ValueError, TypeError):
                return ("INVALID_TIMESTAMP", bad)
        return None

    def quarantine_exception(self, event: Any, exc: BaseException, stage: str) -> DLQRecord:
        """Route an event whose processing raised to the DLQ so the run continues. Cannot raise."""
        try:
            self._reject(
                event=event if isinstance(event, Mapping) else {},
                error_code="PROCESSING_ERROR",
                rule=f"{stage}:exception",
                reason=f"{type(exc).__name__}: {str(exc)[:200]}",
            )
            return self.dlq[-1]
        except BaseException:  # noqa: BLE001 - last line of defence: fall back to a minimal, safe record
            pid: str | None = None
            try:
                raw = event.get("payment_id") if isinstance(event, Mapping) else None
                if isinstance(raw, str):
                    candidate = normalize_text(raw[:HARD_STRING_CAP]).strip().upper()
                    rule = NAMED_FORMATS["payment_id"]
                    if len(candidate) <= rule.max_len and rule.pattern.fullmatch(candidate):
                        pid = candidate
            except BaseException:  # noqa: BLE001
                pid = None
            record = DLQRecord(
                payment_id=pid,
                error_code="PROCESSING_ERROR",
                rule=f"{stage}:exception",
                reason=type(exc).__name__,
                raw_payload={"_payload": "<unredactable>"},
                quarantined_at=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            )
            self.dlq.append(record)
            return record

    def _reject(
        self,
        event: Mapping[str, Any],
        error_code: str,
        rule: str,
        reason: str,
        withhold: Mapping[str, int] | None = None,
    ) -> ValidationResult:
        payload = redact_payload(event, self._pii_key, withhold=withhold)
        raw_pid = payload.get("payment_id")
        payment_id = raw_pid if isinstance(raw_pid, str) and not raw_pid.startswith("<") else None
        dlq_rec = DLQRecord(
            payment_id=payment_id,
            error_code=error_code,
            rule=rule,
            reason=scrub_pan_text(reason[:500]),
            raw_payload=payload,
            quarantined_at=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        )
        self.dlq.append(dlq_rec)
        return ValidationResult(valid=False, event=None, dlq_record=dlq_rec)

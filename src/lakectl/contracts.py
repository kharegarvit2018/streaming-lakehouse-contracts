"""YAML data contracts, schema evolution registry, and Dead-Letter Queue (DLQ) contract gate."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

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
    return dt.astimezone(timezone.utc)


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


class ContractGate:
    """Streaming ingress gate validating schema + business invariants and routing breaches to DLQ."""

    def __init__(self) -> None:
        self.dlq: list[DLQRecord] = []

    def validate(self, event: Mapping[str, Any], contract: DataContract) -> ValidationResult:
        """Validate `event` against `contract`; quarantine violations as `DLQRecord`."""
        if not isinstance(event, Mapping):
            return self._reject(
                event={},
                error_code="INVALID_PAYLOAD",
                rule="payload:mapping",
                reason="Event payload must be a JSON object/mapping",
            )

        normalized: dict[str, Any] = dict(event)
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
            type_err = self._validate_type(spec, value)
            if type_err is not None:
                code, reason = type_err
                return self._reject(event=event, error_code=code, rule=f"{spec.name}:type={spec.field_type}", reason=reason)

            if spec.field_type == "float" and isinstance(value, int) and not isinstance(value, bool):
                value = float(value)
                normalized[spec.name] = value

            if spec.field_type == "string":
                if (spec.non_empty or spec.name in ("payment_id", "merchant_id", "corridor")) and not value.strip():
                    return self._reject(
                        event=event,
                        error_code="EMPTY_IDENTIFIER",
                        rule=f"{spec.name}:non_empty",
                        reason=f"String field '{spec.name}' must not be empty or whitespace",
                    )
                if spec.min_length is not None and len(value.strip()) < spec.min_length:
                    return self._reject(
                        event=event,
                        error_code="STRING_LENGTH_VIOLATION",
                        rule=f"{spec.name}:min_length={spec.min_length}",
                        reason=f"Field '{spec.name}' length {len(value.strip())} < {spec.min_length}",
                    )
                if spec.max_length is not None and len(value.strip()) > spec.max_length:
                    return self._reject(
                        event=event,
                        error_code="STRING_LENGTH_VIOLATION",
                        rule=f"{spec.name}:max_length={spec.max_length}",
                        reason=f"Field '{spec.name}' length {len(value.strip())} > {spec.max_length}",
                    )

            if spec.name == "currency" and value not in SUPPORTED_CURRENCIES:
                return self._reject(
                    event=event,
                    error_code="INVALID_CURRENCY",
                    rule="currency:iso4217",
                    reason=f"Unsupported ISO-4217 clearing currency '{value}'",
                )

            if spec.enum is not None and value not in spec.enum:
                err_code = "INVALID_CURRENCY" if spec.name == "currency" else "INVALID_ENUM"
                return self._reject(
                    event=event,
                    error_code=err_code,
                    rule=f"{spec.name}:enum",
                    reason=f"Value '{value}' for '{spec.name}' not in allowed set {list(spec.enum)}",
                )

            if spec.min_value is not None and isinstance(value, (int, float)) and value < spec.min_value:
                return self._reject(
                    event=event,
                    error_code="VALUE_OUT_OF_RANGE",
                    rule=f"{spec.name}:min={spec.min_value}",
                    reason=f"Field '{spec.name}' value {value} violates minimum {spec.min_value}",
                )

            if spec.max_value is not None and isinstance(value, (int, float)) and value > spec.max_value:
                return self._reject(
                    event=event,
                    error_code="VALUE_OUT_OF_RANGE",
                    rule=f"{spec.name}:max={spec.max_value}",
                    reason=f"Field '{spec.name}' value {value} violates maximum {spec.max_value}",
                )

        return ValidationResult(valid=True, event=normalized, dlq_record=None)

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
                return ("INVALID_TYPE", f"Field '{spec.name}' expected finite float, got {value!r}")
        elif ftype == "bool":
            if not isinstance(value, bool):
                return ("INVALID_TYPE", f"Field '{spec.name}' expected bool, got {type(value).__name__}")
        elif ftype == "timestamp":
            try:
                parse_iso_utc(value)
            except (ValueError, TypeError) as exc:
                return ("INVALID_TIMESTAMP", f"Field '{spec.name}' has invalid ISO-8601 timestamp: {exc}")
        return None

    def _reject(
        self,
        event: Mapping[str, Any],
        error_code: str,
        rule: str,
        reason: str,
    ) -> ValidationResult:
        raw_pid = event.get("payment_id")
        payment_id = str(raw_pid) if isinstance(raw_pid, str) and raw_pid.strip() else None
        dlq_rec = DLQRecord(
            payment_id=payment_id,
            error_code=error_code,
            rule=rule,
            reason=reason,
            raw_payload=dict(event),
            quarantined_at=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        )
        self.dlq.append(dlq_rec)
        return ValidationResult(valid=False, event=None, dlq_record=dlq_rec)

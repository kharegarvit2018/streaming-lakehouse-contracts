"""Unit tests for YAML data contracts, schema evolution compatibility, DLQ routing, and PII guards."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from lakectl.contracts import (
    ContractGate,
    DataContract,
    FieldSpec,
    SchemaRegistry,
    load_contract,
    parse_iso_utc,
)
from lakectl.pii import (
    is_valid_card_token,
    mask_ipv4_subnet,
    sanitize_payment_event,
    scan_for_raw_pan,
    tokenize_pan,
)


def test_contracts_metadata_and_backward_evolution(contracts_map: dict[str, DataContract]) -> None:
    v1 = contracts_map["payment_event.v1"]
    v2 = contracts_map["payment_event.v2"]
    v3 = contracts_map["payment_event.v3_breaking"]

    assert v1.domain == "AegisPay Global Clearing"
    assert v1.sla["allowed_lateness_sec"] == 120
    assert v1.field_map["card_pan"].pii is True

    res_v2 = SchemaRegistry.check_compatibility(v1, v2, mode="BACKWARD")
    assert res_v2.compatible is True
    assert res_v2.violations == []

    res_v3 = SchemaRegistry.check_compatibility(v1, v3, mode="BACKWARD")
    assert res_v3.compatible is False
    joined = " | ".join(res_v3.violations)
    assert "amount_minor" in joined
    assert "corridor" in joined
    assert "amount_cents" in joined


def test_schema_registry_registration_and_compatibility_modes(
    contracts_map: dict[str, DataContract],
    tmp_path: Path,
) -> None:
    v1 = contracts_map["payment_event.v1"]
    v2 = contracts_map["payment_event.v2"]
    v3 = contracts_map["payment_event.v3_breaking"]

    reg = SchemaRegistry()
    assert reg.register(v1) is None
    compat = reg.register(v2)
    assert compat is not None and compat.compatible is True
    assert reg.get("payment_event", 2).version == 2

    with pytest.raises(KeyError):
        reg.get("payment_event", 99)

    with pytest.raises(ValueError, match="violates BACKWARD compatibility"):
        reg.register(v3)

    with pytest.raises(ValueError, match="Unsupported compatibility mode"):
        SchemaRegistry.check_compatibility(v1, v2, mode="INVALID_MODE")

    # Test type narrowing, nullability narrowing, enum narrowing, and FORWARD/FULL rules
    old_custom = DataContract(
        name="custom",
        domain="AegisPay Global Clearing",
        version=1,
        compatibility="FULL",
        owner="team",
        sla={},
        fields=(
            FieldSpec(name="id", field_type="int", required=True),
            FieldSpec(name="opt_col", field_type="string", required=False),
            FieldSpec(name="state", field_type="string", required=True, enum=("A", "B")),
        ),
    )
    widened_ok = DataContract(
        name="custom",
        domain="AegisPay Global Clearing",
        version=2,
        compatibility="BACKWARD",
        owner="team",
        sla={},
        fields=(
            FieldSpec(name="id", field_type="float", required=True),
            FieldSpec(name="opt_col", field_type="string", required=False),
            FieldSpec(name="state", field_type="string", required=True, enum=("A", "B", "C")),
        ),
    )
    assert SchemaRegistry.check_compatibility(old_custom, widened_ok, mode="BACKWARD").compatible is True

    # FULL mode catches enum expansion on forward side
    full_res = SchemaRegistry.check_compatibility(old_custom, widened_ok, mode="FULL")
    assert full_res.compatible is False
    assert any("ENUM_EXPANDED_FORWARD" in v for v in full_res.violations)

    broken_custom = DataContract(
        name="custom",
        domain="AegisPay Global Clearing",
        version=3,
        compatibility="FULL",
        owner="team",
        sla={},
        fields=(
            FieldSpec(name="id", field_type="string", required=True),
            FieldSpec(name="opt_col", field_type="string", required=True),
            FieldSpec(name="state", field_type="string", required=True, enum=("A",)),
        ),
    )
    broken_res = SchemaRegistry.check_compatibility(old_custom, broken_custom, mode="BACKWARD")
    assert broken_res.compatible is False
    assert any("TYPE_CHANGED" in v for v in broken_res.violations)
    assert any("NULLABILITY_NARROWED" in v for v in broken_res.violations)
    assert any("ENUM_NARROWED" in v for v in broken_res.violations)

    fwd_drop = DataContract(
        name="custom",
        domain="AegisPay Global Clearing",
        version=4,
        compatibility="FORWARD",
        owner="team",
        sla={},
        fields=(FieldSpec(name="opt_col", field_type="string", required=False),),
    )
    fwd_res = SchemaRegistry.check_compatibility(old_custom, fwd_drop, mode="FORWARD")
    assert fwd_res.compatible is False
    assert any("REQUIRED_FIELD_REMOVED_FORWARD" in v for v in fwd_res.violations)

    bad_yaml = tmp_path / "bad.yaml"
    bad_yaml.write_text("not_a_contract: true\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Malformed contract file"):
        load_contract(bad_yaml)


def test_contract_gate_validation_and_dlq_routing(
    contracts_map: dict[str, DataContract],
    sample_valid_event: dict[str, Any],
) -> None:
    v2 = contracts_map["payment_event.v2"]
    gate = ContractGate(clock=lambda: datetime(2026, 6, 1, 1, 15, 30, tzinfo=timezone.utc))

    # Valid v2 event with int risk score coerced to float and naive timestamp normalized
    valid_v2 = {
        **sample_valid_event,
        "event_ts": "2026-06-01T01:15:30",
        "sca_3ds_status": "CHALLENGE",
        "device_risk_score": 1,
    }
    res = gate.validate(valid_v2, v2)
    assert res.valid is True
    assert res.event is not None
    assert isinstance(res.event["device_risk_score"], float)

    # Default value population + bool type validation on custom contract
    bool_contract = DataContract(
        name="flag_test",
        domain="AegisPay Global Clearing",
        version=1,
        compatibility="BACKWARD",
        owner="team",
        sla={},
        fields=(
            FieldSpec(name="payment_id", field_type="string", required=True, non_empty=True),
            FieldSpec(name="is_settled", field_type="bool", required=True, default=False, has_default=True),
        ),
    )
    res_def = gate.validate({"payment_id": "P-1"}, bool_contract)
    assert res_def.valid is True and res_def.event is not None
    assert res_def.event["is_settled"] is False
    assert gate.validate({"payment_id": "P-1", "is_settled": "yes"}, bool_contract).valid is False

    # Exhaustive DLQ rejection cases
    invalid_cases: list[tuple[Any, str]] = [
        ("not-a-dict", "INVALID_PAYLOAD"),
        ({k: v for k, v in sample_valid_event.items() if k != "merchant_id"}, "MISSING_REQUIRED_FIELD"),
        ({**sample_valid_event, "amount_minor": True}, "INVALID_TYPE"),
        ({**sample_valid_event, "corridor": 999}, "INVALID_TYPE"),
        ({**sample_valid_event, "device_risk_score": float("nan")}, "INVALID_TYPE"),
        ({**sample_valid_event, "event_ts": "not-a-timestamp"}, "INVALID_TIMESTAMP"),
        ({**sample_valid_event, "event_ts": ""}, "INVALID_TIMESTAMP"),
        ({**sample_valid_event, "merchant_id": "   "}, "EMPTY_IDENTIFIER"),
        ({**sample_valid_event, "card_pan": "411122"}, "STRING_LENGTH_VIOLATION"),
        ({**sample_valid_event, "card_pan": "4" * 25}, "STRING_LENGTH_VIOLATION"),
        ({**sample_valid_event, "currency": "CHF"}, "INVALID_CURRENCY"),
        ({**sample_valid_event, "status": "CHARGEBACK"}, "INVALID_ENUM"),
        ({**sample_valid_event, "amount_minor": 0}, "VALUE_OUT_OF_RANGE"),
        ({**sample_valid_event, "device_risk_score": 1.5}, "VALUE_OUT_OF_RANGE"),
    ]

    for bad_payload, expected_code in invalid_cases:
        out = gate.validate(bad_payload, v2)
        assert out.valid is False
        assert out.dlq_record is not None
        assert out.dlq_record.error_code == expected_code

    assert len(gate.dlq) == len(invalid_cases) + 1
    with pytest.raises(ValueError):
        parse_iso_utc("")


def test_pii_tokenization_subnet_masking_and_pan_scanner(sample_valid_event: dict[str, Any]) -> None:
    tok_a = tokenize_pan("4000-0012-3456-7899")
    tok_b = tokenize_pan("4000001234567899")
    assert tok_a == tok_b
    assert is_valid_card_token(tok_a) is True
    assert is_valid_card_token("4000001234567899") is False

    with pytest.raises(ValueError):
        tokenize_pan(12345)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        tokenize_pan("   ")
    with pytest.raises(ValueError):
        tokenize_pan("4000001234567899", key="")

    assert mask_ipv4_subnet("10.24.88.199") == "10.24.88.0/24"
    assert mask_ipv4_subnet(None) is None
    assert mask_ipv4_subnet("") is None
    with pytest.raises(ValueError):
        mask_ipv4_subnet(999)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        mask_ipv4_subnet("not.an.ip")

    sanitized = sanitize_payment_event(sample_valid_event)
    assert "card_pan" not in sanitized
    assert "client_ip" not in sanitized
    assert sanitized["card_token"] == tok_b
    assert sanitized["client_ip_subnet"] == "192.168.15.0/24"

    with pytest.raises(ValueError):
        sanitize_payment_event({"payment_id": "P1"})

    assert scan_for_raw_pan([sanitized]) == []
    assert len(scan_for_raw_pan([sample_valid_event])) == 1
    assert len(scan_for_raw_pan([("P1", "leaked 4000001234567899 here")])) == 1
    assert len(scan_for_raw_pan(["raw 4000001234567899"])) == 1

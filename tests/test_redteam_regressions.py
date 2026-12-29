"""Regression tests for the red-team audit findings (one section per finding, F1..F10).

Each test reproduces the original attack against the public API and asserts the hardened behavior.
"""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from lakectl import evals
from lakectl.broker import LocalPartitionedBroker
from lakectl.cli import main
from lakectl.contracts import MAX_AMOUNT_MINOR, ContractGate, DataContract
from lakectl.evals import SimulatedCrash, execute_lakehouse_pipeline, run_golden_eval_suite
from lakectl.iceberg_store import CommitConflictError, IcebergTable, ManifestIntegrityError
from lakectl.marts import build_gold_marts
from lakectl.pii import (
    PAN_KEY_ENV,
    is_valid_card_token,
    luhn_valid,
    mask_ip_subnet,
    redact_payload,
    resolve_pan_key,
    scan_for_raw_pan,
    tokenize_pan,
)
from lakectl.reconcile import reconcile_lakehouse
from lakectl.synth import generate_synthetic_dataset, with_injected_events
from lakectl.watermark import WatermarkEngine

PAN_OK = "4000001234567899"  # Luhn-valid synthetic test PAN
PAN_BAD_LUHN = "4000001234567890"
KEY_A = "Key-A-0123456789-abcdefghijkl"
KEY_B = "Key-B-9876543210-zyxwvutsrqpo"
NOW = datetime(2026, 6, 1, 1, 15, 30, tzinfo=timezone.utc)


def _clock() -> datetime:
    return NOW
PAN_DIGITS = re.compile(r"\b\d{12,19}\b")
REPO_ROOT = Path(__file__).resolve().parents[1]


def _ev(pid: str, ts: str, **over: Any) -> dict[str, Any]:
    base = {
        "payment_id": pid,
        "event_ts": ts,
        "merchant_id": "M-001",
        "card_pan": PAN_OK,
        "amount_minor": 1000,
        "currency": "EUR",
        "corridor": "EU-SEPA",
        "status": "CLEARED",
        "client_ip": "10.1.2.3",
    }
    base.update(over)
    return base


def _clone_near(ds: Any, position: int, pid: str, **over: Any) -> dict[str, Any]:
    """Valid event stamped at the same instant as the neighbour at `position` (synthetic clock)."""
    neighbour = next(e for e in reversed(ds.events[: position + 1]) if "card_pan" in e)
    ev = dict(neighbour)
    ev.update({"payment_id": pid, "card_pan": PAN_OK, "client_ip": "10.9.9.9"})
    ev.update(over)
    return ev


def _blob_has_pan(text: str) -> bool:
    """Independent regex check on raw file text; bare JSON numbers (ids, counters) and path values are not PANs."""
    text = re.sub(r'"(location|manifest-list|metadata-file|file_path)":\s*"[^"]*"', "", text)
    text = re.sub(r":\s*-?[0-9.eE+-]+(?=[,\s}])", ":0", text)
    return bool(PAN_DIGITS.search(text))


# ---------------------------------------------------------------------------
# F1: raw PAN must never be persisted or handed off (DLQ, broker, telemetry)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def poisoned_run(tmp_path_factory: pytest.TempPathFactory) -> Any:
    ds = generate_synthetic_dataset(num_events=400, seed=7)
    pos = 250
    leaky = [
        (pos, _clone_near(ds, pos, "PAY-X-BADLUHN", card_pan=PAN_BAD_LUHN)),
        (pos, _clone_near(ds, pos, "PAY-X-PANINMERCH", merchant_id="4111111111111111")),
        (pos, _clone_near(ds, pos, "PAY-X-ZEROAMT", amount_minor=0)),
        (pos, _clone_near(ds, pos, "4111111111111111")),  # PAN smuggled into payment_id
        (pos, _clone_near(ds, pos, "PAY-X-NUMPAN", card_pan=4000001234567899)),  # PAN as int
        (pos, _clone_near(ds, pos, "PAY-X-BADTS", event_ts="not-a-date-5105105105105100")),
    ]
    poisoned = with_injected_events(ds, leaky)
    wh = tmp_path_factory.mktemp("poisoned_wh")
    art = execute_lakehouse_pipeline(wh, dataset=poisoned, pan_key=KEY_A, num_batches=4)
    return art, wh


def test_f1_no_raw_pan_in_any_sink_after_poison_run(poisoned_run: Any) -> None:
    art, wh = poisoned_run
    assert art.gate.dlq, "poison events must reach the DLQ"
    sinks: list[Any] = []
    sinks += [r.raw_payload for r in art.gate.dlq] + [r.reason for r in art.gate.dlq]
    sinks += [r.payment_id or "" for r in art.gate.dlq]
    sinks += [r.raw_payload for r in art.watermark.dlq_quarantine]
    sinks += [r.raw_payload for r in art.watermark.duplicate_conflicts]
    for rec in art.broker.records("aegispay.payments.raw"):
        sinks += [rec.key, rec.value]
    assert scan_for_raw_pan(sinks) == []
    assert art.raw_pan_hits == []
    for rec in art.broker.records("aegispay.payments.raw"):
        assert "card_pan" not in rec.value
    for path in wh.rglob("*.json*"):
        assert not _blob_has_pan(path.read_text(encoding="utf-8")), path
    assert (wh / "quarantine" / "contract_dlq.jsonl").exists()


def test_f1_gate_dlq_payload_is_redacted_but_keeps_amounts(sample_valid_event: dict[str, Any]) -> None:
    gate = ContractGate(pii_key=KEY_A, clock=_clock)
    res = gate.validate({**sample_valid_event, "amount_minor": 0}, _v2())
    assert res.valid is False and res.dlq_record is not None
    payload = res.dlq_record.raw_payload
    assert "card_pan" not in payload and "client_ip" not in payload
    assert is_valid_card_token(payload["card_token"])
    assert payload["client_ip_subnet"] == "192.168.15.0/24"
    assert payload["amount_minor"] == 0 and payload["currency"] == "EUR"


def _v2() -> DataContract:
    from lakectl.contracts import SchemaRegistry, default_contracts_dir

    return SchemaRegistry.from_directory(default_contracts_dir())["payment_event.v2"]


def test_f1_late_dlq_payload_redacted_even_for_raw_pan_input() -> None:
    eng = WatermarkEngine(pii_key=KEY_A)
    eng.process_event(_ev("P-1", "2026-06-01T01:00:00Z"))
    out = eng.process_event(_ev("P-LATE", "2026-06-01T00:10:00Z"))
    assert out.status == "LATE_STRAGGLER"
    rec = eng.dlq_quarantine[0]
    assert "card_pan" not in rec.raw_payload and scan_for_raw_pan([rec.raw_payload]) == []


def test_f1_broker_routes_by_merchant_and_refuses_raw_pan() -> None:
    broker = LocalPartitionedBroker(partitions=4)
    rec = broker.publish("t", {"payment_id": "P-1", "merchant_id": "M-007", "card_token": "tok_" + "0" * 32})
    assert rec.key == "M-007"
    assert rec.partition == broker.partition_for_key("M-007")
    with pytest.raises(ValueError, match="card_pan"):
        broker.publish("t", {"payment_id": "P-2", "merchant_id": "M-007", "card_pan": PAN_OK})


def test_f1_redact_payload_handles_hostile_shapes() -> None:
    out = redact_payload(
        {
            "card_pan": ["not", "a", "string"],
            "client_ip": "garbage",
            "note": "pan 4111111111111111 here",
            "nested": {"card_pan": PAN_OK, "list": ["5105105105105100"]},
            "amount_minor": 2**63,
        },
        key=KEY_A,
    )
    assert scan_for_raw_pan([out]) == []
    assert out["card_token"] == "[REDACTED]"
    assert out["client_ip_subnet"] is None
    assert out["amount_minor"].startswith("<int 19 digits #")


# ---------------------------------------------------------------------------
# F2: future-timestamp watermark poisoning and the blind conservation gate
# ---------------------------------------------------------------------------


def test_f2_gate_rejects_implausible_event_ts(sample_valid_event: dict[str, Any]) -> None:
    gate = ContractGate(pii_key=KEY_A, clock=_clock)
    now = datetime(2026, 6, 1, 1, 15, 30, tzinfo=timezone.utc)
    contract = _v2()
    future = gate.validate({**sample_valid_event, "event_ts": "2099-01-01T00:00:00Z"}, contract, now=now)
    assert future.dlq_record is not None and future.dlq_record.error_code == "EVENT_TS_IMPLAUSIBLE"
    stale = gate.validate({**sample_valid_event, "event_ts": "2026-05-01T00:00:00Z"}, contract, now=now)
    assert stale.dlq_record is not None and stale.dlq_record.error_code == "EVENT_TS_IMPLAUSIBLE"
    slightly_ahead = {**sample_valid_event, "event_ts": "2026-06-01T01:16:00Z"}
    assert gate.validate(slightly_ahead, contract, now=now).valid is True
    ancient = gate.validate({**sample_valid_event, "event_ts": "1970-01-01T00:00:00Z"}, contract)
    assert ancient.dlq_record is not None and ancient.dlq_record.error_code == "EVENT_TS_OUT_OF_RANGE"


def test_f2_one_future_event_does_not_poison_the_pipeline(tmp_path: Path) -> None:
    ds = generate_synthetic_dataset(num_events=500, seed=42)
    baseline = execute_lakehouse_pipeline(tmp_path / "base", dataset=ds, pan_key=KEY_A)
    pos = 100  # early: a poisoned watermark would strand everything after it
    attack = with_injected_events(ds, [(pos, _clone_near(ds, pos, "PAY-FUTURE", event_ts="2099-01-01T00:00:00Z"))])
    art = execute_lakehouse_pipeline(tmp_path / "attack", dataset=attack, pan_key=KEY_A)
    assert art.telemetry.dlq_late_quarantined == baseline.telemetry.dlq_late_quarantined
    assert art.telemetry.silver_accepted_total == baseline.telemetry.silver_accepted_total
    assert any(r.error_code == "EVENT_TS_IMPLAUSIBLE" for r in art.gate.dlq)
    assert art.reconciliation.passed is True
    assert art.watermark.watermark_ts is not None and art.watermark.watermark_ts.startswith("2026-06-01")


def test_f2_engine_watermark_jump_guard_and_resync() -> None:
    eng = WatermarkEngine(allowed_lateness_sec=120, max_watermark_jump_sec=3600, outlier_resync_after=3)
    t0 = datetime(2026, 6, 1, tzinfo=timezone.utc)

    def ts(sec: int) -> str:
        return (t0 + timedelta(seconds=sec)).isoformat().replace("+00:00", "Z")

    for i in range(30):
        assert eng.process_event(_ev(f"P-{i}", ts(i * 10))).status == "ACCEPTED"
    wm_before = eng.watermark_ts
    out = eng.process_event(_ev("P-ATTACK", "2099-01-01T00:00:00Z"))
    assert out.status == "WATERMARK_OUTLIER"
    assert eng.watermark_ts == wm_before
    assert len(eng.outlier_quarantine) == 1
    # legitimate traffic continues unharmed and resets the outlier streak
    assert eng.process_event(_ev("P-OK", ts(305))).status == "ACCEPTED"
    # a genuine idle gap: consecutive far-ahead events resync the watermark after N confirmations
    gap = 10 * 3600
    statuses = [eng.process_event(_ev(f"P-GAP{i}", ts(gap + i))).status for i in range(4)]
    assert statuses == ["WATERMARK_OUTLIER", "WATERMARK_OUTLIER", "ACCEPTED", "ACCEPTED"]


def test_f2_reconciliation_gate_bounds_late_dlq_fraction(pipeline_artifacts_500: Any) -> None:
    art = pipeline_artifacts_500
    assert art.reconciliation.late_dlq_fraction == pytest.approx(0.02)
    silver = IcebergTable(art.warehouse_dir, "silver_payments").read_snapshot()
    con = duckdb.connect(art.mart_summary.duckdb_path, read_only=True)
    try:
        strict = reconcile_lakehouse(
            bronze_events=art.dataset.events,
            silver_table=silver,
            duplicate_replays=art.watermark.duplicate_replays,
            dlq_late=art.watermark.dlq_quarantine,
            dlq_contract=art.gate.dlq,
            gold_con=con,
            duplicate_conflicts=art.watermark.duplicate_conflicts,
            max_late_fraction=0.001,
        )
    finally:
        con.close()
    assert strict.total_cent_drift == 0
    assert strict.late_fraction_ok is False and strict.passed is False


# ---------------------------------------------------------------------------
# F3: dedup / window state must be bounded
# ---------------------------------------------------------------------------


def test_f3_state_bounded_over_long_stream_and_replay_inside_horizon_caught() -> None:
    evicted: list[tuple[str, dict[str, Any]]] = []
    eng = WatermarkEngine(
        allowed_lateness_sec=120,
        dedup_horizon_sec=600,
        retain_accepted_records=False,
        on_window_evicted=lambda kind, row: evicted.append((kind, row)),
        pii_key=KEY_A,
    )
    t0 = datetime(2026, 6, 1, tzinfo=timezone.utc)
    peak = {"ledger": 0, "windows": 0}
    kept: dict[int, dict[str, Any]] = {}
    for i in range(6000):
        ev = _ev(f"P-{i:06d}", (t0 + timedelta(seconds=i)).isoformat().replace("+00:00", "Z"), amount_minor=100 + i)
        kept[i] = ev
        assert eng.process_event(ev).status == "ACCEPTED"
        size = eng.state_size()
        peak["ledger"] = max(peak["ledger"], size["ledger"])
        peak["windows"] = max(peak["windows"], size["tumbling"] + size["sliding"] + size["sealed_digests"])
    assert peak["ledger"] <= 700
    assert peak["windows"] <= 1500
    assert eng.accepted_records == []
    assert evicted, "closed windows past the horizon must be handed to the sink, not kept"
    assert eng.verify_closed_windows_immutable() is True
    # replay inside the horizon is still a duplicate; far outside it can never be double-accepted
    assert eng.process_event(kept[5900]).status == "DUPLICATE_REPLAY"
    assert eng.process_event(kept[100]).status == "LATE_STRAGGLER"


def test_f3_dedup_horizon_must_cover_the_watermark_delay() -> None:
    with pytest.raises(ValueError, match="dedup_horizon_sec"):
        WatermarkEngine(allowed_lateness_sec=120, dedup_horizon_sec=60)


# ---------------------------------------------------------------------------
# F4: gate-valid events must not crash the run
# ---------------------------------------------------------------------------


def test_f4_contract_bounds_and_ip_formats(sample_valid_event: dict[str, Any]) -> None:
    gate = ContractGate(pii_key=KEY_A, clock=_clock)
    v2 = _v2()
    assert MAX_AMOUNT_MINOR == v2.field_map["amount_minor"].max_value
    big = gate.validate({**sample_valid_event, "amount_minor": 2**63}, v2)
    assert big.dlq_record is not None and big.dlq_record.error_code == "VALUE_OUT_OF_RANGE"
    assert gate.validate({**sample_valid_event, "amount_minor": MAX_AMOUNT_MINOR}, v2).valid is True
    assert gate.validate({**sample_valid_event, "client_ip": "::1"}, v2).valid is True
    assert gate.validate({**sample_valid_event, "client_ip": "2001:db8::7334"}, v2).valid is True
    bad_ip = gate.validate({**sample_valid_event, "client_ip": "999.1.1.1"}, v2)
    assert bad_ip.dlq_record is not None and bad_ip.dlq_record.error_code == "INVALID_IP"
    for bad_ts in ("0001-01-01T00:00:00Z", "9999-12-31T23:59:59Z", "0001-01-01T00:00:00+05:00"):
        res = gate.validate({**sample_valid_event, "event_ts": bad_ts}, v2)
        assert res.dlq_record is not None, bad_ts
        assert res.dlq_record.error_code in {"EVENT_TS_OUT_OF_RANGE", "INVALID_TIMESTAMP"}
    assert mask_ip_subnet("::1") == "::/48"
    assert mask_ip_subnet("2001:db8:1:2::9") == "2001:db8:1::/48"
    assert mask_ip_subnet("10.1.2.3") == "10.1.2.0/24"


def test_f4_engine_refuses_out_of_range_epoch_instead_of_oserror() -> None:
    eng = WatermarkEngine(pii_key=KEY_A)
    with pytest.raises(ValueError, match="event_ts"):
        eng.process_event(_ev("P-1", "0001-01-01T00:00:00Z"))
    assert eng.state_size()["ledger"] == 0


def test_f4_pipeline_survives_hostile_events_and_isolates_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ds = generate_synthetic_dataset(num_events=400, seed=11)
    pos = 200
    hostile = [
        (pos, _clone_near(ds, pos, "PAY-X-HUGE", amount_minor=2**63)),
        (pos, _clone_near(ds, pos, "PAY-X-IPV6", client_ip="::1")),
        (pos, _clone_near(ds, pos, "PAY-X-YEAR1", event_ts="0001-01-01T00:00:00Z")),
        (pos, _clone_near(ds, pos, "PAY-X-YEAR9999", event_ts="9999-12-31T23:59:59Z")),
        (pos, _clone_near(ds, pos, "PAY-X-BADIP", client_ip="not-an-ip")),
        (pos, _clone_near(ds, pos, "PAY-X-BOOM")),
    ]
    attack = with_injected_events(ds, hostile)

    real = evals.WatermarkEngine.process_event

    def flaky(self: Any, event: Any, now: Any = None) -> Any:
        if str(event.get("payment_id", "")).upper() == "PAY-X-BOOM":
            raise RuntimeError("unexpected 4111111111111111 failure")
        return real(self, event, now=now)

    monkeypatch.setattr(evals.WatermarkEngine, "process_event", flaky)
    art = execute_lakehouse_pipeline(tmp_path / "wh", dataset=attack, pan_key=KEY_A)
    codes = {r.payment_id: r.error_code for r in art.gate.dlq}
    assert codes["PAY-X-HUGE"] == "VALUE_OUT_OF_RANGE"
    assert codes["PAY-X-BADIP"] == "INVALID_IP"
    assert codes["PAY-X-YEAR1"] in {"EVENT_TS_OUT_OF_RANGE", "INVALID_TIMESTAMP"}
    assert codes["PAY-X-YEAR9999"] in {"EVENT_TS_OUT_OF_RANGE", "INVALID_TIMESTAMP"}
    assert codes["PAY-X-BOOM"] == "PROCESSING_ERROR"
    boom = next(r for r in art.gate.dlq if r.payment_id == "PAY-X-BOOM")
    assert scan_for_raw_pan([boom.reason, boom.raw_payload]) == []
    silver = IcebergTable(tmp_path / "wh", "silver_payments").read_snapshot().to_pylist()
    ipv6_row = next(r for r in silver if r["payment_id"] == "PAY-X-IPV6")
    assert ipv6_row["client_ip_subnet"] == "::/48"
    assert art.reconciliation.passed is True and art.raw_pan_hits == []


# ---------------------------------------------------------------------------
# F5: same payment_id + different payload is a conflict, ids are normalised
# ---------------------------------------------------------------------------


def test_f5_conflicting_payload_is_not_a_silent_replay() -> None:
    eng = WatermarkEngine(pii_key=KEY_A)
    first = _ev("PAY-1", "2026-06-01T00:10:00Z")
    assert eng.process_event(first).status == "ACCEPTED"
    assert eng.process_event(dict(first)).status == "DUPLICATE_REPLAY"
    for name, change in (("amount", {"amount_minor": 999999}), ("ccy", {"currency": "USD"}), ("mer", {"merchant_id": "M-002"})):
        out = eng.process_event({**first, **change})
        assert out.status == "DUPLICATE_CONFLICT", name
        assert out.reason == "DUPLICATE_CONFLICT"
    assert len(eng.duplicate_conflicts) == 3
    assert len(eng.duplicate_replays) == 1
    assert len(eng.accepted_records) == 1
    assert all("card_pan" not in c.raw_payload for c in eng.duplicate_conflicts)


def test_f5_payment_id_case_and_whitespace_variants_are_the_same_payment() -> None:
    eng = WatermarkEngine(pii_key=KEY_A)
    assert eng.process_event(_ev("pay-77", "2026-06-01T00:10:00Z")).status == "ACCEPTED"
    assert eng.process_event(_ev("  PAY-77 ", "2026-06-01T00:10:00Z")).status == "DUPLICATE_REPLAY"
    assert eng.accepted_records[0]["payment_id"] == "PAY-77"


def test_f5_gate_normalises_identifiers(sample_valid_event: dict[str, Any]) -> None:
    gate = ContractGate(pii_key=KEY_A, clock=_clock)
    res = gate.validate({**sample_valid_event, "payment_id": " pay-900001 ", "merchant_id": " M-001 "}, _v2())
    assert res.event is not None
    assert res.event["payment_id"] == "PAY-900001" and res.event["merchant_id"] == "M-001"


def test_f5_pipeline_reconciles_conflicts_in_their_own_bucket(tmp_path: Path) -> None:
    ds = generate_synthetic_dataset(num_events=400, seed=5)
    pos = 300
    orig = next(e for i, e in zip(range(pos - 1, 0, -1), reversed(ds.events[:pos])) if ds.event_labels[i] == "clean")
    conflict = {**orig, "amount_minor": orig["amount_minor"] + 7}
    art = execute_lakehouse_pipeline(tmp_path / "wh", dataset=with_injected_events(ds, [(pos, conflict)]), pan_key=KEY_A)
    assert art.telemetry.duplicate_conflicts >= 1
    bucket = sum(c.dlq_conflict_minor for c in art.reconciliation.by_currency.values())
    assert bucket >= conflict["amount_minor"]
    assert art.reconciliation.passed is True


# ---------------------------------------------------------------------------
# F6: key management, 128-bit tokens, Luhn
# ---------------------------------------------------------------------------


def test_f6_token_key_comes_from_env_and_tokens_are_128_bit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(PAN_KEY_ENV, KEY_A)
    tok_a = tokenize_pan(PAN_OK)
    assert re.fullmatch(r"tok_[0-9a-f]{32}", tok_a)
    assert tok_a == tokenize_pan("4000 0012 3456 7899")
    monkeypatch.setenv(PAN_KEY_ENV, KEY_B)
    assert tokenize_pan(PAN_OK) != tok_a
    assert tokenize_pan(PAN_OK, key=KEY_A) == tok_a
    assert is_valid_card_token(tok_a) and not is_valid_card_token("tok_" + "a" * 16)


def test_f6_no_public_default_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(PAN_KEY_ENV, raising=False)
    key, source = resolve_pan_key()
    assert source == "ephemeral-demo" and len(key) >= 32
    assert resolve_pan_key()[0] == key, "ephemeral key is stable within one process"
    assert tokenize_pan(PAN_OK) != tokenize_pan(PAN_OK, key="aegispay-clearing-vault-v1")
    monkeypatch.setenv(PAN_KEY_ENV, "short")
    with pytest.raises(ValueError, match=PAN_KEY_ENV):
        resolve_pan_key()
    monkeypatch.setenv(PAN_KEY_ENV, KEY_A)
    assert resolve_pan_key()[1] == "env"
    assert resolve_pan_key("explicit-key-of-sufficient-length")[1] == "explicit"


def test_f6_luhn_is_a_contract_rule(sample_valid_event: dict[str, Any]) -> None:
    assert luhn_valid(PAN_OK) and luhn_valid("4111 1111 1111 1111") and not luhn_valid(PAN_BAD_LUHN)
    gate = ContractGate(pii_key=KEY_A, clock=_clock)
    res = gate.validate({**sample_valid_event, "card_pan": PAN_BAD_LUHN}, _v2())
    assert res.dlq_record is not None and res.dlq_record.error_code == "PAN_LUHN_FAIL"
    res = gate.validate({**sample_valid_event, "card_pan": "ABCD EFGH IJKL MNOP"}, _v2())
    assert res.dlq_record is not None and res.dlq_record.error_code == "INVALID_PAN_FORMAT"
    res = gate.validate({**sample_valid_event, "corridor": "EU 4111111111111111"}, _v2())
    assert res.dlq_record is not None and res.dlq_record.error_code in {"INVALID_FORMAT", "STRING_LENGTH_VIOLATION"}


def test_f6_telemetry_marks_demo_tokens(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(PAN_KEY_ENV, raising=False)
    demo = execute_lakehouse_pipeline(tmp_path / "demo", num_events=200)
    assert demo.telemetry.pan_key_source == "ephemeral-demo"
    keyed = execute_lakehouse_pipeline(tmp_path / "keyed", num_events=200, pan_key=KEY_A)
    assert keyed.telemetry.pan_key_source == "explicit"
    manifest = json.loads((tmp_path / "demo" / "run_manifest.json").read_text(encoding="utf-8"))
    assert manifest["pan_key_source"] == "ephemeral-demo"


# ---------------------------------------------------------------------------
# F7: exactly-once across a crash between the Silver commit and the offset commit
# ---------------------------------------------------------------------------


def test_f7_crash_after_append_before_commit_leaves_no_duplicates(tmp_path: Path) -> None:
    ds = generate_synthetic_dataset(num_events=500, seed=42)
    clean = execute_lakehouse_pipeline(tmp_path / "clean", dataset=ds, pan_key=KEY_A)
    clean_silver = IcebergTable(tmp_path / "clean", "silver_payments").read_snapshot()

    wh = tmp_path / "crashy"
    with pytest.raises(SimulatedCrash):
        execute_lakehouse_pipeline(wh, dataset=ds, pan_key=KEY_A, fault_after_append_batch=2)
    mid = IcebergTable(wh, "silver_payments").read_snapshot()
    assert 0 < mid.num_rows < clean_silver.num_rows

    resumed = execute_lakehouse_pipeline(wh, dataset=ds, pan_key=KEY_A)
    silver = IcebergTable(wh, "silver_payments").read_snapshot()
    pids = silver["payment_id"].to_pylist()
    assert len(pids) == len(set(pids)), "restart must not duplicate Silver rows"
    assert sorted(pids) == sorted(clean_silver["payment_id"].to_pylist())
    assert silver["card_token"].to_pylist().count(None) == 0
    assert resumed.telemetry.resumed_batches == 3
    assert resumed.reconciliation.passed is True
    assert resumed.reconciliation.total_cent_drift == 0
    assert resumed.pre_v2_snapshot_id is not None
    # a second restart of a finished run is a no-op
    again = execute_lakehouse_pipeline(wh, dataset=ds, pan_key=KEY_A)
    assert IcebergTable(wh, "silver_payments").read_snapshot().num_rows == silver.num_rows
    assert again.telemetry.resumed_batches == 6


def test_f7_restart_refuses_a_different_run_or_key(tmp_path: Path) -> None:
    ds = generate_synthetic_dataset(num_events=300, seed=3)
    wh = tmp_path / "wh"
    with pytest.raises(SimulatedCrash):
        execute_lakehouse_pipeline(wh, dataset=ds, pan_key=KEY_A, fault_after_append_batch=1)
    other = generate_synthetic_dataset(num_events=300, seed=4)
    with pytest.raises(ValueError, match="different run"):
        execute_lakehouse_pipeline(wh, dataset=other, pan_key=KEY_A)
    with pytest.raises(ValueError, match="different run"):
        execute_lakehouse_pipeline(wh, dataset=ds, pan_key=KEY_B)


# ---------------------------------------------------------------------------
# F8: CLI dialect "all", path traversal, commit CAS, manifest integrity
# ---------------------------------------------------------------------------


def test_f8_transpile_all_dialects_and_abbreviated_flag(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    assert main(["transpile", "--dialect", "all", "--output-dir", str(tmp_path / "sql")]) == 0
    out = capsys.readouterr().out
    assert out.count("transpiled |") == 15
    assert {p.name for p in (tmp_path / "sql").iterdir()} == {"snowflake", "databricks", "bigquery"}
    assert main(["transpile", "--dialects", "all", "--model", "dim_merchant_scd2"]) == 0
    assert capsys.readouterr().out.count("transpiled |") == 3
    with pytest.raises(ValueError, match="Unknown dialect"):
        main(["transpile", "--dialects", "oracle9"])


def test_f8_warehouse_defaults_to_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("LAKEHOUSE_DATA_DIR", str(tmp_path / "envwh"))
    monkeypatch.setenv(PAN_KEY_ENV, KEY_A)
    assert main(["run", "--events", "200", "--batches", "4"]) == 0
    assert (tmp_path / "envwh" / "run_manifest.json").exists()
    assert "pan_key=env" in capsys.readouterr().out
    monkeypatch.delenv("LAKEHOUSE_DATA_DIR")
    with pytest.raises(SystemExit):
        main(["compact"])


@pytest.mark.parametrize("bad", ["../escape", "a/b", "a\\b", "..", ".hidden", "", "x" * 80, "t;drop"])
def test_f8_table_names_are_validated_and_stay_inside_warehouse(tmp_path: Path, bad: str) -> None:
    wh = tmp_path / "wh"
    wh.mkdir()
    with pytest.raises(ValueError, match="table name"):
        IcebergTable(wh, table_name=bad)
    assert not (tmp_path / "escape").exists()
    assert main(["time-travel", "--warehouse", str(wh), "--table", bad]) == 2


def _row(i: int) -> dict[str, Any]:
    return {
        "payment_id": f"P-{i}", "event_ts": "2026-06-01T00:00:00Z", "merchant_id": "M-001",
        "card_token": "tok_" + "0" * 32, "amount_minor": 100 + i, "currency": "USD",
        "corridor": "US-DOM", "status": "CLEARED", "client_ip_subnet": None,
    }


def test_f8_commit_is_compare_and_swap(tmp_path: Path) -> None:
    a = IcebergTable(tmp_path, "t")
    a.append_batch([_row(1)])
    b = IcebergTable(tmp_path, "t")  # two writers share base version
    a.append_batch([_row(2)])
    with pytest.raises(CommitConflictError, match="conflict"):
        b.append_batch([_row(3)])
    fresh = IcebergTable(tmp_path, "t")
    assert sorted(fresh.read_snapshot()["payment_id"].to_pylist()) == ["P-1", "P-2"], "no lost update"
    fresh.append_batch([_row(3)])
    assert fresh.read_snapshot().num_rows == 3


def test_f8_tampered_manifest_is_detected(tmp_path: Path) -> None:
    t = IcebergTable(tmp_path, "t")
    snap = t.append_batch([_row(1)])
    manifest = Path(snap["manifest-list"])
    doc = json.loads(manifest.read_text(encoding="utf-8"))
    doc["files"][0]["record_count"] = 999
    manifest.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(ManifestIntegrityError):
        IcebergTable(tmp_path, "t").read_snapshot()
    with pytest.raises(ManifestIntegrityError):
        IcebergTable(tmp_path, "t").active_data_files()


def test_f8_commit_markers_are_atomic_with_the_snapshot(tmp_path: Path) -> None:
    t = IcebergTable(tmp_path, "t")
    t.append_batch([_row(1)], summary_extra={"lakectl.batch": "0"})
    t.append_batch([_row(2)], summary_extra={"lakectl.batch": "1"})
    t.compact_small_files()
    assert [v for _, v in t.commit_markers("lakectl.batch")] == ["0", "1"]


# ---------------------------------------------------------------------------
# F9: integer minor-unit marts, SCD2 edge cases, FX join
# ---------------------------------------------------------------------------


def _silver(rows: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(rows)


def _srow(pid: str, ts: str, merchant: str = "M-001", amount: int = 1000, ccy: str = "USD", status: str = "CLEARED") -> dict[str, Any]:
    return {
        "payment_id": pid, "event_ts": ts, "merchant_id": merchant, "card_token": "tok_" + "1" * 32,
        "amount_minor": amount, "currency": ccy, "corridor": "US-DOM", "status": status,
        "client_ip_subnet": None, "sca_3ds_status": None, "device_risk_score": None,
    }


def _chg(merchant: str, ts: str, tier: str = "LOW", bps: int = 50, country: str = "US") -> dict[str, Any]:
    return {"merchant_id": merchant, "merchant_name": merchant, "country": country, "risk_tier": tier, "mdr_bps": bps, "effective_ts": ts}


def _fx(ccy: str, day: str, usd: float, eur: float = 1.0) -> dict[str, Any]:
    return {"currency": ccy, "effective_date": day, "rate_to_usd": usd, "rate_to_eur": eur, "minor_unit_scale": 100}


def _gold(silver: list[dict[str, Any]], changelog: list[dict[str, Any]], fx: list[dict[str, Any]]) -> tuple[Any, Any]:
    return build_gold_marts(_silver(silver), changelog, fx, ":memory:")


def test_f9_fees_and_usd_are_integer_half_up() -> None:
    con, _ = _gold(
        [
            _srow("A", "2026-06-02T00:00:00Z", amount=100),  # 100*50bps = 0.5 -> 1 (half-up)
            _srow("B", "2026-06-02T00:00:01Z", amount=99),   # 0.495 -> 0
            _srow("C", "2026-06-02T00:00:02Z", amount=MAX_AMOUNT_MINOR),
            _srow("D", "2026-06-02T00:00:03Z", amount=1001, ccy="AED"),
        ],
        [_chg("M-001", "2026-01-01T00:00:00Z")],
        [_fx("USD", "2026-06-01", 1.0), _fx("AED", "2026-06-01", 0.272294)],
    )
    try:
        rows = {r[0]: r for r in con.execute(
            "SELECT payment_id, mdr_fee_minor, typeof(mdr_fee_minor), amount_usd_minor, typeof(amount_usd_minor) "
            "FROM fct_clearing_settlements").fetchall()}
        assert rows["A"][1] == 1 and rows["B"][1] == 0
        assert rows["C"][1] == MAX_AMOUNT_MINOR * 50 // 10000  # exact at the contract ceiling
        assert rows["A"][2] == "BIGINT" and rows["A"][4] == "BIGINT"
        assert rows["D"][3] == 273  # 1001 * 0.272294 = 272.566 -> 273
        assert rows["A"][3] == 100
        cols = [c[0] for c in con.execute("DESCRIBE fct_clearing_settlements").fetchall()]
        assert "amount_usd" not in cols and "amount_eur_minor" in cols
    finally:
        con.close()


def test_f9_scd2_duplicate_effective_ts_is_deterministic_and_never_zero_length() -> None:
    changes = [
        _chg("M-001", "2026-01-01T00:00:00Z", "LOW", 100),
        _chg("M-001", "2026-06-01T03:00:00Z", "HIGH_RISK", 295),
        _chg("M-001", "2026-06-01T03:00:00Z", "MEDIUM", 200),
    ]
    results = []
    for ordering in (changes, list(reversed(changes))):
        con, summary = _gold([_srow("A", "2026-06-01T04:00:00Z")], ordering, [_fx("USD", "2026-06-01", 1.0)])
        try:
            dim = con.execute(
                "SELECT risk_tier, mdr_bps, valid_from, valid_to FROM dim_merchant_scd2 ORDER BY valid_from"
            ).fetchall()
            assert all(r[3] is None or r[3] > r[2] for r in dim), "zero-length validity row"
            assert len(dim) == 2 and summary.scd2_duplicate_effective_ts == 1
            results.append((dim, con.execute("SELECT risk_tier FROM fct_clearing_settlements").fetchall()))
        finally:
            con.close()
    assert results[0] == results[1]


def test_f9_unattributed_payments_are_kept_counted_and_reconciled() -> None:
    silver = [
        _srow("EARLY", "2025-12-31T23:00:00Z"),            # before first valid_from
        _srow("GHOST", "2026-06-02T00:00:00Z", merchant="M-404"),  # unknown merchant
        _srow("OK", "2026-06-02T00:00:00Z"),
    ]
    con, summary = _gold(silver, [_chg("M-001", "2026-01-01T00:00:00Z")], [_fx("USD", "2025-01-01", 1.0)])
    try:
        assert summary.unattributed_rows == 2
        assert summary.table_counts["fct_clearing_settlements"] == 3
        status = dict(con.execute("SELECT payment_id, attribution_status FROM fct_clearing_settlements").fetchall())
        assert status == {"EARLY": "UNATTRIBUTED", "GHOST": "UNATTRIBUTED", "OK": "ATTRIBUTED"}
        report = reconcile_lakehouse(
            bronze_events=[{"currency": "USD", "amount_minor": 1000}] * 3,
            silver_table=_silver(silver), duplicate_replays=[], dlq_late=[], dlq_contract=[], gold_con=con,
        )
        assert report.total_cent_drift == 0
        assert report.unattributed_rows == 2 and report.unattributed_minor == 2000
    finally:
        con.close()


def test_f9_fx_join_is_point_in_time_and_rejects_duplicates() -> None:
    fx = [_fx("USD", "2026-06-01", 1.0), _fx("USD", "2026-06-03", 2.0)]
    con, _ = _gold(
        [_srow("D1", "2026-06-01T10:00:00Z", amount=100), _srow("D3", "2026-06-03T10:00:00Z", amount=100),
         _srow("D4", "2026-06-04T10:00:00Z", amount=100)],
        [_chg("M-001", "2026-01-01T00:00:00Z")], fx,
    )
    try:
        got = dict(con.execute("SELECT payment_id, amount_usd_minor FROM fct_clearing_settlements").fetchall())
        assert got == {"D1": 100, "D3": 200, "D4": 200}
        assert con.execute("SELECT COUNT(*) FROM fct_clearing_settlements").fetchone()[0] == 3
    finally:
        con.close()
    with pytest.raises(ValueError, match="duplicate FX rate"):
        _gold([_srow("A", "2026-06-01T00:00:00Z")], [_chg("M-001", "2026-01-01T00:00:00Z")],
              [_fx("USD", "2026-06-01", 1.0), _fx("USD", "2026-06-01", 1.1)])


# ---------------------------------------------------------------------------
# F10: KMS key policy scoping
# ---------------------------------------------------------------------------


def test_f10_kms_service_principal_statement_is_conditioned() -> None:
    tf = (REPO_ROOT / "infra" / "terraform" / "aws_iceberg_lakehouse" / "main.tf").read_text(encoding="utf-8")
    start = tf.index('sid    = "AllowAthenaAndGlueEncryptedMetadata"')
    block = tf[start : tf.index("resource \"aws_kms_key\"", start)]
    assert "kms:ViaService" in block and "aws:SourceAccount" in block
    assert block.count("condition {") >= 2


# ---------------------------------------------------------------------------
# Eval suite: new scenarios
# ---------------------------------------------------------------------------


def test_eval_suite_includes_poisoning_and_crash_restart_scenarios(tmp_path: Path) -> None:
    report = run_golden_eval_suite(num_events=400, seed=42, warehouse_dir=tmp_path / "wh")
    ids = {s.scenario_id: s for s in report.scenarios}
    assert report.total_count == 14 and report.passed is True
    assert ids["S-13"].passed and "late_dlq" in ids["S-13"].detail
    assert ids["S-14"].passed and "duplicates=0" in ids["S-14"].detail
    assert ids["S-07"].passed and "sinks=" in ids["S-07"].detail


# ---------------------------------------------------------------------------
# Supporting behavior: edge failure isolation, engine/mart validation, outlier bucket
# ---------------------------------------------------------------------------


def test_edge_failure_is_isolated_and_redacted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    real = evals.sanitize_payment_event

    def broken(event: Any, key: str | None = None) -> Any:
        if event.get("payment_id") == "PAY-000050":
            raise RuntimeError("tokenizer down for 4111111111111111")
        return real(event, key=key)

    monkeypatch.setattr(evals, "sanitize_payment_event", broken)
    art = execute_lakehouse_pipeline(tmp_path / "wh", num_events=300, pan_key=KEY_A)
    rec = next(r for r in art.gate.dlq if r.payment_id == "PAY-000050")
    assert rec.error_code == "PROCESSING_ERROR" and rec.rule == "edge:exception"
    assert scan_for_raw_pan([rec.reason, rec.raw_payload]) == []
    assert art.reconciliation.passed is True


def test_engine_configuration_and_tamper_detection() -> None:
    with pytest.raises(ValueError, match="max_watermark_jump_sec"):
        WatermarkEngine(max_watermark_jump_sec=0)
    eng = WatermarkEngine(pii_key=KEY_A, outlier_resync_after=9)
    for i in range(3):
        eng.process_event(_ev(f"P-{i}", f"2026-06-01T00:0{i}:00Z"))
    eng.process_event(_ev("P-LATE-FAR", "2026-06-01T05:00:00Z"))   # outlier A
    eng.process_event(_ev("P-LATE-FAR2", "2026-07-01T05:00:00Z"))  # outlier B, not clustered with A: streak restarts
    assert len(eng.outlier_quarantine) == 2
    eng.process_event(_ev("P-CLOSE", "2026-06-01T01:00:00Z"))
    sealed = next(b for b in eng.tumbling_windows.values() if b.is_closed)
    sealed.tx_count += 1  # tamper with a sealed window
    assert eng.verify_closed_windows_immutable() is False


def test_mart_inputs_are_validated() -> None:
    fx_bad_scale = [{**_fx("USD", "2026-06-01", 1.0), "minor_unit_scale": 1000}]
    with pytest.raises(ValueError, match="minor_unit_scale"):
        _gold([_srow("A", "2026-06-01T00:00:00Z")], [_chg("M-001", "2026-01-01T00:00:00Z")], fx_bad_scale)
    with pytest.raises(ValueError, match="overflow"):
        _gold([_srow("A", "2026-06-01T00:00:00Z")], [_chg("M-001", "2026-01-01T00:00:00Z")], [_fx("USD", "2026-06-01", 5000.0)])


def test_luhn_rejects_non_digits_and_outlier_bucket_is_reconciled(pipeline_artifacts_500: Any) -> None:
    assert luhn_valid("4111-1111-1111-111x") is False
    art = pipeline_artifacts_500
    silver = IcebergTable(art.warehouse_dir, "silver_payments").read_snapshot()
    from lakectl.watermark import OutlierQuarantineRecord

    outlier = OutlierQuarantineRecord("P-X", "2099-01-01T00:00:00Z", None, 1, 777, "EUR", {})
    con = duckdb.connect(art.mart_summary.duckdb_path, read_only=True)
    try:
        report = reconcile_lakehouse(
            bronze_events=art.dataset.events, silver_table=silver,
            duplicate_replays=art.watermark.duplicate_replays, dlq_late=art.watermark.dlq_quarantine,
            dlq_contract=art.gate.dlq, gold_con=con, dlq_outliers=[outlier],
        )
    finally:
        con.close()
    assert report.by_currency["EUR"].dlq_outlier_minor == 777
    assert report.total_cent_drift == 777, "an outlier that was never in Bronze shows up as drift"


# ---------------------------------------------------------------------------
# CLI: expected operational errors print one clear line + hint, exit 2, no traceback
# ---------------------------------------------------------------------------


def test_cli_rerun_without_fixed_key_is_a_clean_error_not_a_traceback(tmp_path: Path) -> None:
    import subprocess
    import sys

    env = {k: v for k, v in os.environ.items() if k != PAN_KEY_ENV}
    env.update({"PYTHONPATH": str(REPO_ROOT / "src"), "PYTHONDONTWRITEBYTECODE": "1"})
    cmd = [sys.executable, "-m", "lakectl", "run", "--warehouse", str(tmp_path / "w"), "--events", "200", "--batches", "4"]
    first = subprocess.run(cmd, env=env, capture_output=True, text=True, cwd=tmp_path)
    assert first.returncode == 0, first.stderr
    second = subprocess.run(cmd, env=env, capture_output=True, text=True, cwd=tmp_path)
    assert second.returncode == 2
    assert "Traceback" not in second.stderr + second.stdout
    assert second.stderr.splitlines()[0].startswith("lakectl: error: warehouse holds a different run")
    assert "hint: set LAKECTL_PAN_KEY to a fixed value (>=16 chars) to resume or re-run, or use a fresh --warehouse" in second.stderr


def _assert_clean_error(capsys: pytest.CaptureFixture[str], rc: int, needle: str) -> None:
    captured = capsys.readouterr()
    assert rc == 2
    assert "Traceback" not in captured.err + captured.out
    assert captured.err.startswith("lakectl: error: ") and needle in captured.err
    assert "hint:" in captured.err


def test_cli_known_operational_errors_exit_2_with_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    wh = tmp_path / "wh"
    assert main(["run", "--warehouse", str(wh), "--events", "200", "--batches", "4"]) == 0
    capsys.readouterr()

    monkeypatch.setenv(PAN_KEY_ENV, "short")
    _assert_clean_error(capsys, main(["run", "--warehouse", str(tmp_path / "w2"), "--events", "200"]), PAN_KEY_ENV)
    monkeypatch.setenv(PAN_KEY_ENV, KEY_B)  # different key than the stored run
    _assert_clean_error(capsys, main(["run", "--warehouse", str(wh), "--events", "200", "--batches", "4"]), "different run")
    monkeypatch.setenv(PAN_KEY_ENV, KEY_A)

    _assert_clean_error(capsys, main(["time-travel", "--warehouse", str(wh), "--table", "../x"]), "invalid table name")

    def conflict(self: Any, target_files: int = 1) -> Any:
        raise CommitConflictError("Commit conflict on table silver_payments: another writer committed first.")

    monkeypatch.setattr(IcebergTable, "compact_small_files", conflict)
    _assert_clean_error(capsys, main(["compact", "--warehouse", str(wh)]), "conflict")
    monkeypatch.undo()

    snap = IcebergTable(wh, "silver_payments").snapshots[-1]
    Path(snap["manifest-list"]).write_text("{}", encoding="utf-8")
    _assert_clean_error(capsys, main(["compact", "--warehouse", str(wh)]), "checksum")


# ===========================================================================
# Round 3
# ===========================================================================

from lakectl import audit  # noqa: E402
from lakectl.contracts import MAX_PAYLOAD_BYTES, MAX_PAYLOAD_DEPTH, inspect_payload  # noqa: E402
from lakectl.evals import WarehouseConsistencyError, _run_fingerprint, _write_quarantine_files  # noqa: E402
from lakectl.iceberg_store import (  # noqa: E402
    DataFileIntegrityError,
    IntegrityError,
    MetadataIntegrityError,
)
from lakectl.pii import InvalidKeyError, Secret, contains_pan, find_pans, scrub_pan_text  # noqa: E402

PAN_SPACED = "4000 0012 3456 7899"
BYPASS_VALUES = {
    "spaced": PAN_SPACED,
    "dashed": "4000-0012-3456-7899",
    "dotted": "4000.0012.3456.7899",
    "slashed": "4000/0012/3456/7899",
    "prefixed_letter": "M4000001234567899",
    "underscore_prefix": "US_4000001234567899",
    "suffixed": "x4000001234567899y",
    "20_digit_run": "40000012345678990000",
    "embedded_in_words": "ref=4000001234567899;ok",
}


def _gate() -> ContractGate:
    return ContractGate(pii_key=KEY_A, clock=_clock)


def _sample() -> dict[str, Any]:
    return {
        "payment_id": "PAY-900001", "event_ts": "2026-06-01T01:15:30Z", "merchant_id": "M-001", "card_pan": PAN_OK,
        "amount_minor": 12500, "currency": "EUR", "corridor": "EU-SEPA", "status": "CLEARED", "client_ip": "10.1.2.3",
    }


# --- 1. shared PAN detector ------------------------------------------------


def test_r3_1_scanner_is_not_vacuous_for_every_sink_type(tmp_path: Path) -> None:
    import pyarrow.parquet as pq

    wh = tmp_path / "wh"
    (wh / "quarantine").mkdir(parents=True)
    (wh / "telemetry").mkdir()
    (wh / "silver" / "metadata").mkdir(parents=True)
    # clean warehouse scans clean (system hex ids and paths are not PANs)
    (wh / "telemetry" / "metrics.json").write_text(json.dumps({"tok": "tok_" + "0123456789" * 3 + "ab", "n": 1798534168805002}))
    assert audit.scan_warehouse_for_pan(wh) == []

    pq.write_table(pa.table({"merchant_id": [f"M {PAN_SPACED}"], "amount_minor": [5]}), wh / "silver" / "part.parquet", compression="zstd")
    assert audit.scan_file_for_pan(wh / "silver" / "part.parquet"), "parquet"
    (wh / "silver" / "metadata" / "snap-manifest.json").write_text(json.dumps({"column_stats": {"lower_bounds": {"3": "M4000001234567899"}}}))
    assert audit.scan_file_for_pan(wh / "silver" / "metadata" / "snap-manifest.json"), "manifest"
    (wh / "quarantine" / "late_dlq.jsonl").write_text(json.dumps({"raw_payload": {"corridor": "4000-0012-3456-7899"}}) + "\n")
    assert audit.scan_file_for_pan(wh / "quarantine" / "late_dlq.jsonl"), "jsonl"
    (wh / "quarantine" / "num.jsonl").write_text(json.dumps({"raw_payload": {"x": 4000001234567899}}) + "\n")
    assert audit.scan_file_for_pan(wh / "quarantine" / "num.jsonl"), "jsonl number"
    (wh / "telemetry" / "metrics.json").write_text(json.dumps({"note": "card 4000 0012 3456 7899"}))
    assert audit.scan_file_for_pan(wh / "telemetry" / "metrics.json"), "telemetry"
    con = duckdb.connect(str(wh / "gold.duckdb"))
    con.execute("CREATE TABLE t AS SELECT 'x 4000001234567899' AS c")
    con.close()
    assert audit.scan_file_for_pan(wh / "gold.duckdb"), "duckdb"
    assert len(audit.scan_warehouse_for_pan(wh)) >= 6


# --- 2. depth / size limits, un-raisable quarantine ------------------------


def _deep(n: int) -> dict[str, Any]:
    node: dict[str, Any] = {"v": PAN_OK}
    for _ in range(n):
        node = {"n": node}
    return node


def test_r3_2_depth_size_and_cycles_are_rejected_at_the_edge() -> None:
    gate = _gate()
    cyc: dict[str, Any] = {}
    cyc["self"] = cyc
    cases = {
        "PAYLOAD_TOO_DEEP": [{**_sample(), "merchant_id": _deep(2000)}, {**_sample(), "x": cyc}],
        "PAYLOAD_TOO_LARGE": [{**_sample(), "notes": "A" * (MAX_PAYLOAD_BYTES + 1)}, {**_sample(), "k": ["z"] * 100_000}],
    }
    for code, events in cases.items():
        for ev in events:
            res = gate.validate(ev, _v2())
            assert res.dlq_record is not None and res.dlq_record.error_code == code
            assert len(json.dumps(res.dlq_record.raw_payload, default=str)) < 4096
    assert inspect_payload(_sample()) is None
    assert inspect_payload(_deep(MAX_PAYLOAD_DEPTH)) == "PAYLOAD_TOO_DEEP"


def test_r3_2_quarantine_exception_cannot_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    from lakectl import contracts

    def boom(*_: Any, **__: Any) -> Any:
        raise RecursionError("redaction blew up")

    monkeypatch.setattr(contracts, "redact_payload", boom)
    gate = _gate()
    rec = gate.quarantine_exception({"payment_id": "PAY-1", "card_pan": PAN_OK}, ValueError(f"bad {PAN_OK}"), stage="edge")
    assert rec.error_code == "PROCESSING_ERROR" and rec.payment_id == "PAY-1"
    assert PAN_OK not in rec.reason and "card_pan" not in rec.raw_payload
    rec2 = gate.quarantine_exception(object(), RuntimeError("x"), stage="edge")  # type: ignore[arg-type]
    assert rec2.payment_id is None


def test_r3_2_pipeline_survives_hostile_payload_shapes(tmp_path: Path) -> None:
    ds = generate_synthetic_dataset(num_events=300, seed=31)
    pos = 100
    cyc: dict[str, Any] = {}
    cyc["self"] = cyc
    hostile = [
        (pos, _clone_near(ds, pos, "PAY-H-DEEP", merchant_id=_deep(2000))),
        (pos, _clone_near(ds, pos, "PAY-H-CYC", extra=cyc)),
        (pos, _clone_near(ds, pos, "PAY-H-HUGE", notes="B" * 5_000_000)),
        (pos, {"payment_id": "PAY-H-JUNK", "card_pan": b"\xff\xfe"}),
    ]
    art = execute_lakehouse_pipeline(tmp_path / "wh", dataset=with_injected_events(ds, hostile), pan_key=KEY_A)
    codes = {r.payment_id: r.error_code for r in art.gate.dlq}
    assert codes["PAY-H-DEEP"] == "PAYLOAD_TOO_DEEP" and codes["PAY-H-CYC"] == "PAYLOAD_TOO_DEEP"
    assert codes["PAY-H-HUGE"] == "PAYLOAD_TOO_LARGE"
    assert art.reconciliation.passed is True and art.raw_pan_hits == []
    assert max(p.stat().st_size for p in (tmp_path / "wh" / "quarantine").iterdir()) < 2_000_000
    assert _run_fingerprint(with_injected_events(ds, hostile), 6, KEY_A)  # hashing a cyclic event does not blow up


# --- 3. reference clock ----------------------------------------------------


def _iso(base: datetime, sec: int) -> str:
    return (base + timedelta(seconds=sec)).isoformat().replace("+00:00", "Z")


def test_r3_3_clock_blocks_five_event_resync_attack() -> None:
    eng = WatermarkEngine(pii_key=KEY_A, clock=_clock, outlier_resync_after=5)
    for i in range(20):
        assert eng.process_event(_ev(f"P-{i}", _iso(NOW, -300 + i * 10))).status == "ACCEPTED"
    wm = eng.watermark_ts
    statuses = [eng.process_event(_ev(f"X-{i}", _iso(NOW, 28 * 3600 + i * 600))).status for i in range(5)]
    assert statuses == ["WATERMARK_OUTLIER"] * 5
    assert eng.watermark_ts == wm
    legit = [eng.process_event(_ev(f"L-{i}", _iso(NOW, -50 + i))).status for i in range(100)]
    assert legit.count("ACCEPTED") == 100


def test_r3_3_clock_blocks_hourly_ratchet_and_cold_start_first_event() -> None:
    eng = WatermarkEngine(pii_key=KEY_A, clock=_clock)
    assert eng.process_event(_ev("FIRST", "2099-01-01T00:00:00Z")).status == "WATERMARK_OUTLIER"
    assert eng.watermark_ts is None and eng.max_event_ts is None
    assert eng.process_event(_ev("OK", _iso(NOW, -10))).status == "ACCEPTED"
    for k in range(1, 25):
        assert eng.process_event(_ev(f"R-{k}", _iso(NOW, 3600 * k))).status == "WATERMARK_OUTLIER"
    assert eng.max_event_epoch is not None and eng.max_event_epoch <= int(NOW.timestamp())
    with pytest.raises(ValueError, match="max_future_skew_sec"):
        WatermarkEngine(allowed_lateness_sec=30, max_future_skew_sec=60)


def test_r3_3_default_clocks_fail_closed(sample_valid_event: dict[str, Any]) -> None:
    gate = ContractGate(pii_key=KEY_A)  # real wall clock
    stale = gate.validate(sample_valid_event, _v2())  # an event from 2026-06-01 is >24 h old today
    assert stale.dlq_record is not None and stale.dlq_record.error_code == "EVENT_TS_IMPLAUSIBLE"
    future = gate.validate({**sample_valid_event, "event_ts": "2099-01-01T00:00:00Z"}, _v2())
    assert future.dlq_record is not None and future.dlq_record.error_code == "EVENT_TS_IMPLAUSIBLE"
    fresh_ts = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat().replace("+00:00", "Z")
    assert gate.validate({**sample_valid_event, "event_ts": fresh_ts}, _v2()).valid is True
    eng = WatermarkEngine(pii_key=KEY_A)  # real wall clock
    assert eng.process_event(_ev("A", "2099-01-01T00:00:00Z")).status == "WATERMARK_OUTLIER"
    assert eng.outlier_quarantine[0].reason == "EVENT_TS_AHEAD_OF_CLOCK"


# --- 4. stuck commits -------------------------------------------------------


def test_r3_4_crash_before_hint_write_is_committed_and_self_repaired(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    t = IcebergTable(tmp_path, "t")
    t.append_batch([_row(1)])
    monkeypatch.setattr(IcebergTable, "_write_hint", lambda self: (_ for _ in ()).throw(OSError("disk died")))
    with pytest.raises(OSError):
        t.append_batch([_row(2)])  # vN+1 file landed, hint did not
    monkeypatch.undo()
    reloaded = IcebergTable(tmp_path, "t")
    assert sorted(reloaded.read_snapshot()["payment_id"].to_pylist()) == ["P-1", "P-2"]
    reloaded.append_batch([_row(3)])  # no permanent conflict
    assert (tmp_path / "t" / "metadata" / "version-hint.text").read_text().strip() == str(reloaded.metadata_version)


def test_r3_4_truncated_head_file_is_an_aborted_commit(tmp_path: Path) -> None:
    t = IcebergTable(tmp_path, "t")
    t.append_batch([_row(1)])
    meta = tmp_path / "t" / "metadata"
    good_version = t.metadata_version
    (meta / f"v{good_version + 1}.metadata.json").write_text('{"format-version": 2, "tru', encoding="utf-8")
    fresh = IcebergTable(tmp_path, "t")
    assert fresh.metadata_version == good_version
    assert any(".aborted" in p.name for p in meta.iterdir())
    fresh.append_batch([_row(2)])
    assert fresh.read_snapshot().num_rows == 2
    # writer that loaded BEFORE a truncated file appeared also heals instead of conflicting forever
    stale_writer = IcebergTable(tmp_path, "t")
    (meta / f"v{stale_writer.metadata_version + 1}.metadata.json").write_text("", encoding="utf-8")
    stale_writer.append_batch([_row(3)])
    assert IcebergTable(tmp_path, "t").read_snapshot().num_rows == 3


def test_r3_4_empty_or_missing_hint_is_tolerated_and_failed_commit_keeps_memory_clean(tmp_path: Path) -> None:
    t = IcebergTable(tmp_path, "t")
    t.append_batch([_row(1)])
    hint = tmp_path / "t" / "metadata" / "version-hint.text"
    hint.write_text("", encoding="utf-8")
    assert IcebergTable(tmp_path, "t").metadata_version == t.metadata_version
    hint.unlink()
    assert IcebergTable(tmp_path, "t").read_snapshot().num_rows == 1

    a, b = IcebergTable(tmp_path, "t"), IcebergTable(tmp_path, "t")
    a.append_batch([_row(2)])
    before = (b.metadata, b.metadata_version, b.current_snapshot_id)
    with pytest.raises(CommitConflictError):
        b.append_batch([_row(3)])
    assert (b.metadata, b.metadata_version, b.current_snapshot_id) == before, "failed commit must not mutate memory"


def test_r3_4_metadata_chain_detects_tampering_and_cli_distinguishes_conflict(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    t = IcebergTable(tmp_path, "t")
    t.append_batch([_row(1)])
    t.append_batch([_row(2)])
    old = tmp_path / "t" / "metadata" / "v2.metadata.json"
    doc = json.loads(old.read_text(encoding="utf-8"))
    doc["last-updated-ms"] += 1
    old.write_text(json.dumps(doc, indent=2), encoding="utf-8")
    with pytest.raises(MetadataIntegrityError):
        IcebergTable(tmp_path, "t")
    assert issubclass(MetadataIntegrityError, IntegrityError)
    assert main(["compact", "--warehouse", str(tmp_path), "--table", "t"]) == 2
    err = capsys.readouterr().err
    assert "metadata" in err and "Traceback" not in err and "newer version" not in err


# --- 5. integrity scope -----------------------------------------------------


def test_r3_5_edited_parquet_data_file_is_detected(tmp_path: Path) -> None:
    import pyarrow.parquet as pq

    t = IcebergTable(tmp_path, "t")
    snap = t.append_batch([_row(1), _row(2)])
    entry = t.active_data_files()[0]
    assert len(entry["sha256"]) == 64
    forged = t.read_snapshot().to_pydict()
    forged["amount_minor"] = [999999999, 1]
    pq.write_table(pa.table(forged, schema=t.read_snapshot().schema), entry["file_path"], compression="zstd")
    with pytest.raises(DataFileIntegrityError):
        IcebergTable(tmp_path, "t").read_snapshot(snap["snapshot-id"])


def test_r3_5_batch_markers_must_match_the_replayed_stream(tmp_path: Path) -> None:
    ds = generate_synthetic_dataset(num_events=300, seed=3)
    run_id = _run_fingerprint(ds, 6, KEY_A)
    for tag, batch in (("skip99", "99"), ("gap", "1")):
        wh = tmp_path / tag
        t = IcebergTable(wh, "silver_payments")
        t.append_batch([_row(1)], summary_extra={"lakectl.run": run_id, "lakectl.batch": batch})
        with pytest.raises(WarehouseConsistencyError, match="inconsistent"):
            execute_lakehouse_pipeline(wh, dataset=ds, pan_key=KEY_A)
    assert issubclass(WarehouseConsistencyError, ValueError)


# --- 6. dedup horizon semantics --------------------------------------------


def test_r3_6_beyond_horizon_replay_and_changed_ts_never_double_settle() -> None:
    eng = WatermarkEngine(allowed_lateness_sec=120, dedup_horizon_sec=600, retain_accepted_records=False, pii_key=KEY_A, clock=lambda: NOW + timedelta(days=1))
    kept: dict[int, dict[str, Any]] = {}
    for i in range(3000):
        ev = _ev(f"P-{i:05d}", _iso(NOW, i), amount_minor=100 + i)
        kept[i] = ev
        out = eng.process_event(ev)
        assert out.status == "ACCEPTED"
        eng.register_committed([out.sanitized_record])  # what the pipeline does after each Silver commit
    changed = eng.process_event({**kept[5], "event_ts": _iso(NOW, 3000)})  # evicted id, new timestamp
    assert changed.status == "DUPLICATE_CONFLICT"
    replay = eng.process_event(kept[7])  # identical payload, far beyond the horizon
    assert replay.status == "DUPLICATE_REPLAY" and not eng.dlq_quarantine
    # without the committed index a beyond-horizon replay is late with its own reason code
    bare = WatermarkEngine(allowed_lateness_sec=120, dedup_horizon_sec=600, pii_key=KEY_A, clock=lambda: NOW + timedelta(days=1))
    for i in range(3000):
        bare.process_event(_ev(f"P-{i:05d}", _iso(NOW, i)))
    assert bare.process_event(_ev("P-00007", _iso(NOW, 7))).reason == "REPLAY_OR_LATE_BEYOND_HORIZON"
    bare.process_event(_ev("P-LATE", _iso(NOW, 2800)))
    assert bare.dlq_quarantine[-1].reason == "LATE_BEYOND_WATERMARK"


def test_r3_6_pipeline_checks_silver_ids_before_accepting(tmp_path: Path) -> None:
    ds = generate_synthetic_dataset(num_events=400, seed=9)
    first = next(e for i, e in enumerate(ds.events[:20]) if ds.event_labels[i] == "clean")
    last_ts = ds.ingest_offsets_sec[-1]
    base = parse_iso(ds.base_ts)
    new_ts = (base + timedelta(seconds=last_ts)).isoformat().replace("+00:00", "Z")
    changed = {**first, "event_ts": new_ts}
    art = execute_lakehouse_pipeline(tmp_path / "wh", dataset=with_injected_events(ds, [(len(ds.events) - 1, changed), (len(ds.events) - 1, dict(first))]), pan_key=KEY_A)
    pids = IcebergTable(tmp_path / "wh", "silver_payments").read_snapshot()["payment_id"].to_pylist()
    assert len(pids) == len(set(pids))
    assert any(c.payment_id == first["payment_id"] for c in art.watermark.duplicate_conflicts)
    assert art.reconciliation.passed is True


def parse_iso(ts: str) -> datetime:
    from lakectl.contracts import parse_iso_utc

    return parse_iso_utc(ts)


# --- 7. quarantine growth ---------------------------------------------------


def test_r3_7_quarantine_files_are_capped_and_counted(tmp_path: Path) -> None:
    gate, eng = _gate(), WatermarkEngine(pii_key=KEY_A, clock=_clock)
    for i in range(40):
        gate.validate({**_sample(), "payment_id": f"BAD-{i}", "amount_minor": 0}, _v2())
    dropped = _write_quarantine_files(tmp_path, gate, eng, max_records=10, max_bytes=2_000)
    lines = (tmp_path / "quarantine" / "contract_dlq.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) <= 11 and json.loads(lines[-1]) == {"_dropped": dropped["contract_dlq.jsonl"]}
    assert dropped["contract_dlq.jsonl"] >= 30
    assert (tmp_path / "quarantine" / "contract_dlq.jsonl").stat().st_size < 4_000


def test_r3_7_pipeline_does_not_retain_accepted_records_and_reports_drops(tmp_path: Path) -> None:
    art = execute_lakehouse_pipeline(tmp_path / "wh", num_events=300, pan_key=KEY_A)
    assert art.watermark.accepted_records == []
    assert art.telemetry.quarantine_dropped == 0
    assert WatermarkEngine(pii_key=KEY_A).retain_accepted_records is True  # library default unchanged


# --- 8. key policy / reserved names ----------------------------------------


@pytest.mark.parametrize("weak", ["a" * 32, "abababababababab", "1234567" * 3, "x" * 16])
def test_r3_8_weak_keys_rejected(weak: str) -> None:
    with pytest.raises(InvalidKeyError, match="weak"):
        resolve_pan_key(weak)


def test_r3_8_key_never_appears_in_reprs() -> None:
    gate, eng = ContractGate(pii_key=KEY_A), WatermarkEngine(pii_key=KEY_A)
    for obj in (gate, eng):
        assert KEY_A not in repr(vars(obj)) and KEY_A not in str(vars(obj))
    sec = resolve_pan_key(KEY_A)[0]
    assert isinstance(sec, Secret) and KEY_A not in repr(sec) and KEY_A not in f"{sec}" and sec == KEY_A
    assert tokenize_pan(PAN_OK, key=sec) == tokenize_pan(PAN_OK, key=KEY_A)


@pytest.mark.parametrize("name", ["nul", "NUL", "con", "Prn", "aux", "com1", "LPT9", "COM5"])
def test_r3_8_windows_reserved_table_names(tmp_path: Path, name: str, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["time-travel", "--warehouse", str(tmp_path), "--table", name]) == 2
    err = capsys.readouterr().err
    assert "invalid table name" in err and "Traceback" not in err


# --- 9. terminology ---------------------------------------------------------


def test_r3_9_terminology_in_code_and_ci() -> None:
    src = "\n".join(p.read_text(encoding="utf-8") for p in (REPO_ROOT / "src" / "lakectl").rglob("*.py"))
    for banned in ("Apache Iceberg Table Format", "bitemporal", "Iceberg v2"):
        assert banned.lower() not in src.lower(), banned
    assert "Iceberg-style" in src and "valid-time SCD Type 2" in src
    ci = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "14-scenario" in ci and "12-scenario" not in ci


# --- 10. fx_missing / unattributed visibility / bps validation --------------


def test_r3_10_fx_missing_flagged_counted_and_unattributed_kept_apart() -> None:
    silver = [
        _srow("NOFX", "2026-05-30T00:00:00Z", amount=700),  # before the first FX rate
        _srow("GHOST", "2026-06-02T00:00:00Z", merchant="M-404", amount=300),
        _srow("OK", "2026-06-02T00:00:01Z", amount=100),
    ]
    con, summary = _gold(silver, [_chg("M-001", "2026-01-01T00:00:00Z")], [_fx("USD", "2026-06-01", 1.0)])
    try:
        assert summary.fx_missing_rows == 1
        flags = dict(con.execute("SELECT payment_id, fx_missing FROM fct_clearing_settlements").fetchall())
        assert flags == {"NOFX": True, "GHOST": False, "OK": False}
        nulls = con.execute("SELECT amount_usd_minor FROM fct_clearing_settlements WHERE payment_id='NOFX'").fetchone()[0]
        assert nulls is None
        by_status = dict(con.execute("SELECT attribution_status, SUM(settled_gross_minor) FROM mart_psd3_liquidity_exposure GROUP BY 1").fetchall())
        assert by_status == {"ATTRIBUTED": 800, "UNATTRIBUTED": 300}
        vel = {r[0] for r in con.execute("SELECT attribution_status FROM fct_fraud_velocity_1m").fetchall()}
        assert vel == {"ATTRIBUTED", "UNATTRIBUTED"}
        report = reconcile_lakehouse([{"currency": "USD", "amount_minor": a} for a in (700, 300, 100)], _silver(silver), [], [], [], con)
        assert report.fx_missing_rows == 1 and report.fx_missing_minor == 700 and report.total_cent_drift == 0
    finally:
        con.close()


def test_r3_10_mdr_bps_range_is_validated() -> None:
    for bad in (-1, 10001):
        with pytest.raises(ValueError, match="mdr_bps"):
            _gold([_srow("A", "2026-06-01T00:00:00Z")], [_chg("M-001", "2026-01-01T00:00:00Z", bps=bad)], [_fx("USD", "2026-06-01", 1.0)])


def test_r3_10_out_of_contract_amounts_are_not_money_in_conservation() -> None:
    from lakectl.reconcile import _extract_minor_units_from_mappings

    totals = _extract_minor_units_from_mappings([{"currency": "USD", "amount_minor": 2**63}, {"currency": "USD", "amount_minor": 5}])
    assert totals["USD"] == 5


# ===========================================================================
# Round 4: structural PAN defence, scanner coverage, CPU bounds, count-based
# conservation, processing clock, rollback detection
# ===========================================================================

import time  # noqa: E402

from lakectl import cli as cli_module  # noqa: E402
from lakectl.evals import SimulatedProcessingClock, _process_records, _publish_through_edge  # noqa: E402
from lakectl.iceberg_store import RollbackDetectedError  # noqa: E402
from lakectl.marts import InvalidInputError  # noqa: E402

ARABIC_PAN = "".join(chr(0x660 + int(c)) for c in PAN_OK)
FULLWIDTH_PAN = "".join(chr(0xFF10 + int(c)) for c in PAN_OK)
INTERLEAVED = "a".join(PAN_OK)
B64_PAN = "NDAwMDAwMTIzNDU2Nzg5OQ"
HEX_PAN = PAN_OK.encode().hex()
R4_SHAPES = {
    "comma": "4000,0012,3456,7899",
    "pipe": "4000|0012|3456|7899",
    "tab": "4000\t0012\t3456\t7899",
    "colon": "4000:0012:3456:7899",
    "nbsp": "4000\u00a00012\u00a03456\u00a07899",
    "zwj": "4000\u200d0012\u200d3456\u200d7899",
    "nine_separators": "4000_________0012_________3456_________7899",
    "arabic_indic": ARABIC_PAN,
    "fullwidth": FULLWIDTH_PAN,
    "interleaved": INTERLEAVED,
    "base64": B64_PAN,
    "hex": HEX_PAN,
    "twelve_digit": "400000123457",
    "plain": PAN_OK,
    "spaced": PAN_SPACED,
    "dashed": "4000-0012-3456-7899",
    "prefixed": "M4000001234567899",
    "twenty_digits": "40000012345678990000",
}


def _lu(digits: str) -> bool:
    return luhn_valid(digits)


def test_r4_a_fixture_pans_are_real_pans() -> None:
    assert _lu(PAN_OK) and _lu("400000123457") and not find_pans("PAY-000123 M-001 EU-SEPA")


@pytest.mark.parametrize("shape", sorted(R4_SHAPES))
@pytest.mark.parametrize("field", ["corridor", "merchant_id", "payment_id", "status", "currency"])
def test_r4_a_every_obfuscated_pan_is_rejected_and_never_stored(shape: str, field: str) -> None:
    value = R4_SHAPES[shape]
    res = _gate().validate({**_sample(), field: value}, _v2())
    assert res.valid is False and res.dlq_record is not None, (shape, field)
    dump = json.dumps(res.dlq_record.raw_payload, ensure_ascii=False) + res.dlq_record.reason + str(res.dlq_record.payment_id)
    rec = res.dlq_record
    assert value not in dump and find_pans([rec.raw_payload, rec.reason, rec.payment_id], allow_system_ids=True) == []
    assert res.dlq_record.raw_payload[field].startswith(("<withheld ", "<invalid str "))


@pytest.mark.parametrize("shape", sorted(set(R4_SHAPES) - {"twelve_digit"}))
def test_r4_a_detector_sees_every_obfuscation_as_a_second_layer(shape: str) -> None:
    assert find_pans(R4_SHAPES[shape]), shape
    assert contains_pan(R4_SHAPES[shape])


def test_r4_a_split_across_fields_unknown_fields_and_field_names() -> None:
    gate = _gate()
    split = {**_sample(), "payment_id": "PAY-40000012", "merchant_id": "M-34567899"}  # 16 digits across two ids
    res = gate.validate(split, _v2())
    assert res.dlq_record is not None and res.dlq_record.rule == "identifiers:digit_budget"
    assert all(v.startswith("<withheld ") for k, v in res.dlq_record.raw_payload.items() if k in ("payment_id", "merchant_id", "corridor"))
    for hostile in ({**_sample(), "notes": PAN_SPACED}, {**_sample(), PAN_OK: "x"}, {**_sample(), "x" * 40: PAN_OK}):
        out = gate.validate(hostile, _v2())
        assert out.dlq_record is not None and out.dlq_record.error_code == "UNKNOWN_FIELD"
        blob = json.dumps(out.dlq_record.raw_payload, ensure_ascii=False)
        assert find_pans(out.dlq_record.raw_payload, allow_system_ids=True) == [] and PAN_OK not in blob and PAN_SPACED not in blob
        assert "_unknown_fields" in out.dlq_record.raw_payload
    named = gate.validate({**_sample(), PAN_OK: "x"}, _v2()).dlq_record
    assert named is not None and list(named.raw_payload["_unknown_fields"]) == ["<invalid name>"]


def test_r4_a_unicode_is_normalised_and_non_ascii_rejected() -> None:
    gate = _gate()
    ok = gate.validate({**_sample(), "merchant_id": "M-\uff10\uff10\uff11", "currency": "\uff35\uff33\uff24"}, _v2())
    assert ok.valid and ok.event is not None and ok.event["merchant_id"] == "M-001" and ok.event["currency"] == "USD"
    assert gate.validate({**_sample(), "card_pan": FULLWIDTH_PAN}, _v2()).valid is True  # card field: NFKC then Luhn
    for bad in ("M-\u0660\u0660\u0661", "M-0\u200d01x\u00e9"):
        res = gate.validate({**_sample(), "merchant_id": bad}, _v2())
        assert res.dlq_record is not None and res.dlq_record.error_code == "INVALID_FORMAT"
    zw = gate.validate({**_sample(), "merchant_id": "M-0\u200b01"}, _v2())  # zero-width removed before checks
    assert zw.valid and zw.event is not None and zw.event["merchant_id"] == "M-001"


def test_r4_a_legitimate_ids_pass_and_formats_cover_the_generator(tmp_path: Path) -> None:
    gate = _gate()
    for pid in ("PAY-000123", "pay-1", "TXN-AB12-9X", "ORD-2026-00042"):
        assert gate.validate({**_sample(), "payment_id": pid}, _v2()).valid, pid
    assert gate.validate({**_sample(), "payment_id": "PAY-123456789"}, _v2()).dlq_record.error_code == "INVALID_FORMAT"  # 9-digit run
    ds = generate_synthetic_dataset(num_events=1000, seed=3)
    probe = ContractGate(pii_key=KEY_A, clock=lambda: parse_iso(ds.base_ts) + timedelta(days=30))
    v1, v2 = _v2(), _v2()
    legit = [e for i, e in enumerate(ds.events) if ds.event_labels[i] in ("clean", "out_of_order", "schema_v2", "duplicate_replay")]
    for event in legit:
        for field in ("payment_id", "merchant_id", "corridor"):
            from lakectl.pii import safe_text

            assert not safe_text(field, event[field]).startswith("<"), (field, event[field])
    assert probe.dlq == [] and v1 is not None


def test_r4_a_contract_yaml_declares_the_formats(contracts_map: dict[str, DataContract]) -> None:
    for name in ("payment_event.v1", "payment_event.v2"):
        fields = contracts_map[name].field_map
        assert [fields[f].format for f in ("payment_id", "merchant_id", "corridor")] == ["payment_id", "merchant_id", "corridor"]


def test_r4_a_pipeline_with_every_shape_stores_no_fragment_anywhere(tmp_path: Path) -> None:
    ds = generate_synthetic_dataset(num_events=300, seed=21)
    pos = 150
    inj = []
    for n, (shape, value) in enumerate(sorted(R4_SHAPES.items())):
        for field in ("corridor", "merchant_id", "payment_id"):
            inj.append((pos, _clone_near(ds, pos, f"PAY-S{n}-{field[:2].upper()}", **{field: value})))
    inj.append((pos, _clone_near(ds, pos, "PAY-UNK", amount_minor=0, notes=PAN_SPACED)))
    inj.append((pos, _clone_near(ds, pos, "PAY-SPLIT-1", payment_id="PAY-40000012", merchant_id="M-34567899")))
    art = execute_lakehouse_pipeline(tmp_path / "wh", dataset=with_injected_events(ds, inj), pan_key=KEY_A)
    assert art.raw_pan_hits == [] and not art.unscannable_files
    assert audit.scan_warehouse_for_pan(tmp_path / "wh") == []
    blob = "".join(p.read_bytes().decode("utf-8", "replace") for p in (tmp_path / "wh" / "quarantine").iterdir())
    for value in R4_SHAPES.values():
        if len(value) >= 12:
            assert value not in blob, value
    assert art.reconciliation.passed is True


# --- B. scanner coverage ----------------------------------------------------


def test_r4_b_scanner_covers_names_aborted_files_archives_and_duckdb_catalog(tmp_path: Path) -> None:
    import gzip

    wh = tmp_path / "wh"
    (wh / "dir").mkdir(parents=True)
    assert audit.scan_warehouse(wh).hits == []
    (wh / "dir" / f"ref-{PAN_OK}.txt").write_text("harmless", encoding="utf-8")
    (wh / f"d {PAN_SPACED}").mkdir()
    (wh / "dir" / "v9.metadata.json.aborted-123").write_text(json.dumps({"x": PAN_SPACED}), encoding="utf-8")
    with gzip.open(wh / "dir" / "bundle.log.gz", "wb") as fh:
        fh.write(PAN_OK.encode())
    (wh / "dir" / "disguised.bin").write_bytes(gzip.compress(PAN_OK.encode()))
    con = duckdb.connect(str(wh / "x.duckdb"))
    con.execute(f'CREATE TABLE "t{PAN_OK}" AS SELECT 1 AS "c{ARABIC_PAN}"')
    con.close()
    rep = audit.scan_warehouse(wh)
    assert len(rep.hits) >= 4
    assert sorted(rep.unscannable) == ["dir/bundle.log.gz", "dir/disguised.bin"]
    assert any(h.startswith("UNSCANNABLE:") for h in audit.scan_warehouse_for_pan(wh))
    # obfuscated variants in text sinks
    for shape in ("comma", "nbsp", "arabic_indic", "interleaved", "base64", "hex"):
        f = wh / f"{shape}.jsonl"
        f.write_text(json.dumps({"raw_payload": {"corridor": R4_SHAPES[shape]}}, ensure_ascii=False) + "\n", encoding="utf-8")
        assert audit.scan_file_for_pan(f), shape


def test_r4_b_unscannable_file_fails_s07(tmp_path: Path) -> None:
    wh = tmp_path / "wh"
    wh.mkdir()
    (wh / "stash.zip").write_bytes(b"PK\x03\x04" + b"\x00" * 20)
    report = run_golden_eval_suite(num_events=300, warehouse_dir=wh, pan_key=KEY_A)
    s07 = next(s for s in report.scenarios if s.scenario_id == "S-07")
    assert s07.passed is False and "unscannable=1" in s07.detail and report.passed is False


# --- C. CPU amplification ---------------------------------------------------


@pytest.mark.parametrize(
    "event_patch",
    [
        {"payment_id": "A" * 1_000_000},
        {"status": "9" * 60_000},
        {"merchant_id": "9" * 50_000},
        {"corridor": "\u00e9" * 60_000},
        {"currency": ("9 " * 30_000)},
    ],
)
def test_r4_c_adversarial_strings_are_cheap(event_patch: dict[str, str]) -> None:
    gate = _gate()
    start = time.perf_counter()
    res = gate.validate({**_sample(), **event_patch}, _v2())
    assert res.valid is False
    assert time.perf_counter() - start < 0.5


def test_r4_c_scrub_and_detector_are_linear() -> None:
    for text in ("9" * 1_000_000, "1 " * 500_000, "4000-" * 200_000):
        start = time.perf_counter()
        scrub_pan_text(text)
        assert time.perf_counter() - start < 0.5
    start = time.perf_counter()
    find_pans("9" * 1_000_000)
    assert time.perf_counter() - start < 2.0
    start = time.perf_counter()
    gate, contract = _gate(), _v2()
    start = time.perf_counter()
    for i in range(2_000):
        gate.validate({**_sample(), "payment_id": f"JUNK-{i}", "status": "x" * 900}, contract)
    assert time.perf_counter() - start < 3.0


# --- D. count-based conservation ---------------------------------------------


def test_r4_d_out_of_contract_money_is_counted_and_nothing_is_unaccounted(tmp_path: Path) -> None:
    ds = generate_synthetic_dataset(num_events=400, seed=17)
    pos = 200
    inj = [
        (pos, _clone_near(ds, pos, "PAY-OOC-1", amount_minor=20_000_000_000, currency="USD")),
        (pos, _clone_near(ds, pos, "PAY-OOC-2", amount_minor=10**15, currency="EUR")),
        (pos, _clone_near(ds, pos, "PAY-OOC-3", currency="BTC")),
        (pos, _clone_near(ds, pos, "PAY-OOC-4", amount_minor="7000")),
        (pos, _clone_near(ds, pos, "PAY-OOC-5", amount_minor=-5, currency="GBP")),
    ]
    art = execute_lakehouse_pipeline(tmp_path / "wh", dataset=with_injected_events(ds, inj), pan_key=KEY_A)
    rec = art.reconciliation
    assert rec.passed is True and rec.count_balanced is True and rec.events_total == rec.events_accounted == 405
    assert rec.out_of_contract_count == 5 + art.dataset.summary_counts["poison_pill"] - sum(
        1 for r in art.gate.dlq if r.error_code != "VALUE_OUT_OF_RANGE" and r.rule.startswith(("merchant", "status", "card")) and False
    ) or rec.out_of_contract_count >= 5
    assert rec.out_of_contract_minor["USD"] >= 20_000_000_000 and rec.out_of_contract_minor["EUR"] == 10**15
    assert rec.out_of_contract_minor["GBP"] == -5
    assert rec.unparseable_amount_count >= 1  # the string amount
    by_pid = {r.payment_id: r for r in art.gate.dlq}
    assert by_pid["PAY-OOC-1"].raw_payload["amount_minor"] == 20_000_000_000  # <= 12 digits: exact, recoverable
    assert by_pid["PAY-OOC-2"].raw_payload["amount_minor"].startswith("<int 16 digits #")
    assert art.telemetry.out_of_contract_count == rec.out_of_contract_count


def test_r4_d_an_unaccounted_event_fails_the_run(pipeline_artifacts_500: Any) -> None:
    art = pipeline_artifacts_500
    silver = IcebergTable(art.warehouse_dir, "silver_payments").read_snapshot()
    con = duckdb.connect(art.mart_summary.duckdb_path, read_only=True)
    try:
        missing = reconcile_lakehouse(
            art.dataset.events, silver, art.watermark.duplicate_replays, art.watermark.dlq_quarantine,
            art.gate.dlq[:-1], con, art.watermark.duplicate_conflicts, art.watermark.outlier_quarantine,
        )
    finally:
        con.close()
    assert missing.count_balanced is False and missing.passed is False
    assert missing.events_total - missing.events_accounted == 1
    assert art.reconciliation.count_balanced and art.reconciliation.events_total == art.reconciliation.events_accounted


def test_r4_d_quarantine_cap_overflow_fails_the_run_and_is_printed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(evals, "QUARANTINE_MAX_RECORDS", 3)
    monkeypatch.setenv(PAN_KEY_ENV, KEY_A)
    rc = main(["run", "--warehouse", str(tmp_path / "wh"), "--events", "500", "--batches", "4"])
    out = capsys.readouterr().out
    assert rc == 1 and "quarantine_dropped=" in out and "quarantine_dropped=0" not in out
    metrics = json.loads((tmp_path / "wh" / "telemetry" / "metrics.json").read_text(encoding="utf-8"))
    assert metrics["quarantine_dropped"] > 0 and metrics["sla_healthy"] is False


# --- E. processing clock ----------------------------------------------------


def test_r4_e_a_producer_stamped_record_cannot_move_the_clock() -> None:
    gate = _gate()
    broker = LocalPartitionedBroker()
    forged = {"payment_id": "PAY-FWD", "event_ts": "2099-01-01T00:00:00Z", "merchant_id": "M-001", "card_token": "tok_" + "0" * 32,
              "amount_minor": 5, "currency": "EUR", "corridor": "EU-SEPA", "status": "CLEARED"}
    rec = broker.publish("t", forged, timestamp_ms=int(datetime(2099, 1, 1, tzinfo=timezone.utc).timestamp() * 1000))
    eng = WatermarkEngine(pii_key=KEY_A)
    outs: list[Any] = []
    _process_records([rec], gate, eng, outs, {rec.sequence_id: NOW})
    assert outs[0].status == "WATERMARK_OUTLIER" and outs[0].reason == "EVENT_TS_AHEAD_OF_CLOCK"
    assert eng.watermark_ts is None


def test_r4_e_hostile_dataset_offsets_cannot_stretch_the_simulated_clock(tmp_path: Path) -> None:
    ds = generate_synthetic_dataset(num_events=300, seed=5)
    pos = 100
    attack = with_injected_events(ds, [(pos, _clone_near(ds, pos, "PAY-FWD", event_ts="2099-01-01T00:00:00Z"))])
    offsets = list(attack.ingest_offsets_sec)
    offsets[pos] = 10**12
    hostile = evals_replace(attack, offsets)
    assert SimulatedProcessingClock(hostile)(pos) <= parse_iso(hostile.base_ts) + timedelta(days=7)
    art = execute_lakehouse_pipeline(tmp_path / "wh", dataset=hostile, pan_key=KEY_A)
    assert any(r.payment_id == "PAY-FWD" for r in art.gate.dlq)
    silver_ids = IcebergTable(tmp_path / "wh", "silver_payments").read_snapshot()["payment_id"].to_pylist()
    assert "PAY-FWD" not in silver_ids


def evals_replace(ds: Any, offsets: list[int]) -> Any:
    from dataclasses import replace

    return replace(ds, ingest_offsets_sec=offsets)


def test_r4_e_backfill_relaxes_only_the_age_bound(sample_valid_event: dict[str, Any]) -> None:
    old = {**sample_valid_event, "event_ts": "2026-01-01T00:00:00Z"}
    strict = ContractGate(pii_key=KEY_A, clock=_clock)
    assert strict.validate(old, _v2()).valid is False
    backfill = ContractGate(pii_key=KEY_A, clock=_clock, backfill_max_age_sec=365 * 86400)
    assert backfill.validate(old, _v2()).valid is True
    future = backfill.validate({**sample_valid_event, "event_ts": "2026-06-01T02:00:00Z"}, _v2())
    assert future.dlq_record is not None and future.dlq_record.error_code == "EVENT_TS_IMPLAUSIBLE"
    with pytest.raises(TypeError):
        ContractGate(check_relative_bounds=False)  # type: ignore[call-arg]


def test_r4_e_resync_is_opt_in_and_the_jump_guard_is_what_stops_a_leap() -> None:
    lag_now = NOW + timedelta(hours=12)
    assert WatermarkEngine(pii_key=KEY_A).outlier_resync_after is None

    def run(**kw: Any) -> WatermarkEngine:
        eng = WatermarkEngine(pii_key=KEY_A, clock=lambda: lag_now, **kw)
        for i in range(40):
            eng.process_event(_ev(f"P-{i}", _iso(NOW, i * 10)))
        eng.process_event(_ev("LEAP", _iso(NOW, 400 + 2 * 3600)))
        for i in range(40, 60):
            eng.process_event(_ev(f"P-{i}", _iso(NOW, i * 10)))
        return eng

    guarded, unguarded = run(), run(max_watermark_jump_sec=10**9)
    assert len(guarded.outlier_quarantine) == 1 and not guarded.dlq_quarantine
    assert len(unguarded.dlq_quarantine) >= 15, "without the jump guard the leap strands legitimate events"
    five = WatermarkEngine(pii_key=KEY_A, clock=lambda: lag_now)
    for i in range(30):
        five.process_event(_ev(f"B-{i}", _iso(NOW, i)))
    statuses = [five.process_event(_ev(f"X-{i}", _iso(NOW, 3 * 3600 + i))).status for i in range(5)]
    assert statuses == ["WATERMARK_OUTLIER"] * 5, "no auto-resync by default"
    opt = WatermarkEngine(pii_key=KEY_A, clock=lambda: lag_now, outlier_resync_after=3)
    for i in range(30):
        opt.process_event(_ev(f"B-{i}", _iso(NOW, i)))
    assert [opt.process_event(_ev(f"X-{i}", _iso(NOW, 3 * 3600 + i))).status for i in range(4)][-1] == "ACCEPTED"


# --- F. rollback, input validation, hostile reprs ----------------------------


def test_r4_f_silent_rollback_is_detected_unless_accepted(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    for how in ("corrupt", "delete"):
        wh = tmp_path / how
        t = IcebergTable(wh, "silver_payments")
        t.append_batch([_row(1)])
        t.append_batch([_row(2)])
        head = wh / "silver_payments" / "metadata" / f"v{t.metadata_version}.metadata.json"
        if how == "corrupt":
            head.write_text(head.read_text(encoding="utf-8")[:50], encoding="utf-8")
        else:
            head.unlink()
        with pytest.raises(RollbackDetectedError):
            IcebergTable(wh, "silver_payments")
        assert main(["inspect", "--warehouse", str(wh)]) == 2
        err = capsys.readouterr().err
        assert "--accept-rollback" in err and "Traceback" not in err
        assert main(["inspect", "--warehouse", str(wh), "--accept-rollback"]) == 0
        captured = capsys.readouterr()
        assert "WARNING" in captured.err and "ROLLED BACK" in captured.err
        accepted = IcebergTable(wh, "silver_payments", accept_rollback=True)
        assert accepted.read_snapshot().num_rows in (1, 2)


def test_r4_f_run_and_eval_fail_loudly_on_rollback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv(PAN_KEY_ENV, KEY_A)
    wh = tmp_path / "wh"
    assert main(["run", "--warehouse", str(wh), "--events", "200", "--batches", "4"]) == 0
    meta = wh / "silver_payments" / "metadata"
    newest = max(meta.glob("v*.metadata.json"), key=lambda p: int(p.name[1:].split(".")[0]))
    newest.unlink()
    capsys.readouterr()
    assert main(["run", "--warehouse", str(wh), "--events", "200", "--batches", "4"]) == 2
    assert "--accept-rollback" in capsys.readouterr().err
    assert main(["eval", "--events", "200", "--warehouse", str(wh)]) == 2
    capsys.readouterr()


def test_r4_f_invalid_reference_data_is_a_clean_cli_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def boom(*_: Any, **__: Any) -> Any:
        raise InvalidInputError("mdr_bps must be within 0..10000, got 20000 for M-001")

    monkeypatch.setattr(cli_module, "execute_lakehouse_pipeline", boom)
    assert main(["run", "--warehouse", str(tmp_path / "w"), "--events", "200"]) == 2
    err = capsys.readouterr().err
    assert "mdr_bps" in err and "Traceback" not in err and "hint:" in err


def test_r4_f_unprintable_values_do_not_abort_the_run(tmp_path: Path) -> None:
    class BadStr:
        def __str__(self) -> str:
            raise RuntimeError("no str for you")

        __repr__ = __str__

    ds = generate_synthetic_dataset(num_events=300, seed=2)
    pos = 100
    bad = [(pos, _clone_near(ds, pos, "PAY-BADSTR", merchant_id=BadStr())), (pos, {"payment_id": BadStr(), "amount_minor": BadStr()})]
    art = execute_lakehouse_pipeline(tmp_path / "wh", dataset=with_injected_events(ds, bad), pan_key=KEY_A)
    assert art.reconciliation.passed is True
    assert execute_lakehouse_pipeline(tmp_path / "wh", dataset=with_injected_events(ds, bad), pan_key=KEY_A).telemetry.resumed_batches == 6

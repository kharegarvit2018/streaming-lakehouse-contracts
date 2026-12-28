"""Unit tests for Apache Iceberg v2 metadata, ACID snapshots, schema evolution, time-travel, and compaction."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow.compute as pc
import pytest

from lakectl.iceberg_store import IcebergTable
from lakectl.pii import sanitize_payment_event


def _make_silver_row(idx: int, amount_minor: int = 1000, v2: bool = False) -> dict[str, Any]:
    raw = {
        "payment_id": f"PAY-{idx:05d}",
        "event_ts": f"2026-06-01T00:{idx % 60:02d}:00Z",
        "merchant_id": "M-001",
        "card_pan": f"4000009999888{idx:03d}",
        "amount_minor": amount_minor,
        "currency": "USD",
        "corridor": "US-DOM",
        "status": "CLEARED",
        "client_ip": "10.0.5.42",
    }
    row = sanitize_payment_event(raw)
    if v2:
        row["sca_3ds_status"] = "FRICTIONLESS"
        row["device_risk_score"] = 0.12
    return row


def test_iceberg_v2_lifecycle_evolution_time_travel_and_compaction(tmp_path: Path) -> None:
    table = IcebergTable(tmp_path, table_name="silver_payments")
    assert table.metadata["format-version"] == 2
    assert table.current_snapshot_id is None
    assert table.read_snapshot().num_rows == 0

    with pytest.raises(ValueError, match="at least 1 record"):
        table.append_batch([])
    with pytest.raises(RuntimeError, match="empty Iceberg table"):
        table.compact_small_files()
    with pytest.raises(ValueError, match="target_files must be >= 1"):
        table.compact_small_files(target_files=0)

    # Append 3 v1 micro-batches
    snap1 = table.append_batch([_make_silver_row(1, 1000), _make_silver_row(2, 2000)])
    snap2 = table.append_batch([_make_silver_row(3, 3000)])
    snap3 = table.append_batch([_make_silver_row(4, 4000)])
    assert snap1["parent-snapshot-id"] is None
    assert snap2["parent-snapshot-id"] == snap1["snapshot-id"]
    assert len(table.active_data_files()) == 3

    pre_v2_snap_id = snap3["snapshot-id"]

    # Zero-rewrite v2 schema evolution (idempotent)
    schema_v2 = table.evolve_schema_v2()
    assert schema_v2["schema-id"] == 1
    assert table.evolve_schema_v2()["schema-id"] == 1

    # Append v2 batch with sca_3ds_status & device_risk_score
    table.append_batch([_make_silver_row(5, 5000, v2=True), _make_silver_row(6, 6000, v2=True)])
    assert len(table.active_data_files()) == 4

    # Reload from disk via version-hint.text to prove persistence
    reloaded = IcebergTable(tmp_path, table_name="silver_payments")
    current_tbl = reloaded.read_snapshot()
    assert current_tbl.num_rows == 6
    assert int(pc.sum(current_tbl["amount_minor"]).as_py()) == 21000
    assert "sca_3ds_status" in current_tbl.column_names
    assert current_tbl["sca_3ds_status"].null_count == 4

    # Time-travel AS OF pre-v2 snapshot restores exact 4-row v1 state
    as_of_v1 = reloaded.read_snapshot(pre_v2_snap_id)
    assert as_of_v1.num_rows == 4
    assert int(pc.sum(as_of_v1["amount_minor"]).as_py()) == 10000
    assert "sca_3ds_status" not in as_of_v1.column_names

    with pytest.raises(KeyError):
        reloaded.read_snapshot(999999999)

    # Compact 4 small files -> 2 files -> 1 file, verifying 0 row/cent loss & preserved time-travel
    comp_two = reloaded.compact_small_files(target_files=2)
    assert comp_two["files_before"] == 4
    assert comp_two["files_after"] == 2
    assert comp_two["rows_preserved"] == 6
    assert comp_two["minor_units_preserved"] == 21000

    comp_one = reloaded.compact_small_files(target_files=1)
    assert comp_one["files_before"] == 2
    assert comp_one["files_after"] == 1
    assert reloaded.snapshots[-1]["summary"]["operation"] == "replace"
    assert reloaded.read_snapshot(pre_v2_snap_id).num_rows == 4


def test_iceberg_acid_upsert_merge_deduplication(tmp_path: Path) -> None:
    table = IcebergTable(tmp_path, table_name="merge_test")
    r1 = _make_silver_row(1, 1500)
    r2 = _make_silver_row(2, 2500)
    snap_init = table.append_batch([r1, r2])

    # Upsert updates PAY-00002 amount, deduplicates repeated PAY-00003, and keeps snap_init readable
    r2_updated = {**r2, "amount_minor": 3500}
    r3 = _make_silver_row(3, 4000)
    snap_merge = table.upsert_merge([r2_updated, r3, r3], key="payment_id")
    assert snap_merge["summary"]["operation"] == "overwrite"

    merged_tbl = table.read_snapshot()
    assert merged_tbl.num_rows == 3
    assert int(pc.sum(merged_tbl["amount_minor"]).as_py()) == 1500 + 3500 + 4000
    assert int(pc.sum(table.read_snapshot(snap_init["snapshot-id"])["amount_minor"]).as_py()) == 4000

    with pytest.raises(ValueError, match="missing merge key"):
        table.upsert_merge([{"amount_minor": 100}], key="payment_id")

"""End-to-end tests for the 14-Scenario Golden Chaos Suite, `lakectl` CLI subcommands, and telemetry."""

from __future__ import annotations

import json
import runpy
import sys
from pathlib import Path

import pytest

from lakectl.cli import main
from lakectl.evals import execute_lakehouse_pipeline, run_golden_eval_suite
from lakectl.telemetry import PipelineTelemetry


def test_golden_eval_suite_all_14_scenarios_pass(tmp_path: Path) -> None:
    report = run_golden_eval_suite(num_events=500, seed=42, warehouse_dir=tmp_path / "eval_wh")
    assert report.passed is True
    assert report.passed_count == 14
    assert report.total_count == 14
    assert report.cent_drift == 0
    assert report.dup_settlements == 0
    assert report.dialects_passed == 3
    assert report.banner == "scenarios 14/14 | cent_drift 0 | dup_settlements 0 | dialects 3/3 | PASS"

    with pytest.raises(ValueError, match="num_batches must be >= 2"):
        execute_lakehouse_pipeline(tmp_path / "bad_batches", num_events=200, num_batches=1)


def test_cli_run_time_travel_compact_inspect_and_transpile(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    wh = tmp_path / "cli_wh"

    # 1. lakectl run
    rc_run = main(["run", "--warehouse", str(wh), "--events", "500", "--batches", "4"])
    assert rc_run == 0
    out_run = capsys.readouterr().out
    assert "cent_drift=0" in out_run

    manifest = json.loads((wh / "run_manifest.json").read_text(encoding="utf-8"))
    pre_v2_id = manifest["pre_v2_snapshot_id"]

    # 2. lakectl time-travel (list snapshots & AS OF snapshot_id)
    assert main(["time-travel", "--warehouse", str(wh)]) == 0
    assert "snapshot_id=" in capsys.readouterr().out

    assert main(["time-travel", "--warehouse", str(wh), "--snapshot-id", str(pre_v2_id)]) == 0
    tt_out = capsys.readouterr().out
    assert f"time-travel AS OF {pre_v2_id}" in tt_out

    # 3. lakectl compact
    assert main(["compact", "--warehouse", str(wh), "--target-files", "1"]) == 0
    comp_out = capsys.readouterr().out
    assert "files 4->1" in comp_out

    # 4. lakectl inspect
    assert main(["inspect", "--warehouse", str(wh)]) == 0
    insp_doc = json.loads(capsys.readouterr().out)
    assert insp_doc["iceberg_format_version"] == 2
    assert insp_doc["active_parquet_files"] == 1
    assert insp_doc["sla_healthy"] is True

    # 5. lakectl transpile
    sql_dir = tmp_path / "sql_out"
    assert main(["transpile", "--model", "dim_merchant_scd2", "--output-dir", str(sql_dir)]) == 0
    capsys.readouterr()
    assert (sql_dir / "snowflake" / "dim_merchant_scd2.sql").exists()
    assert (sql_dir / "databricks" / "dim_merchant_scd2.sql").exists()
    assert (sql_dir / "bigquery" / "dim_merchant_scd2.sql").exists()

    with pytest.raises(ValueError, match="Unknown model"):
        main(["transpile", "--model", "nonexistent_model"])


def test_cli_eval_and_module_main_entrypoint(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    assert main(["eval", "--events", "300", "--json"]) == 0
    eval_out = capsys.readouterr().out
    assert "scenarios 14/14 | cent_drift 0 | dup_settlements 0 | dialects 3/3 | PASS" in eval_out

    monkeypatch.setattr(sys, "argv", ["lakectl", "eval", "--events", "300"])
    with pytest.raises(SystemExit) as exc_info:
        runpy.run_module("lakectl", run_name="__main__")
    assert exc_info.value.code == 0
    main_out = capsys.readouterr().out
    assert "scenarios 14/14 | cent_drift 0 | dup_settlements 0 | dialects 3/3 | PASS" in main_out

    tel = PipelineTelemetry(cent_drift=2)
    assert tel.sla_healthy is False
    out_file = tel.write_json(tmp_path / "tel.json")
    assert json.loads(out_file.read_text(encoding="utf-8"))["sla_healthy"] is False

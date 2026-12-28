"""End-to-end streaming pipeline runner and 12-Scenario Golden Chaos Evaluation Suite."""

from __future__ import annotations

import json
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import pyarrow.compute as pc

from lakectl.broker import LocalPartitionedBroker
from lakectl.contracts import (
    CompatibilityResult,
    ContractGate,
    SchemaRegistry,
    default_contracts_dir,
)
from lakectl.iceberg_store import IcebergTable
from lakectl.marts import TARGET_DIALECTS, MartBuildSummary, build_gold_marts, transpile_models
from lakectl.pii import is_valid_card_token, scan_for_raw_pan
from lakectl.reconcile import ReconciliationReport, SORTED_CURRENCIES, reconcile_lakehouse
from lakectl.synth import SyntheticClearingDataset, generate_synthetic_dataset
from lakectl.telemetry import PipelineTelemetry
from lakectl.watermark import WatermarkEngine, WatermarkOutcome


@dataclass(frozen=True)
class ScenarioResult:
    """Result of a single named invariant in the 12-scenario Golden Chaos Suite."""

    scenario_id: str
    title: str
    passed: bool
    detail: str


@dataclass(frozen=True)
class PipelineExecutionArtifacts:
    """Artifacts produced by a full Bronze -> Silver (Iceberg v2) -> Gold (DuckDB) run."""

    warehouse_dir: Path
    dataset: SyntheticClearingDataset
    v2_compatibility: CompatibilityResult
    v3_compatibility: CompatibilityResult
    gate: ContractGate
    watermark: WatermarkEngine
    outcomes: list[WatermarkOutcome]
    pre_v2_snapshot_id: int
    pre_v2_row_count: int
    pre_v2_minor_sum: int
    latest_snapshot_id: int
    active_files_after_ingest: int
    mart_summary: MartBuildSummary
    reconciliation: ReconciliationReport
    raw_pan_hits: list[str]
    all_tokens_valid: bool
    card_pan_columns_present: bool
    scd2_temporal_checks: dict[str, Any]
    telemetry: PipelineTelemetry


@dataclass(frozen=True)
class EvalSuiteReport:
    """Summary of the 12-Scenario Golden Chaos Suite."""

    scenarios: list[ScenarioResult]
    passed_count: int
    total_count: int
    cent_drift: int
    dup_settlements: int
    dialects_passed: int
    dialects_total: int
    passed: bool
    banner: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "scenarios": [asdict(s) for s in self.scenarios],
            "passed_count": self.passed_count,
            "total_count": self.total_count,
            "cent_drift": self.cent_drift,
            "dup_settlements": self.dup_settlements,
            "dialects_passed": self.dialects_passed,
            "dialects_total": self.dialects_total,
            "passed": self.passed,
            "banner": self.banner,
        }


def execute_lakehouse_pipeline(
    warehouse_dir: str | Path,
    num_events: int = 5000,
    seed: int = 42,
    num_batches: int = 6,
    contracts_dir: str | Path | None = None,
) -> PipelineExecutionArtifacts:
    """Execute the full contract-gated streaming pipeline into `warehouse_dir`."""
    if num_batches < 2:
        raise ValueError("num_batches must be >= 2 to exercise pre-v2 and post-v2 phases")

    wh_path = Path(warehouse_dir)
    wh_path.mkdir(parents=True, exist_ok=True)
    telemetry = PipelineTelemetry()

    with telemetry.measure("contracts"):
        contracts = SchemaRegistry.from_directory(contracts_dir or default_contracts_dir())
        v1_contract = contracts["payment_event.v1"]
        v2_contract = contracts["payment_event.v2"]
        v3_breaking = contracts["payment_event.v3_breaking"]

        registry = SchemaRegistry()
        registry.register(v1_contract)
        v2_compat = SchemaRegistry.check_compatibility(v1_contract, v2_contract, mode="BACKWARD")
        registry.register(v2_contract)
        v3_compat = SchemaRegistry.check_compatibility(v1_contract, v3_breaking, mode="BACKWARD")

    with telemetry.measure("synth_and_broker"):
        dataset = generate_synthetic_dataset(num_events=num_events, seed=seed)
        broker = LocalPartitionedBroker(partitions=4)
        topic = "aegispay.payments.raw"
        group_id = "lakectl-silver-ingestor"
        broker.publish_batch(topic, dataset.events)

    gate = ContractGate()
    watermark = WatermarkEngine(allowed_lateness_sec=120, window_sec=60, slide_sec=60)
    iceberg_table = IcebergTable(wh_path, table_name="silver_payments")
    outcomes: list[WatermarkOutcome] = []

    pre_batches = num_batches // 2
    post_batches = num_batches - pre_batches
    cutover = dataset.v2_cutover_index

    # Split [0..cutover) into `pre_batches` and [cutover..num_events) into `post_batches`
    batch_sizes: list[tuple[int, bool]] = []
    rem_pre = cutover
    for b in range(pre_batches):
        sz = rem_pre // (pre_batches - b)
        batch_sizes.append((sz, False))
        rem_pre -= sz

    rem_post = num_events - cutover
    for b in range(post_batches):
        sz = rem_post // (post_batches - b)
        batch_sizes.append((sz, True))
        rem_post -= sz

    pre_v2_snapshot_id: int | None = None
    pre_v2_row_count = 0
    pre_v2_minor_sum = 0
    evolved = False

    with telemetry.measure("stream_ingest_and_iceberg"):
        for batch_len, is_v2_phase in batch_sizes:
            if is_v2_phase and not evolved:
                assert iceberg_table.current_snapshot_id is not None
                pre_v2_snapshot_id = iceberg_table.current_snapshot_id
                pre_tbl = iceberg_table.read_snapshot(pre_v2_snapshot_id)
                pre_v2_row_count = pre_tbl.num_rows
                pre_v2_minor_sum = int(pc.sum(pre_tbl["amount_minor"]).as_py() or 0)
                iceberg_table.evolve_schema_v2()
                evolved = True

            polled = broker.poll(topic, group_id, max_records=batch_len)
            active_contract = v2_contract if is_v2_phase else v1_contract
            batch_sanitized: list[dict[str, Any]] = []

            for rec in polled:
                val_res = gate.validate(rec.value, active_contract)
                if not val_res.valid or val_res.event is None:
                    continue
                outcome = watermark.process_event(val_res.event)
                outcomes.append(outcome)
                if outcome.status == "ACCEPTED" and outcome.sanitized_record is not None:
                    batch_sanitized.append(outcome.sanitized_record)

            if batch_sanitized:
                iceberg_table.append_batch(batch_sanitized)
            broker.commit(topic, group_id)

    assert pre_v2_snapshot_id is not None
    assert iceberg_table.current_snapshot_id is not None
    latest_snapshot_id = iceberg_table.current_snapshot_id
    active_files_after_ingest = len(iceberg_table.active_data_files())
    silver_tbl = iceberg_table.read_snapshot()

    duckdb_file = wh_path / "gold_marts.duckdb"
    with telemetry.measure("gold_marts_and_reconcile"):
        gold_con, mart_summary = build_gold_marts(
            silver_table=silver_tbl,
            merchants_changelog=dataset.merchants_changelog,
            fx_rates=dataset.fx_rates,
            duckdb_path=duckdb_file,
        )
        try:
            reconciliation = reconcile_lakehouse(
                bronze_events=dataset.events,
                silver_table=silver_tbl,
                duplicate_replays=watermark.duplicate_replays,
                dlq_late=watermark.dlq_quarantine,
                dlq_contract=gate.dlq,
                gold_con=gold_con,
            )

            # Audit PII across Silver and all Gold tables
            silver_rows = silver_tbl.to_pylist()
            raw_pan_hits = list(scan_for_raw_pan(silver_rows))
            card_pan_columns_present = "card_pan" in silver_tbl.column_names

            for tbl_name in mart_summary.table_counts:
                col_info = gold_con.execute(f"DESCRIBE {tbl_name}").fetchall()
                col_names = [str(c[0]) for c in col_info]
                if "card_pan" in col_names:
                    card_pan_columns_present = True
                rows = gold_con.execute(f"SELECT * FROM {tbl_name}").fetchall()
                raw_pan_hits.extend(scan_for_raw_pan(rows))

            silver_tokens_ok = all(is_valid_card_token(r.get("card_token")) for r in silver_rows)
            gold_tokens = [
                r[0]
                for r in gold_con.execute("SELECT card_token FROM fct_clearing_settlements").fetchall()
            ]
            gold_tokens_ok = all(is_valid_card_token(tok) for tok in gold_tokens)
            all_tokens_valid = silver_tokens_ok and gold_tokens_ok and len(silver_rows) > 0

            # Audit point-in-time SCD2 temporal attribution (S-10)
            pre_row = gold_con.execute(
                "SELECT risk_tier, mdr_bps FROM fct_clearing_settlements WHERE payment_id = ?",
                [dataset.pinned_pre_change_payment_id],
            ).fetchone()
            post_row = gold_con.execute(
                "SELECT risk_tier, mdr_bps FROM fct_clearing_settlements WHERE payment_id = ?",
                [dataset.pinned_post_change_payment_id],
            ).fetchone()

            misattributed_evolving = int(
                gold_con.execute(
                    """
                    SELECT COUNT(*)
                    FROM int_payments_pit_enriched
                    WHERE merchant_id IN (
                        'M-001','M-002','M-003','M-004','M-005','M-006',
                        'M-007','M-008','M-009','M-010','M-011','M-012'
                    )
                    AND (
                        (event_ts < CAST('2026-06-01T03:00:00Z' AS TIMESTAMPTZ) AND (risk_tier <> 'LOW' OR mdr_bps <> 180))
                        OR
                        (event_ts >= CAST('2026-06-01T03:00:00Z' AS TIMESTAMPTZ) AND (risk_tier <> 'HIGH_RISK' OR mdr_bps <> 295))
                    )
                    """
                ).fetchone()[0]
            )

            scd2_temporal_checks = {
                "pinned_pre": {"risk_tier": pre_row[0], "mdr_bps": int(pre_row[1])} if pre_row else None,
                "pinned_post": {"risk_tier": post_row[0], "mdr_bps": int(post_row[1])} if post_row else None,
                "misattributed_evolving_rows": misattributed_evolving,
            }
        finally:
            gold_con.close()

    ooo_recovered = sum(1 for o in outcomes if o.status == "ACCEPTED" and o.was_out_of_order)
    telemetry.bronze_events_total = len(dataset.events)
    telemetry.silver_accepted_total = silver_tbl.num_rows
    telemetry.out_of_order_recovered = ooo_recovered
    telemetry.duplicate_replays_suppressed = len(watermark.duplicate_replays)
    telemetry.dlq_contract_quarantined = len(gate.dlq)
    telemetry.dlq_late_quarantined = len(watermark.dlq_quarantine)
    telemetry.raw_pan_leaks = len(raw_pan_hits)
    telemetry.cent_drift = reconciliation.total_cent_drift
    telemetry.duplicate_settlements = reconciliation.duplicate_settlements
    telemetry.iceberg_snapshots = len(iceberg_table.snapshots)
    telemetry.active_parquet_files = active_files_after_ingest
    telemetry.max_event_ts = watermark.max_event_ts
    telemetry.watermark_ts = watermark.watermark_ts
    telemetry.write_json(wh_path / "telemetry" / "metrics.json")

    manifest_summary = {
        "pre_v2_snapshot_id": pre_v2_snapshot_id,
        "pre_v2_row_count": pre_v2_row_count,
        "pre_v2_minor_sum": pre_v2_minor_sum,
        "latest_snapshot_id": latest_snapshot_id,
        "mart_counts": mart_summary.table_counts,
        "reconciliation": reconciliation.to_dict(),
    }
    (wh_path / "run_manifest.json").write_text(json.dumps(manifest_summary, indent=2), encoding="utf-8")

    return PipelineExecutionArtifacts(
        warehouse_dir=wh_path,
        dataset=dataset,
        v2_compatibility=v2_compat,
        v3_compatibility=v3_compat,
        gate=gate,
        watermark=watermark,
        outcomes=outcomes,
        pre_v2_snapshot_id=pre_v2_snapshot_id,
        pre_v2_row_count=pre_v2_row_count,
        pre_v2_minor_sum=pre_v2_minor_sum,
        latest_snapshot_id=latest_snapshot_id,
        active_files_after_ingest=active_files_after_ingest,
        mart_summary=mart_summary,
        reconciliation=reconciliation,
        raw_pan_hits=raw_pan_hits,
        all_tokens_valid=all_tokens_valid,
        card_pan_columns_present=card_pan_columns_present,
        scd2_temporal_checks=scd2_temporal_checks,
        telemetry=telemetry,
    )


def run_golden_eval_suite(
    num_events: int = 5000,
    seed: int = 42,
    warehouse_dir: str | Path | None = None,
) -> EvalSuiteReport:
    """Execute all 12 Golden Chaos invariants (`S-01` .. `S-12`) and verify zero cent/dup drift."""
    if warehouse_dir is not None:
        return _evaluate_in_warehouse(Path(warehouse_dir), num_events=num_events, seed=seed)

    with tempfile.TemporaryDirectory(prefix="lakectl_eval_") as tmp_dir:
        return _evaluate_in_warehouse(Path(tmp_dir), num_events=num_events, seed=seed)


def _evaluate_in_warehouse(wh_dir: Path, num_events: int, seed: int) -> EvalSuiteReport:
    art = execute_lakehouse_pipeline(wh_dir, num_events=num_events, seed=seed, num_batches=6)
    iceberg_table = IcebergTable(wh_dir, table_name="silver_payments")

    # S-01: BACKWARD v2 evolution accepted
    s01_ok = art.v2_compatibility.compatible and len(art.v2_compatibility.violations) == 0
    s01 = ScenarioResult(
        "S-01",
        "BACKWARD v2 schema evolution accepted",
        s01_ok,
        f"compatible={art.v2_compatibility.compatible}, violations={len(art.v2_compatibility.violations)}",
    )

    # S-02: Breaking v3 schema rejected
    v3_text = " | ".join(art.v3_compatibility.violations)
    s02_ok = (
        not art.v3_compatibility.compatible
        and "amount_minor" in v3_text
        and "corridor" in v3_text
        and "amount_cents" in v3_text
    )
    s02 = ScenarioResult(
        "S-02",
        "Breaking v3 schema rejected with explicit reasons",
        s02_ok,
        f"rejected={not art.v3_compatibility.compatible}, violations={len(art.v3_compatibility.violations)}",
    )

    # S-03: Poison-pill DLQ quarantine without consumer crash
    expected_poison = art.dataset.summary_counts["poison_pill"]
    dlq_complete = all(bool(r.error_code and r.rule and r.raw_payload) for r in art.gate.dlq)
    s03_ok = len(art.gate.dlq) == expected_poison and expected_poison > 0 and dlq_complete
    s03 = ScenarioResult(
        "S-03",
        "Poison-pill contract breaches quarantined in DLQ",
        s03_ok,
        f"quarantined={len(art.gate.dlq)}/{expected_poison}",
    )

    # S-04: Out-of-order <120s placed in true event-time window
    expected_ooo = art.dataset.summary_counts["out_of_order"]
    ooo_outcomes = [o for o in art.outcomes if o.status == "ACCEPTED" and o.was_out_of_order]
    true_window_placed = all(
        o.tumbling_window_start is not None
        and o.arrival_window_start is not None
        and o.tumbling_window_start < o.arrival_window_start
        for o in ooo_outcomes
    )
    s04_ok = len(ooo_outcomes) == expected_ooo and expected_ooo > 0 and true_window_placed
    s04 = ScenarioResult(
        "S-04",
        "Out-of-order (<120s) events placed in true event-time window",
        s04_ok,
        f"recovered_in_event_window={len(ooo_outcomes)}/{expected_ooo}",
    )

    # S-05: Late stragglers >120s quarantined without mutating closed windows
    expected_late = art.dataset.summary_counts["late_straggler"]
    late_reasons_ok = all(r.reason == "LATE_BEYOND_WATERMARK" for r in art.watermark.dlq_quarantine)
    closed_immutable = art.watermark.verify_closed_windows_immutable()
    sealed_count = sum(1 for b in art.watermark.tumbling_windows.values() if b.is_closed)
    s05_ok = (
        len(art.watermark.dlq_quarantine) == expected_late
        and expected_late > 0
        and late_reasons_ok
        and closed_immutable
        and sealed_count > 0
    )
    s05 = ScenarioResult(
        "S-05",
        "Late stragglers (>120s) quarantined; closed windows immutable",
        s05_ok,
        f"late_dlq={len(art.watermark.dlq_quarantine)}, sealed_windows={sealed_count}, immutable={closed_immutable}",
    )

    # S-06: 5% broker replay duplicates -> 0 duplicate settlements
    expected_dups = art.dataset.summary_counts["duplicate_replay"]
    current_silver = iceberg_table.read_snapshot()
    silver_pids = current_silver["payment_id"].to_pylist()
    s06_ok = (
        len(art.watermark.duplicate_replays) == expected_dups
        and expected_dups > 0
        and len(silver_pids) == len(set(silver_pids))
        and art.reconciliation.duplicate_settlements == 0
    )
    s06 = ScenarioResult(
        "S-06",
        "At-least-once broker replay duplicates produce 0 duplicate settlements",
        s06_ok,
        f"replays_suppressed={len(art.watermark.duplicate_replays)}, dup_settlements={art.reconciliation.duplicate_settlements}",
    )

    # S-07: Zero raw PAN leakage in Silver/Gold
    s07_ok = (
        len(art.raw_pan_hits) == 0
        and not art.card_pan_columns_present
        and art.all_tokens_valid
    )
    s07 = ScenarioResult(
        "S-07",
        "Zero raw PAN leakage across Silver Parquet and Gold DuckDB marts",
        s07_ok,
        f"raw_pan_hits={len(art.raw_pan_hits)}, tokens_valid={art.all_tokens_valid}",
    )

    # S-08: Iceberg v2 snapshot time-travel restores exact pre-v2 state
    as_of_pre_v2 = iceberg_table.read_snapshot(art.pre_v2_snapshot_id)
    as_of_sum = int(pc.sum(as_of_pre_v2["amount_minor"]).as_py() or 0)
    s08_ok = (
        as_of_pre_v2.num_rows == art.pre_v2_row_count
        and as_of_pre_v2.num_rows < current_silver.num_rows
        and as_of_sum == art.pre_v2_minor_sum
        and "sca_3ds_status" not in as_of_pre_v2.column_names
        and "sca_3ds_status" in current_silver.column_names
        and "device_risk_score" in current_silver.column_names
    )
    s08 = ScenarioResult(
        "S-08",
        "Iceberg v2 snapshot time-travel restores exact pre-v2 state",
        s08_ok,
        f"as_of_rows={as_of_pre_v2.num_rows}, current_rows={current_silver.num_rows}",
    )

    # S-09: Small-file compaction reduces file count while preserving row & cent totals
    current_minor_sum = int(pc.sum(current_silver["amount_minor"]).as_py() or 0)
    compact_stats = iceberg_table.compact_small_files(target_files=1)
    post_compact_tbl = iceberg_table.read_snapshot()
    post_compact_pre_v2 = iceberg_table.read_snapshot(art.pre_v2_snapshot_id)
    latest_snap = iceberg_table.snapshots[-1]
    s09_ok = (
        compact_stats["files_before"] >= 4
        and compact_stats["files_after"] == 1
        and post_compact_tbl.num_rows == current_silver.num_rows
        and int(pc.sum(post_compact_tbl["amount_minor"]).as_py() or 0) == current_minor_sum
        and latest_snap["summary"]["operation"] == "replace"
        and post_compact_pre_v2.num_rows == art.pre_v2_row_count
    )
    s09 = ScenarioResult(
        "S-09",
        "Small-file compaction reduces Parquet files with 0 row/cent loss",
        s09_ok,
        f"files={compact_stats['files_before']}->{compact_stats['files_after']}, rows={compact_stats['rows_preserved']}",
    )

    # S-10: Point-in-time SCD2 join attributes T+01:30 to LOW & T+04:15 to HIGH_RISK
    pre_check = art.scd2_temporal_checks["pinned_pre"]
    post_check = art.scd2_temporal_checks["pinned_post"]
    misattrib = art.scd2_temporal_checks["misattributed_evolving_rows"]
    s10_ok = (
        pre_check == {"risk_tier": "LOW", "mdr_bps": 180}
        and post_check == {"risk_tier": "HIGH_RISK", "mdr_bps": 295}
        and misattrib == 0
    )
    s10 = ScenarioResult(
        "S-10",
        "Point-in-time SCD2 join attributes T+01:30->LOW(180) and T+04:15->HIGH_RISK(295)",
        s10_ok,
        f"pre={pre_check}, post={post_check}, misattributed={misattrib}",
    )

    # S-11: Zero-cent Bronze-to-Gold conservation across all 6 currencies
    all_ccy_active = all(
        art.reconciliation.by_currency[ccy].bronze_ingested_minor > 0
        and art.reconciliation.by_currency[ccy].cent_drift == 0
        for ccy in SORTED_CURRENCIES
    )
    s11_ok = art.reconciliation.passed and art.reconciliation.total_cent_drift == 0 and all_ccy_active
    s11 = ScenarioResult(
        "S-11",
        "Zero-cent Bronze-to-Gold conservation across all 6 ISO-4217 currencies",
        s11_ok,
        f"cent_drift={art.reconciliation.total_cent_drift}, currencies={len(SORTED_CURRENCIES)}/6",
    )

    # S-12: sqlglot AST transpilation passes for snowflake, databricks, bigquery
    transpiled = transpile_models(dialects=TARGET_DIALECTS)
    dialects_passed = sum(
        1
        for d in TARGET_DIALECTS
        if all(res.ast_valid for res in transpiled[d].values()) and len(transpiled[d]) == 5
    )
    s12_ok = dialects_passed == len(TARGET_DIALECTS)
    s12 = ScenarioResult(
        "S-12",
        "sqlglot AST transpilation verified across Snowflake, Databricks, and BigQuery",
        s12_ok,
        f"dialects={dialects_passed}/{len(TARGET_DIALECTS)}",
    )

    scenarios = [s01, s02, s03, s04, s05, s06, s07, s08, s09, s10, s11, s12]
    passed_count = sum(1 for s in scenarios if s.passed)
    overall_passed = (
        passed_count == len(scenarios)
        and art.reconciliation.total_cent_drift == 0
        and art.reconciliation.duplicate_settlements == 0
        and dialects_passed == len(TARGET_DIALECTS)
    )
    status_token = "PASS" if overall_passed else "FAIL"
    banner = (
        f"scenarios {passed_count}/{len(scenarios)} | "
        f"cent_drift {art.reconciliation.total_cent_drift} | "
        f"dup_settlements {art.reconciliation.duplicate_settlements} | "
        f"dialects {dialects_passed}/{len(TARGET_DIALECTS)} | {status_token}"
    )

    return EvalSuiteReport(
        scenarios=scenarios,
        passed_count=passed_count,
        total_count=len(scenarios),
        cent_drift=art.reconciliation.total_cent_drift,
        dup_settlements=art.reconciliation.duplicate_settlements,
        dialects_passed=dialects_passed,
        dialects_total=len(TARGET_DIALECTS),
        passed=overall_passed,
        banner=banner,
    )

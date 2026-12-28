"""Unit tests for DuckDB bitemporal Kimball SCD2 marts, sqlglot transpilation, and cent reconciliation."""

from __future__ import annotations

import duckdb
import pyarrow as pa

from lakectl.evals import PipelineExecutionArtifacts
from lakectl.iceberg_store import IcebergTable
from lakectl.marts import TARGET_DIALECTS, build_gold_marts, transpile_models
from lakectl.reconcile import SORTED_CURRENCIES, reconcile_lakehouse


def test_bitemporal_scd2_attribution_and_mart_invariants(
    pipeline_artifacts_500: PipelineExecutionArtifacts,
) -> None:
    art = pipeline_artifacts_500
    assert art.mart_summary.table_counts["dim_merchant_scd2"] == 52
    assert art.mart_summary.duplicate_settlements == 0
    assert art.scd2_temporal_checks["pinned_pre"] == {"risk_tier": "LOW", "mdr_bps": 180}
    assert art.scd2_temporal_checks["pinned_post"] == {"risk_tier": "HIGH_RISK", "mdr_bps": 295}
    assert art.scd2_temporal_checks["misattributed_evolving_rows"] == 0

    con = duckdb.connect(art.mart_summary.duckdb_path, read_only=True)
    try:
        current_merchants = int(
            con.execute("SELECT COUNT(*) FROM dim_merchant_scd2 WHERE is_current = TRUE").fetchone()[0]
        )
        closed_merchants = int(
            con.execute("SELECT COUNT(*) FROM dim_merchant_scd2 WHERE is_current = FALSE").fetchone()[0]
        )
        assert current_merchants == 40
        assert closed_merchants == 12

        # Verify net_settlement_minor == amount_minor - mdr_fee_minor across all settled rows
        mismatch = int(
            con.execute(
                "SELECT COUNT(*) FROM fct_clearing_settlements "
                "WHERE net_settlement_minor <> (amount_minor - mdr_fee_minor)"
            ).fetchone()[0]
        )
        assert mismatch == 0
        assert int(con.execute("SELECT COUNT(*) FROM fct_fraud_velocity_1m").fetchone()[0]) > 0
        assert int(con.execute("SELECT COUNT(*) FROM mart_psd3_liquidity_exposure").fetchone()[0]) > 0
    finally:
        con.close()


def test_fct_settlements_row_number_dedup_guard(
    pipeline_artifacts_500: PipelineExecutionArtifacts,
) -> None:
    """Even if upstream Silver passed an uncompacted duplicate row, Gold enforces 1 row per payment_id."""
    art = pipeline_artifacts_500
    silver_tbl = IcebergTable(art.warehouse_dir, "silver_payments").read_snapshot()
    doubled = pa.concat_tables([silver_tbl, silver_tbl.slice(0, 5)])

    con, summary = build_gold_marts(
        silver_table=doubled,
        merchants_changelog=art.dataset.merchants_changelog,
        fx_rates=art.dataset.fx_rates,
        duckdb_path=":memory:",
    )
    try:
        assert summary.duplicate_settlements == 0
        assert summary.table_counts["fct_clearing_settlements"] == art.mart_summary.table_counts["fct_clearing_settlements"]
    finally:
        con.close()


def test_reconcile_zero_cent_drift_and_tamper_detection(
    pipeline_artifacts_500: PipelineExecutionArtifacts,
) -> None:
    art = pipeline_artifacts_500
    recon = art.reconciliation
    assert recon.passed is True
    assert recon.total_cent_drift == 0
    assert set(recon.by_currency.keys()) == set(SORTED_CURRENCIES)
    as_dict = recon.to_dict()
    assert as_dict["passed"] is True

    # Negative test: corrupting Gold settlement by +1 minor unit must trigger cent_drift == 1
    silver_tbl = IcebergTable(art.warehouse_dir, "silver_payments").read_snapshot()
    con, _ = build_gold_marts(
        silver_table=silver_tbl,
        merchants_changelog=art.dataset.merchants_changelog,
        fx_rates=art.dataset.fx_rates,
        duckdb_path=":memory:",
    )
    try:
        first_pid = con.execute("SELECT payment_id FROM fct_clearing_settlements LIMIT 1").fetchone()[0]
        con.execute(
            "UPDATE fct_clearing_settlements SET amount_minor = amount_minor + 1 WHERE payment_id = ?",
            [first_pid],
        )
        tampered = reconcile_lakehouse(
            bronze_events=art.dataset.events,
            silver_table=silver_tbl,
            duplicate_replays=art.watermark.duplicate_replays,
            dlq_late=art.watermark.dlq_quarantine,
            dlq_contract=art.gate.dlq,
            gold_con=con,
        )
        assert tampered.passed is False
        assert tampered.total_cent_drift == 1
    finally:
        con.close()


def test_sqlglot_multi_dialect_ast_transpilation() -> None:
    transpiled = transpile_models(dialects=TARGET_DIALECTS)
    assert set(transpiled.keys()) == {"snowflake", "databricks", "bigquery"}

    for dialect, models in transpiled.items():
        assert len(models) == 5
        for model_name, artifact in models.items():
            assert artifact.ast_valid is True, f"{model_name} failed AST parse in {dialect}"
            assert "SELECT" in artifact.sql.upper()

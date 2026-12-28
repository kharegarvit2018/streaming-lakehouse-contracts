"""DuckDB bitemporal Kimball SCD2 star-schema builder and sqlglot multi-dialect transpiler."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import sqlglot

TARGET_DIALECTS: tuple[str, ...] = ("snowflake", "databricks", "bigquery")

CANONICAL_MART_MODELS: dict[str, str] = {
    "dim_merchant_scd2": """
SELECT
    MD5(CONCAT(merchant_id, '|', CAST(effective_ts AS VARCHAR))) AS merchant_sk,
    merchant_id,
    country,
    risk_tier,
    CAST(mdr_bps AS BIGINT) AS mdr_bps,
    CAST(effective_ts AS TIMESTAMPTZ) AS valid_from,
    LEAD(CAST(effective_ts AS TIMESTAMPTZ)) OVER (
        PARTITION BY merchant_id
        ORDER BY CAST(effective_ts AS TIMESTAMPTZ)
    ) AS valid_to,
    CASE
        WHEN LEAD(CAST(effective_ts AS TIMESTAMPTZ)) OVER (
            PARTITION BY merchant_id
            ORDER BY CAST(effective_ts AS TIMESTAMPTZ)
        ) IS NULL THEN TRUE
        ELSE FALSE
    END AS is_current
FROM merchants_changelog
""".strip(),
    "int_payments_pit_enriched": """
SELECT
    p.payment_id,
    CAST(p.event_ts AS TIMESTAMPTZ) AS event_ts,
    p.merchant_id,
    d.merchant_sk,
    d.country,
    d.risk_tier,
    d.mdr_bps,
    p.card_token,
    p.corridor,
    p.currency,
    CAST(p.amount_minor AS BIGINT) AS amount_minor,
    CAST(ROUND((CAST(p.amount_minor AS DOUBLE) * CAST(d.mdr_bps AS DOUBLE)) / 10000.0, 0) AS BIGINT) AS mdr_fee_minor,
    ROUND((CAST(p.amount_minor AS DOUBLE) / 100.0) * f.rate_to_usd, 4) AS amount_usd,
    ROUND((CAST(p.amount_minor AS DOUBLE) / 100.0) * f.rate_to_eur, 4) AS amount_eur,
    p.status,
    p.sca_3ds_status,
    p.device_risk_score
FROM silver_payments AS p
INNER JOIN dim_merchant_scd2 AS d
    ON p.merchant_id = d.merchant_id
    AND CAST(p.event_ts AS TIMESTAMPTZ) >= d.valid_from
    AND (CAST(p.event_ts AS TIMESTAMPTZ) < d.valid_to OR d.valid_to IS NULL)
INNER JOIN fx_rates AS f
    ON p.currency = f.currency
""".strip(),
    "fct_clearing_settlements": """
WITH ranked_settlements AS (
    SELECT
        payment_id,
        event_ts,
        CAST(event_ts AS DATE) AS settlement_date,
        merchant_sk,
        merchant_id,
        country,
        risk_tier,
        mdr_bps,
        card_token,
        corridor,
        currency,
        amount_minor,
        mdr_fee_minor,
        amount_minor - mdr_fee_minor AS net_settlement_minor,
        amount_usd,
        amount_eur,
        sca_3ds_status,
        device_risk_score,
        ROW_NUMBER() OVER (PARTITION BY payment_id ORDER BY event_ts DESC) AS rn
    FROM int_payments_pit_enriched
    WHERE status = 'CLEARED'
)
SELECT
    payment_id,
    event_ts,
    settlement_date,
    merchant_sk,
    merchant_id,
    country,
    risk_tier,
    mdr_bps,
    card_token,
    corridor,
    currency,
    amount_minor,
    mdr_fee_minor,
    net_settlement_minor,
    amount_usd,
    amount_eur,
    sca_3ds_status,
    device_risk_score
FROM ranked_settlements
WHERE rn = 1
""".strip(),
    "fct_fraud_velocity_1m": """
SELECT
    DATE_TRUNC('minute', event_ts) AS window_start,
    DATE_TRUNC('minute', event_ts) + INTERVAL '1 minute' AS window_end,
    card_token,
    merchant_id,
    risk_tier,
    currency,
    COUNT(*) AS tx_count,
    SUM(amount_minor) AS window_amount_minor,
    ROUND(SUM(amount_usd), 4) AS window_amount_usd,
    CASE
        WHEN COUNT(*) >= 3 OR SUM(amount_usd) >= 5000.0 THEN TRUE
        ELSE FALSE
    END AS high_velocity_flag
FROM int_payments_pit_enriched
GROUP BY
    DATE_TRUNC('minute', event_ts),
    card_token,
    merchant_id,
    risk_tier,
    currency
""".strip(),
    "mart_psd3_liquidity_exposure": """
SELECT
    CAST(event_ts AS DATE) AS clearing_date,
    corridor,
    currency,
    risk_tier,
    COUNT(*) AS total_tx_count,
    SUM(CASE WHEN status = 'CLEARED' THEN 1 ELSE 0 END) AS settled_tx_count,
    SUM(CASE WHEN status = 'AUTHORIZED' THEN amount_minor ELSE 0 END) AS authorized_pending_minor,
    SUM(CASE WHEN status = 'CLEARED' THEN amount_minor ELSE 0 END) AS settled_gross_minor,
    SUM(CASE WHEN status = 'CLEARED' THEN mdr_fee_minor ELSE 0 END) AS total_mdr_fee_minor,
    SUM(CASE WHEN status = 'CLEARED' THEN amount_minor - mdr_fee_minor ELSE 0 END) AS settled_net_minor,
    ROUND(SUM(CASE WHEN status = 'CLEARED' THEN amount_eur ELSE 0.0 END), 4) AS settled_exposure_eur,
    ROUND(SUM(CASE WHEN status = 'CLEARED' THEN amount_usd ELSE 0.0 END), 4) AS settled_exposure_usd,
    SUM(CASE WHEN sca_3ds_status = 'CHALLENGE' THEN 1 ELSE 0 END) AS sca_challenged_count
FROM int_payments_pit_enriched
GROUP BY
    CAST(event_ts AS DATE),
    corridor,
    currency,
    risk_tier
""".strip(),
}


@dataclass(frozen=True)
class TranspiledModelResult:
    """Verified transpilation artifact for a single Kimball model and target dialect."""

    model_name: str
    dialect: str
    sql: str
    ast_node_type: str
    ast_valid: bool


@dataclass(frozen=True)
class MartBuildSummary:
    """Row counts and DuckDB database path produced by `build_gold_marts`."""

    duckdb_path: str
    table_counts: dict[str, int]
    duplicate_settlements: int


def build_gold_marts(
    silver_table: pa.Table,
    merchants_changelog: Sequence[Mapping[str, Any]],
    fx_rates: Sequence[Mapping[str, Any]],
    duckdb_path: str | Path = ":memory:",
) -> tuple[duckdb.DuckDBPyConnection, MartBuildSummary]:
    """Materialize the Kimball SCD2 star schema and PSD3 marts inside DuckDB (UTC timezone)."""
    db_target = str(duckdb_path)
    if db_target != ":memory:":
        Path(db_target).parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(db_target)
    con.execute("SET TimeZone = 'UTC'")

    changelog_tbl = pa.Table.from_pylist([dict(r) for r in merchants_changelog])
    fx_tbl = pa.Table.from_pylist([dict(r) for r in fx_rates])

    con.register("_silver_arrow", silver_table)
    con.register("_changelog_arrow", changelog_tbl)
    con.register("_fx_arrow", fx_tbl)

    con.execute("CREATE OR REPLACE TABLE silver_payments AS SELECT * FROM _silver_arrow")
    con.execute("CREATE OR REPLACE TABLE merchants_changelog AS SELECT * FROM _changelog_arrow")
    con.execute("CREATE OR REPLACE TABLE fx_rates AS SELECT * FROM _fx_arrow")

    table_counts: dict[str, int] = {}
    for model_name, model_sql in CANONICAL_MART_MODELS.items():
        con.execute(f"CREATE OR REPLACE TABLE {model_name} AS {model_sql}")
        row_count = int(con.execute(f"SELECT COUNT(*) FROM {model_name}").fetchone()[0])
        table_counts[model_name] = row_count

    total_rows, distinct_pids = con.execute(
        "SELECT COUNT(*), COUNT(DISTINCT payment_id) FROM fct_clearing_settlements"
    ).fetchone()
    dup_settlements = int(total_rows) - int(distinct_pids)

    summary = MartBuildSummary(
        duckdb_path=db_target,
        table_counts=table_counts,
        duplicate_settlements=dup_settlements,
    )
    return con, summary


def transpile_models(
    dialects: Sequence[str] = TARGET_DIALECTS,
    models: Mapping[str, str] | None = None,
) -> dict[str, dict[str, TranspiledModelResult]]:
    """Transpile canonical DuckDB Kimball models to target cloud warehouses and round-trip parse ASTs."""
    source_models = models if models is not None else CANONICAL_MART_MODELS
    results: dict[str, dict[str, TranspiledModelResult]] = {}

    for dialect in dialects:
        dialect_key = dialect.lower().strip()
        results[dialect_key] = {}
        for model_name, duckdb_sql in source_models.items():
            transpiled_list = sqlglot.transpile(
                duckdb_sql,
                read="duckdb",
                write=dialect_key,
                pretty=True,
            )
            target_sql = transpiled_list[0]
            parsed_ast = sqlglot.parse_one(target_sql, read=dialect_key)
            ast_valid = parsed_ast is not None and len(target_sql.strip()) > 0
            results[dialect_key][model_name] = TranspiledModelResult(
                model_name=model_name,
                dialect=dialect_key,
                sql=target_sql,
                ast_node_type=type(parsed_ast).__name__,
                ast_valid=ast_valid,
            )
    return results

"""DuckDB valid-time SCD Type 2 Kimball star-schema builder and sqlglot multi-dialect transpiler."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import sqlglot

from lakectl.contracts import MAX_AMOUNT_MINOR, format_iso_utc, parse_iso_utc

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
    COALESCE(d.merchant_sk, 'UNATTRIBUTED') AS merchant_sk,
    COALESCE(d.country, 'UNKNOWN') AS country,
    COALESCE(d.risk_tier, 'UNATTRIBUTED') AS risk_tier,
    COALESCE(d.mdr_bps, 0) AS mdr_bps,
    p.card_token,
    p.corridor,
    p.currency,
    CAST(p.amount_minor AS BIGINT) AS amount_minor,
    (CAST(p.amount_minor AS BIGINT) * COALESCE(d.mdr_bps, 0) + 5000) // 10000 AS mdr_fee_minor,
    (CAST(p.amount_minor AS BIGINT) * f.rate_to_usd_micros + 500000) // 1000000 AS amount_usd_minor,
    (CAST(p.amount_minor AS BIGINT) * f.rate_to_eur_micros + 500000) // 1000000 AS amount_eur_minor,
    CASE WHEN d.merchant_sk IS NULL THEN 'UNATTRIBUTED' ELSE 'ATTRIBUTED' END AS attribution_status,
    (f.currency IS NULL) AS fx_missing,
    p.status,
    p.sca_3ds_status,
    p.device_risk_score
FROM silver_payments AS p
LEFT JOIN dim_merchant_scd2 AS d
    ON p.merchant_id = d.merchant_id
    AND CAST(p.event_ts AS TIMESTAMPTZ) >= d.valid_from
    AND (CAST(p.event_ts AS TIMESTAMPTZ) < d.valid_to OR d.valid_to IS NULL)
LEFT JOIN fx_rates AS f
    ON p.currency = f.currency
    AND CAST(CAST(p.event_ts AS TIMESTAMPTZ) AS DATE) >= f.valid_from
    AND (CAST(CAST(p.event_ts AS TIMESTAMPTZ) AS DATE) < f.valid_to OR f.valid_to IS NULL)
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
        amount_usd_minor,
        amount_eur_minor,
        attribution_status,
        fx_missing,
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
    amount_usd_minor,
    amount_eur_minor,
    attribution_status,
    fx_missing,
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
    attribution_status,
    currency,
    COUNT(*) AS tx_count,
    SUM(amount_minor) AS window_amount_minor,
    SUM(amount_usd_minor) AS window_amount_usd_minor,
    CASE
        WHEN COUNT(*) >= 3 OR SUM(amount_usd_minor) >= 500000 THEN TRUE
        ELSE FALSE
    END AS high_velocity_flag
FROM int_payments_pit_enriched
GROUP BY
    DATE_TRUNC('minute', event_ts),
    card_token,
    merchant_id,
    risk_tier,
    attribution_status,
    currency
""".strip(),
    "mart_psd3_liquidity_exposure": """
SELECT
    CAST(event_ts AS DATE) AS clearing_date,
    corridor,
    currency,
    risk_tier,
    attribution_status,
    COUNT(*) AS total_tx_count,
    SUM(CASE WHEN status = 'CLEARED' THEN 1 ELSE 0 END) AS settled_tx_count,
    SUM(CASE WHEN status = 'AUTHORIZED' THEN amount_minor ELSE 0 END) AS authorized_pending_minor,
    SUM(CASE WHEN status = 'CLEARED' THEN amount_minor ELSE 0 END) AS settled_gross_minor,
    SUM(CASE WHEN status = 'CLEARED' THEN mdr_fee_minor ELSE 0 END) AS total_mdr_fee_minor,
    SUM(CASE WHEN status = 'CLEARED' THEN amount_minor - mdr_fee_minor ELSE 0 END) AS settled_net_minor,
    SUM(CASE WHEN status = 'CLEARED' THEN amount_eur_minor ELSE 0 END) AS settled_exposure_eur_minor,
    SUM(CASE WHEN status = 'CLEARED' THEN amount_usd_minor ELSE 0 END) AS settled_exposure_usd_minor,
    SUM(CASE WHEN sca_3ds_status = 'CHALLENGE' THEN 1 ELSE 0 END) AS sca_challenged_count
FROM int_payments_pit_enriched
GROUP BY
    CAST(event_ts AS DATE),
    corridor,
    currency,
    risk_tier,
    attribution_status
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
    unattributed_rows: int = 0
    fx_missing_rows: int = 0
    scd2_duplicate_effective_ts: int = 0


class InvalidInputError(ValueError):
    """Reference data (merchant changes or FX rates) is outside its allowed range."""


def _resolve_scd2_changes(changelog: Sequence[Mapping[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """Canonicalize timestamps and collapse duplicate `(merchant_id, effective_ts)` rows deterministically.

    Ties are broken by `(mdr_bps, risk_tier, country, merchant_name)` so the winner never depends on input order.
    """
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in changelog:
        item = dict(row)
        if not 0 <= int(item["mdr_bps"]) <= 10_000:
            raise InvalidInputError(f"mdr_bps must be within 0..10000, got {item['mdr_bps']} for {item['merchant_id']}")
        item["effective_ts"] = format_iso_utc(parse_iso_utc(str(item["effective_ts"])))
        groups.setdefault((str(item["merchant_id"]), item["effective_ts"]), []).append(item)
    resolved: list[dict[str, Any]] = []
    dropped = 0
    for key in sorted(groups):
        rows = groups[key]
        dropped += len(rows) - 1
        resolved.append(
            max(rows, key=lambda r: (int(r["mdr_bps"]), str(r["risk_tier"]), str(r["country"]), str(r.get("merchant_name", ""))))
        )
    return resolved, dropped


def _to_micros(rate: Any) -> int:
    return int((Decimal(str(rate)) * 1_000_000).quantize(Decimal(1), rounding=ROUND_HALF_UP))


def _prepare_fx_rates(fx_rates: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Validate one rate per currency/day, convert to integer micro-rates, and derive `[valid_from, valid_to)`."""
    seen: set[tuple[str, date]] = set()
    by_ccy: dict[str, list[dict[str, Any]]] = {}
    for row in fx_rates:
        ccy, day = str(row["currency"]), date.fromisoformat(str(row["effective_date"]))
        if (ccy, day) in seen:
            raise InvalidInputError(f"duplicate FX rate for {ccy} on {day}")
        seen.add((ccy, day))
        if int(row.get("minor_unit_scale", 100)) != 100:
            raise InvalidInputError(f"unsupported minor_unit_scale for {ccy}; the marts assume 100 minor units per major")
        usd, eur = _to_micros(row["rate_to_usd"]), _to_micros(row["rate_to_eur"])
        if max(usd, eur) * MAX_AMOUNT_MINOR >= 2**63:
            raise InvalidInputError(f"FX rate for {ccy} on {day} would overflow BIGINT minor-unit math")
        by_ccy.setdefault(ccy, []).append(
            {"currency": ccy, "valid_from": day, "rate_to_usd_micros": usd, "rate_to_eur_micros": eur}
        )
    prepared: list[dict[str, Any]] = []
    for ccy in sorted(by_ccy):
        rows = sorted(by_ccy[ccy], key=lambda r: r["valid_from"])
        for cur, nxt in zip(rows, [*rows[1:], None]):
            prepared.append({**cur, "valid_to": nxt["valid_from"] if nxt else None})
    return prepared


def build_gold_marts(
    silver_table: pa.Table,
    merchants_changelog: Sequence[Mapping[str, Any]],
    fx_rates: Sequence[Mapping[str, Any]],
    duckdb_path: str | Path = ":memory:",
) -> tuple[duckdb.DuckDBPyConnection, MartBuildSummary]:
    """Materialize the Kimball SCD2 star schema and PSD3 marts inside DuckDB (UTC timezone).

    Money math is integer minor units with half-up rounding (fees: bps; FX: micro-rates). Payments with no
    point-in-time merchant version are kept and flagged `UNATTRIBUTED` rather than dropped.
    """
    changes, dup_effective = _resolve_scd2_changes(merchants_changelog)
    fx_prepared = _prepare_fx_rates(fx_rates)

    db_target = str(duckdb_path)
    if db_target != ":memory:":
        Path(db_target).parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(db_target)
    con.execute("SET TimeZone = 'UTC'")

    changelog_tbl = pa.Table.from_pylist(changes)
    fx_tbl = pa.Table.from_pylist(
        fx_prepared,
        schema=pa.schema(
            [
                ("currency", pa.string()),
                ("valid_from", pa.date32()),
                ("valid_to", pa.date32()),
                ("rate_to_usd_micros", pa.int64()),
                ("rate_to_eur_micros", pa.int64()),
            ]
        ),
    )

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
    unattributed = int(
        con.execute(
            "SELECT COUNT(*) FROM int_payments_pit_enriched WHERE attribution_status = 'UNATTRIBUTED'"
        ).fetchone()[0]
    )

    fx_missing = int(
        con.execute("SELECT COUNT(*) FROM int_payments_pit_enriched WHERE fx_missing").fetchone()[0]
    )

    summary = MartBuildSummary(
        duckdb_path=db_target,
        table_counts=table_counts,
        duplicate_settlements=int(total_rows) - int(distinct_pids),
        unattributed_rows=unattributed,
        fx_missing_rows=fx_missing,
        scd2_duplicate_effective_ts=dup_effective,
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

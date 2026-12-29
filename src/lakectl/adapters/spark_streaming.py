"""PySpark Structured Streaming builder with lazy pyspark import / injectable Spark facade.

Test double only: it builds the query plan against a fake session. It is not behaviour-equivalent to the Python
engine (no Luhn / event-time plausibility / payload-conflict logic, and the token is SHA-256(key||pan), not HMAC).
"""

from __future__ import annotations

import importlib
from dataclasses import dataclass
from typing import Any

from lakectl.contracts import MAX_AMOUNT_MINOR, SUPPORTED_CURRENCIES
from lakectl.pii import TOKEN_HEX_CHARS, resolve_pan_key


@dataclass(frozen=True)
class SparkStreamingConfig:
    """Configuration for the PySpark Structured Streaming -> Iceberg-style table topology."""

    kafka_bootstrap_servers: str = "localhost:9092"
    subscribe_topic: str = "aegispay.payments.v1"
    starting_offsets: str = "earliest"
    watermark_delay: str = "2 minutes"
    tumbling_window: str = "1 minute"
    sliding_window: str = "5 minutes"
    sliding_slide: str = "1 minute"
    silver_table: str = "lakehouse.silver.payments"
    dlq_table: str = "lakehouse.bronze.dlq_payments"
    velocity_table: str = "lakehouse.gold.fct_fraud_velocity_5m"
    checkpoint_root: str = "/mnt/checkpoints/aegispay"
    trigger_processing_time: str = "30 seconds"
    pii_key: str | None = None  # None -> $LAKECTL_PAN_KEY, else an ephemeral demo key


@dataclass(frozen=True)
class StreamingPipelinePlan:
    """Compiled streaming query handles and verifiable topology metadata."""

    config: SparkStreamingConfig
    contract_predicate: str
    silver_query: Any
    dlq_query: Any
    velocity_query: Any


class _ExpressionDSL:
    """Lightweight expression shim used when `pyspark` is not installed in unit-test environments."""

    @staticmethod
    def from_json(col_expr: str, schema_ddl: str) -> str:
        return f"from_json({col_expr}, '{schema_ddl}')"

    @staticmethod
    def col(name: str) -> str:
        return f"col({name})"

    @staticmethod
    def lit(value: Any) -> str:
        return f"lit({value!r})"

    @staticmethod
    def concat(*exprs: str) -> str:
        return f"concat({', '.join(exprs)})"

    @staticmethod
    def sha2(expr: str, bits: int) -> str:
        return f"sha2({expr}, {bits})"

    @staticmethod
    def substring(expr: str, pos: int, length: int) -> str:
        return f"substring({expr}, {pos}, {length})"

    @staticmethod
    def window(time_col: str, duration: str, slide: str) -> str:
        return f"window({time_col}, '{duration}', '{slide}')"

    @staticmethod
    def count(col_expr: str) -> str:
        return f"count({col_expr})"

    @staticmethod
    def sum(col_expr: str) -> str:
        return f"sum({col_expr})"


def _resolve_functions_module(functions_module: Any | None) -> Any:
    if functions_module is not None:
        return functions_module
    try:
        return importlib.import_module("pyspark.sql.functions")
    except ModuleNotFoundError:
        return _ExpressionDSL()


PAYMENT_EVENT_DDL = (
    "payment_id STRING, event_ts TIMESTAMP, merchant_id STRING, card_pan STRING, "
    "amount_minor BIGINT, currency STRING, corridor STRING, status STRING, "
    "client_ip STRING, sca_3ds_status STRING, device_risk_score DOUBLE"
)


def build_contract_predicate() -> str:
    """Return the SQL predicate enforced at the Structured Streaming contract gate."""
    ccy_list = ", ".join(f"'{c}'" for c in sorted(SUPPORTED_CURRENCIES))
    return (
        "payment_id IS NOT NULL AND TRIM(payment_id) <> '' "
        "AND event_ts IS NOT NULL "
        "AND merchant_id IS NOT NULL AND TRIM(merchant_id) <> '' "
        "AND card_pan IS NOT NULL AND LENGTH(TRIM(card_pan)) BETWEEN 12 AND 19 "
        f"AND amount_minor BETWEEN 1 AND {MAX_AMOUNT_MINOR} "
        f"AND currency IN ({ccy_list}) "
        "AND corridor IS NOT NULL AND TRIM(corridor) <> '' "
        "AND status IN ('AUTHORIZED', 'CLEARED')"
    )


def build_streaming_pipeline(
    spark: Any,
    config: SparkStreamingConfig | None = None,
    functions_module: Any | None = None,
) -> StreamingPipelinePlan:
    """Build the end-to-end Kafka -> ContractGate -> PII Tokenize -> Watermark/Dedup -> Iceberg pipeline."""
    cfg = config or SparkStreamingConfig()
    fn = _resolve_functions_module(functions_module)
    contract_sql = build_contract_predicate()

    raw_kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
        .option("subscribe", cfg.subscribe_topic)
        .option("startingOffsets", cfg.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        raw_kafka_df.selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS raw_json")
        .withColumn("payload", fn.from_json(fn.col("raw_json"), PAYMENT_EVENT_DDL))
        .selectExpr("raw_json", "payload.*")
    )

    # Split contract-compliant events vs DLQ poison-pill events
    dlq_df = parsed_df.filter(f"NOT ({contract_sql})").selectExpr(
        "payment_id",
        "'CONTRACT_BREACH' AS error_code",
        "regexp_replace(raw_json, '[0-9]{12,19}', '[REDACTED_PAN]') AS raw_payload",
        "CURRENT_TIMESTAMP() AS quarantined_at",
    )

    pii_key, _ = resolve_pan_key(cfg.pii_key)
    token_expr = fn.concat(
        fn.lit("tok_"),
        fn.substring(fn.sha2(fn.concat(fn.lit(pii_key), fn.col("card_pan")), 256), 1, TOKEN_HEX_CHARS),
    )

    sanitized_df = (
        parsed_df.filter(contract_sql)
        .withColumn("card_token", token_expr)
        .drop("card_pan", "client_ip", "raw_json")
        .withWatermark("event_ts", cfg.watermark_delay)
        .dropDuplicates(["payment_id", "event_ts"])
    )

    velocity_df = sanitized_df.groupBy(
        fn.window(fn.col("event_ts"), cfg.sliding_window, cfg.sliding_slide),
        fn.col("card_token"),
        fn.col("merchant_id"),
        fn.col("currency"),
    ).agg(
        fn.count(fn.col("payment_id")),
        fn.sum(fn.col("amount_minor")),
    )

    silver_query = (
        sanitized_df.writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", f"{cfg.checkpoint_root}/silver")
        .option("fanout-enabled", "true")
        .trigger(processingTime=cfg.trigger_processing_time)
        .toTable(cfg.silver_table)
    )

    dlq_query = (
        dlq_df.writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", f"{cfg.checkpoint_root}/dlq")
        .trigger(processingTime=cfg.trigger_processing_time)
        .toTable(cfg.dlq_table)
    )

    velocity_query = (
        velocity_df.writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", f"{cfg.checkpoint_root}/velocity")
        .trigger(processingTime=cfg.trigger_processing_time)
        .toTable(cfg.velocity_table)
    )

    return StreamingPipelinePlan(
        config=cfg,
        contract_predicate=contract_sql,
        silver_query=silver_query,
        dlq_query=dlq_query,
        velocity_query=velocity_query,
    )

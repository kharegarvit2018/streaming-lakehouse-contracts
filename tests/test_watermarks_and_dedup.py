"""Unit tests for synthetic chaos generation, partitioned broker offsets, watermarks, dedup, and Spark adapter."""

from __future__ import annotations

from typing import Any

import pytest

from lakectl.adapters import SparkStreamingConfig, build_streaming_pipeline
from lakectl.broker import LocalPartitionedBroker
from lakectl.synth import SyntheticClearingDataset, generate_synthetic_dataset
from lakectl.watermark import WatermarkEngine


def test_synthetic_chaos_generator_proportions_and_determinism(
    dataset_500: SyntheticClearingDataset,
) -> None:
    counts = dataset_500.summary_counts
    assert counts["total"] == 500
    assert counts["clean"] == 410
    assert counts["out_of_order"] == 40
    assert counts["late_straggler"] == 10
    assert counts["duplicate_replay"] == 25
    assert counts["schema_v2"] == 10
    assert counts["poison_pill"] == 5

    # Exact seed determinism
    twin = generate_synthetic_dataset(num_events=500, seed=42)
    assert twin.events == dataset_500.events
    assert len(dataset_500.merchants_changelog) == 52
    assert len(dataset_500.fx_rates) == 6

    with pytest.raises(ValueError, match="num_events must be >= 100"):
        generate_synthetic_dataset(num_events=50)


def test_local_partitioned_broker_routing_commit_and_replay(
    sample_valid_event: dict[str, Any],
) -> None:
    with pytest.raises(ValueError):
        LocalPartitionedBroker(partitions=0)

    broker = LocalPartitionedBroker(partitions=4)
    topic = "payments.test"
    group = "cg-test"

    events = [
        {
            **{k: v for k, v in sample_valid_event.items() if k not in ("card_pan", "client_ip")},
            "payment_id": f"P-{idx}",
            "merchant_id": f"M-{idx:03d}",
            "card_token": "tok_" + "0" * 32,
        }
        for idx in range(8)
    ]
    # Include fallback key path when merchant_id is missing
    events.append({"payment_id": "P-NO-MERCHANT", "card_token": "tok_" + "0" * 32})

    published = broker.publish_batch(topic, events)
    assert len(published) == 9
    assert sum(broker.high_watermarks(topic).values()) == 9
    assert sum(broker.lag(topic, group).values()) == 9

    assert broker.poll(topic, group, max_records=0) == []
    first_batch = broker.poll(topic, group, max_records=4)
    assert [r.value["payment_id"] for r in first_batch] == ["P-0", "P-1", "P-2", "P-3"]

    # Simulate consumer crash BEFORE commit -> reset_to_committed replays P-0..P-3
    broker.reset_to_committed(topic, group)
    replayed = broker.poll(topic, group, max_records=4)
    assert [r.value["payment_id"] for r in replayed] == ["P-0", "P-1", "P-2", "P-3"]

    broker.commit(topic, group)
    rest = broker.poll(topic, group)
    assert len(rest) == 5
    broker.commit(topic, group)
    assert sum(broker.lag(topic, group).values()) == 0

    # Explicit offset commit & seek validation
    non_empty_part = next(p for p, hwm in broker.high_watermarks(topic).items() if hwm > 0)
    broker.commit(topic, group, offsets={non_empty_part: 0})
    broker.seek(topic, group, partition=non_empty_part, offset=0)
    assert len(broker.poll(topic, group, max_records=1)) == 1

    with pytest.raises(ValueError):
        broker.commit(topic, group, offsets={0: -1})
    with pytest.raises(ValueError):
        broker.seek(topic, group, partition=99, offset=0)
    with pytest.raises(ValueError):
        broker.seek(topic, group, partition=0, offset=999)


def test_watermark_engine_out_of_order_late_quarantine_and_dedup(
    sample_valid_event: dict[str, Any],
) -> None:
    with pytest.raises(ValueError):
        WatermarkEngine(allowed_lateness_sec=-1)
    with pytest.raises(ValueError):
        WatermarkEngine(window_sec=0)
    with pytest.raises(ValueError):
        WatermarkEngine(slide_sec=60, sliding_window_sec=250)

    engine = WatermarkEngine(allowed_lateness_sec=120, window_sec=60, slide_sec=60)
    assert engine.max_event_ts is None
    assert engine.watermark_ts is None

    # 1. Event at 00:05:10Z -> watermark advances to 00:03:10Z
    ev1 = {**sample_valid_event, "payment_id": "P-1", "event_ts": "2026-06-01T00:05:10Z", "amount_minor": 1000}
    out1 = engine.process_event(ev1)
    assert out1.status == "ACCEPTED"
    assert engine.max_event_ts == "2026-06-01T00:05:10Z"
    assert engine.watermark_ts == "2026-06-01T00:03:10Z"

    # 2. Out-of-order event at 00:03:45Z (85s late < 120s) -> placed in [00:03:00Z, 00:04:00Z)
    ev2 = {**sample_valid_event, "payment_id": "P-2", "event_ts": "2026-06-01T00:03:45Z", "amount_minor": 2000}
    out2 = engine.process_event(ev2)
    assert out2.status == "ACCEPTED"
    assert out2.was_out_of_order is True
    assert out2.tumbling_window_start == "2026-06-01T00:03:00Z"
    assert out2.arrival_window_start == "2026-06-01T00:05:00Z"

    # 3. Advance stream to 00:12:00Z -> watermark = 00:10:00Z, sealing [00:03, 00:04) and [00:05, 00:06) + 5m sliding
    ev3 = {**sample_valid_event, "payment_id": "P-3", "event_ts": "2026-06-01T00:12:00Z", "amount_minor": 3000}
    engine.process_event(ev3)
    assert engine.verify_closed_windows_immutable() is True

    # 4. Late straggler at 00:03:50Z (< watermark 00:10:00Z) -> quarantined, closed window unmutated
    ev_late = {**sample_valid_event, "payment_id": "P-LATE", "event_ts": "2026-06-01T00:03:50Z", "amount_minor": 9999}
    out_late = engine.process_event(ev_late)
    assert out_late.status == "LATE_STRAGGLER"
    assert out_late.reason == "LATE_BEYOND_WATERMARK"
    assert len(engine.dlq_quarantine) == 1
    assert engine.verify_closed_windows_immutable() is True

    # 5. Replay duplicate of P-2 and P-LATE -> both suppressed via idempotency
    dup1 = engine.process_event(ev2)
    dup2 = engine.process_event(ev_late)
    assert dup1.status == "DUPLICATE_REPLAY"
    assert dup2.status == "DUPLICATE_REPLAY"
    assert len(engine.duplicate_replays) == 2
    assert len(engine.accepted_records) == 3

    exported = engine.export_tumbling_rows()
    assert len(exported) == 3
    assert sum(r["window_amount_minor"] for r in exported) == 6000


class _FakeStreamWriter:
    def __init__(self, ops: list[tuple[str, Any]]) -> None:
        self.ops = ops
        self.options: dict[str, str] = {}
        self.sink_table: str | None = None

    def format(self, fmt: str) -> _FakeStreamWriter:
        self.ops.append(("write_format", fmt))
        return self

    def outputMode(self, mode: str) -> _FakeStreamWriter:
        self.ops.append(("outputMode", mode))
        return self

    def option(self, key: str, value: str) -> _FakeStreamWriter:
        self.options[key] = value
        return self

    def trigger(self, **kwargs: Any) -> _FakeStreamWriter:
        self.ops.append(("trigger", kwargs))
        return self

    def toTable(self, table_name: str) -> dict[str, Any]:
        self.sink_table = table_name
        return {"table": table_name, "options": dict(self.options), "ops": list(self.ops)}


class _FakeDataFrame:
    def __init__(self, ops: list[tuple[str, Any]] | None = None) -> None:
        self.ops: list[tuple[str, Any]] = list(ops) if ops else []

    def _clone(self, step: tuple[str, Any]) -> _FakeDataFrame:
        return _FakeDataFrame([*self.ops, step])

    def selectExpr(self, *exprs: str) -> _FakeDataFrame:
        return self._clone(("selectExpr", exprs))

    def withColumn(self, name: str, expr: Any) -> _FakeDataFrame:
        return self._clone(("withColumn", (name, expr)))

    def filter(self, predicate: str) -> _FakeDataFrame:
        return self._clone(("filter", predicate))

    def drop(self, *cols: str) -> _FakeDataFrame:
        return self._clone(("drop", cols))

    def withWatermark(self, col_name: str, delay: str) -> _FakeDataFrame:
        return self._clone(("withWatermark", (col_name, delay)))

    def dropDuplicates(self, cols: list[str]) -> _FakeDataFrame:
        return self._clone(("dropDuplicates", tuple(cols)))

    def groupBy(self, *cols: Any) -> _FakeDataFrame:
        return self._clone(("groupBy", cols))

    def agg(self, *exprs: Any) -> _FakeDataFrame:
        return self._clone(("agg", exprs))

    @property
    def writeStream(self) -> _FakeStreamWriter:
        return _FakeStreamWriter(self.ops)


class _FakeReadStream:
    def __init__(self) -> None:
        self.options: dict[str, str] = {}
        self.fmt: str | None = None

    def format(self, fmt: str) -> _FakeReadStream:
        self.fmt = fmt
        return self

    def option(self, key: str, val: str) -> _FakeReadStream:
        self.options[key] = val
        return self

    def load(self) -> _FakeDataFrame:
        return _FakeDataFrame([("source", (self.fmt, dict(self.options)))])


class _FakeSparkSession:
    def __init__(self) -> None:
        self.readStream = _FakeReadStream()


def test_spark_structured_streaming_adapter_without_jvm() -> None:
    from lakectl.adapters.spark_streaming import _ExpressionDSL

    fake_spark = _FakeSparkSession()
    cfg = SparkStreamingConfig(
        kafka_bootstrap_servers="broker:9092",
        subscribe_topic="aegispay.clearing.v1",
        watermark_delay="2 minutes",
    )
    plan = build_streaming_pipeline(fake_spark, config=cfg)
    injected_plan = build_streaming_pipeline(fake_spark, config=cfg, functions_module=_ExpressionDSL)
    assert injected_plan.silver_query["table"] == plan.silver_query["table"]

    assert plan.silver_query["table"] == "lakehouse.silver.payments"
    assert plan.dlq_query["table"] == "lakehouse.bronze.dlq_payments"
    assert plan.velocity_query["table"] == "lakehouse.gold.fct_fraud_velocity_5m"

    silver_ops = dict(plan.silver_query["ops"])
    assert silver_ops["withWatermark"] == ("event_ts", "2 minutes")
    assert silver_ops["dropDuplicates"] == ("payment_id", "event_ts")
    assert "card_pan" in silver_ops["drop"]
    assert "amount_minor BETWEEN 1 AND" in plan.contract_predicate
    assert "REDACTED_PAN" in dict(plan.dlq_query["ops"])["selectExpr"][2]

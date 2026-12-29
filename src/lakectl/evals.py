"""End-to-end streaming pipeline runner and 14-Scenario Golden Chaos Evaluation Suite."""

from __future__ import annotations

import hashlib
import json
import tempfile
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, dataclass, field, is_dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pyarrow.compute as pc

from lakectl import audit
from lakectl.broker import BrokerRecord, LocalPartitionedBroker
from lakectl.contracts import (
    CompatibilityResult,
    ContractGate,
    DataContract,
    SchemaRegistry,
    default_contracts_dir,
    inspect_payload,
    parse_iso_utc,
)
from lakectl.iceberg_store import IcebergTable
from lakectl.marts import TARGET_DIALECTS, MartBuildSummary, build_gold_marts, transpile_models
from lakectl.pii import find_pans, is_valid_card_token, key_check_value, resolve_pan_key, sanitize_payment_event, scan_for_raw_pan
from lakectl.reconcile import ReconciliationReport, SORTED_CURRENCIES, reconcile_lakehouse
from lakectl.synth import SyntheticClearingDataset, generate_synthetic_dataset, with_injected_events
from lakectl.telemetry import PipelineTelemetry
from lakectl.watermark import WatermarkEngine, WatermarkOutcome

TOPIC = "aegispay.payments.raw"
GROUP_ID = "lakectl-silver-ingestor"
SCENARIO_COUNT = 14


class WarehouseRunMismatchError(ValueError):
    """The warehouse already holds a run with a different dataset, batch plan, or PAN key."""


class WarehouseConsistencyError(ValueError):
    """Commit markers in the warehouse do not match what replaying the stream produces (tampered or corrupt)."""


class SimulatedCrash(RuntimeError):
    """Raised by the fault-injection hook to emulate a process crash between the Silver commit and the offset commit."""


@dataclass(frozen=True)
class ScenarioResult:
    """Result of a single named invariant in the Golden Chaos Suite."""

    scenario_id: str
    title: str
    passed: bool
    detail: str


@dataclass(frozen=True)
class PipelineExecutionArtifacts:
    """Artifacts produced by a full Edge -> Broker -> Silver (Iceberg-style) -> Gold (DuckDB) run."""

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
    broker: LocalPartitionedBroker
    pan_key_source: str
    pan_sinks_scanned: tuple[str, ...]
    unscannable_files: tuple[str, ...] = ()
    recovery_notes: tuple[str, ...] = ()
    clock_by_seq: dict[int, datetime] = field(default_factory=dict)


@dataclass(frozen=True)
class EvalSuiteReport:
    """Summary of the Golden Chaos Suite."""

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


MAX_SIMULATED_OFFSET_SEC = 7 * 24 * 3600


class SimulatedProcessingClock:
    """The pipeline's processing clock: dataset base time plus a monotone, bounded per-position schedule.

    It stands in for `datetime.now()` in a deterministic run. It is never read from a broker record or an event
    field, and it cannot be pushed more than 7 days past the base time by the dataset. Inject `clock=` to replace it.
    """

    def __init__(self, dataset: SyntheticClearingDataset) -> None:
        self._base = parse_iso_utc(dataset.base_ts)
        offsets: list[int] = []
        current = 0
        for raw in dataset.ingest_offsets_sec or [0] * len(dataset.events):
            try:
                current = max(current, min(int(raw), MAX_SIMULATED_OFFSET_SEC))
            except (TypeError, ValueError):
                pass
            offsets.append(current)
        self._offsets = offsets or [0]

    def __call__(self, position: int) -> datetime:
        return self._base + timedelta(seconds=self._offsets[min(max(position, 0), len(self._offsets) - 1)])


def _publish_through_edge(
    dataset: SyntheticClearingDataset,
    v1_contract: DataContract,
    v2_contract: DataContract,
    gate: ContractGate,
    pan_key: str,
    clock: Callable[[int], datetime] | None = None,
) -> tuple[LocalPartitionedBroker, int, int, dict[int, datetime]]:
    """Ingress edge: contract-gate each raw event, tokenize PAN / mask IP, then publish the PAN-free record.

    Nothing containing a card number reaches the broker; rejects go to the (redacted) DLQ. Returns the broker, the
    number of published events in the pre-v2 and post-v2 phases, and the processing-clock time of each record.
    """
    clock = clock or SimulatedProcessingClock(dataset)
    broker = LocalPartitionedBroker(partitions=4)
    clock_by_seq: dict[int, datetime] = {}
    published = [0, 0]
    for idx, raw in enumerate(dataset.events):
        is_v2 = idx >= dataset.v2_cutover_index
        now = clock(idx)
        try:
            res = gate.validate(raw, v2_contract if is_v2 else v1_contract, now=now)
            if not res.valid or res.event is None:
                continue
            protected = sanitize_payment_event(res.event, key=pan_key)
            record = broker.publish(TOPIC, protected, timestamp_ms=int(now.timestamp() * 1000))
        except Exception as exc:  # noqa: BLE001 - failure isolation: one bad event must not abort the run
            gate.quarantine_exception(raw, exc, stage="edge")
            continue
        clock_by_seq[record.sequence_id] = now
        published[int(is_v2)] += 1
    return broker, published[0], published[1], clock_by_seq


def _process_records(
    records: Iterable[BrokerRecord],
    gate: ContractGate,
    watermark: WatermarkEngine,
    outcomes: list[WatermarkOutcome],
    clock_by_seq: dict[int, datetime],
) -> list[dict[str, Any]]:
    """Run polled records through the watermark engine, isolating per-event failures; return Silver-bound rows.

    The reference time handed to the engine is the processing-clock time recorded at the edge, never a field of
    the record or the event.
    """
    batch: list[dict[str, Any]] = []
    for rec in records:
        try:
            outcome = watermark.process_event(rec.value, now=clock_by_seq.get(rec.sequence_id))
        except Exception as exc:  # noqa: BLE001 - failure isolation
            gate.quarantine_exception(rec.value, exc, stage="watermark")
            continue
        outcomes.append(outcome)
        if outcome.status == "ACCEPTED" and outcome.sanitized_record is not None:
            batch.append(outcome.sanitized_record)
    return batch


def _plan_batches(pre_count: int, post_count: int, num_batches: int) -> list[tuple[int, bool]]:
    pre_batches = num_batches // 2
    post_batches = num_batches - pre_batches
    plan: list[tuple[int, bool]] = []
    for count, batches, is_v2 in ((pre_count, pre_batches, False), (post_count, post_batches, True)):
        remaining = count
        for b in range(batches):
            size = remaining // (batches - b)
            plan.append((size, is_v2))
            remaining -= size
    return plan


def _safe_str(obj: Any) -> str:
    try:
        return str(obj)
    except Exception:  # noqa: BLE001
        return f"<unprintable {type(obj).__name__}>"


def _run_fingerprint(dataset: SyntheticClearingDataset, num_batches: int, pan_key: str) -> str:
    digest = hashlib.sha256()
    for event in dataset.events:
        try:
            if inspect_payload(event) is not None:
                raise ValueError("hostile payload")
            digest.update(json.dumps(event, sort_keys=True, default=_safe_str).encode("utf-8"))
        except Exception:  # noqa: BLE001 - deep/cyclic/huge/unprintable payloads: their position and kind suffice
            digest.update(b"<hostile>")
    digest.update(f"|{dataset.v2_cutover_index}|{num_batches}|{key_check_value(pan_key)}".encode("utf-8"))
    return digest.hexdigest()


def _marker_added_records(table: IcebergTable, snapshot_id: int | None) -> int:
    """Rows a marked snapshot claims to have added (0 when the batch committed nothing)."""
    if snapshot_id is None:
        return 0
    return int(next(s for s in table.snapshots if int(s["snapshot-id"]) == snapshot_id)["summary"]["added-records"])


def _snapshot_before_batch(table: IcebergTable, first_v2_batch: int) -> int:
    """Newest snapshot committed by a pre-v2 batch (what time-travel must restore after schema evolution)."""
    candidates = [sid for sid, batch in table.commit_markers("lakectl.batch") if int(batch) < first_v2_batch]
    if not candidates:  # pragma: no cover - requires a stream with no pre-v2 rows
        raise RuntimeError("No pre-v2 snapshot found")
    return max(candidates)


def _jsonable(obj: Any) -> Any:
    return asdict(obj) if is_dataclass(obj) and not isinstance(obj, type) else obj


QUARANTINE_MAX_RECORDS = 10_000
QUARANTINE_MAX_BYTES = 8 * 1024 * 1024
QUARANTINE_MAX_RECORD_BYTES = 8 * 1024


def _write_quarantine_files(
    wh_path: Path,
    gate: ContractGate,
    watermark: WatermarkEngine,
    max_records: int | None = None,
    max_bytes: int | None = None,
) -> dict[str, int]:
    """Persist every quarantine sink (all PAN-redacted) with per-record and per-file caps.

    A record over `QUARANTINE_MAX_RECORD_BYTES` is replaced by a truncation marker; once a file reaches its record or
    byte cap the rest is not written and a final `{"_dropped": n}` line records how many were skipped. Returns the
    dropped count per file.
    """
    max_records = QUARANTINE_MAX_RECORDS if max_records is None else max_records
    max_bytes = QUARANTINE_MAX_BYTES if max_bytes is None else max_bytes
    qdir = wh_path / "quarantine"
    qdir.mkdir(parents=True, exist_ok=True)
    sinks = {
        "contract_dlq.jsonl": gate.dlq,
        "late_dlq.jsonl": watermark.dlq_quarantine,
        "conflict_dlq.jsonl": watermark.duplicate_conflicts,
        "outlier_dlq.jsonl": watermark.outlier_quarantine,
    }
    dropped: dict[str, int] = {}
    for name, records in sinks.items():
        lines: list[str] = []
        used = 0
        for idx, record in enumerate(records):
            line = json.dumps(_jsonable(record), sort_keys=True, default=str)
            if len(line) > QUARANTINE_MAX_RECORD_BYTES:
                line = json.dumps({"_truncated": True, "bytes": len(line)})
            if len(lines) >= max_records or used + len(line) > max_bytes:
                dropped[name] = len(records) - idx
                lines.append(json.dumps({"_dropped": dropped[name]}))
                break
            lines.append(line)
            used += len(line) + 1
        else:
            dropped[name] = 0
        (qdir / name).write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    return dropped


def execute_lakehouse_pipeline(
    warehouse_dir: str | Path,
    num_events: int = 5000,
    seed: int = 42,
    num_batches: int = 6,
    contracts_dir: str | Path | None = None,
    dataset: SyntheticClearingDataset | None = None,
    pan_key: str | None = None,
    fault_after_append_batch: int | None = None,
    clock: Callable[[int], datetime] | None = None,
    accept_rollback: bool = False,
) -> PipelineExecutionArtifacts:
    """Execute the full contract-gated streaming pipeline into `warehouse_dir`.

    Restart-safe: every Silver commit records its batch index and run fingerprint atomically in the snapshot
    summary. Re-running against the same warehouse replays the (deterministic) stream to rebuild engine state and
    skips the sink writes that already committed, so a crash between the Iceberg commit and the offset commit can
    not duplicate rows. `fault_after_append_batch` raises `SimulatedCrash` right after that batch's commit.
    """
    if num_batches < 2:
        raise ValueError("num_batches must be >= 2 to exercise pre-v2 and post-v2 phases")

    pan_secret, pan_source = resolve_pan_key(pan_key)
    wh_path = Path(warehouse_dir)
    wh_path.mkdir(parents=True, exist_ok=True)
    telemetry = PipelineTelemetry()
    telemetry.pan_key_source = pan_source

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
        if dataset is None:
            dataset = generate_synthetic_dataset(num_events=num_events, seed=seed)
        gate = ContractGate(pii_key=pan_secret)
        broker, pre_count, post_count, clock_by_seq = _publish_through_edge(
            dataset, v1_contract, v2_contract, gate, pan_secret, clock
        )

    watermark = WatermarkEngine(
        allowed_lateness_sec=120, window_sec=60, slide_sec=60, pii_key=pan_secret, retain_accepted_records=False
    )
    iceberg_table = IcebergTable(wh_path, table_name="silver_payments", accept_rollback=accept_rollback)
    outcomes: list[WatermarkOutcome] = []
    batch_sizes = _plan_batches(pre_count, post_count, num_batches)
    first_v2_batch = num_batches // 2

    run_id = _run_fingerprint(dataset, num_batches, pan_secret)
    run_markers = {v for _, v in iceberg_table.commit_markers("lakectl.run")}
    if (run_markers and run_markers != {run_id}) or (iceberg_table.snapshots and not run_markers):
        raise WarehouseRunMismatchError(
            "Warehouse holds a different run (other dataset/seed/batches or a changed PAN key); use a fresh warehouse"
        )
    markers = {int(v): sid for sid, v in iceberg_table.commit_markers("lakectl.batch")}
    last_applied = max(markers, default=-1)
    if last_applied >= len(batch_sizes):
        raise WarehouseConsistencyError(
            f"Commit markers are inconsistent with the stream: batch marker {last_applied} but only {len(batch_sizes)} batches planned"
        )

    pre_v2_snapshot_id: int | None = None
    pre_v2_row_count = 0
    pre_v2_minor_sum = 0
    evolved = False
    resumed_batches = 0

    with telemetry.measure("stream_ingest_and_iceberg"):
        for batch_idx, (batch_len, is_v2_phase) in enumerate(batch_sizes):
            if is_v2_phase and not evolved:
                pre_v2_snapshot_id = _snapshot_before_batch(iceberg_table, first_v2_batch)
                pre_tbl = iceberg_table.read_snapshot(pre_v2_snapshot_id)
                pre_v2_row_count = pre_tbl.num_rows
                pre_v2_minor_sum = int(pc.sum(pre_tbl["amount_minor"]).as_py() or 0)
                iceberg_table.evolve_schema_v2()
                evolved = True

            polled = broker.poll(TOPIC, GROUP_ID, max_records=batch_len)
            batch_sanitized = _process_records(polled, gate, watermark, outcomes, clock_by_seq)

            if batch_idx <= last_applied:
                resumed_batches += 1  # state rebuilt by replay; the Silver write already committed atomically
                committed_rows = _marker_added_records(iceberg_table, markers.get(batch_idx))
                if committed_rows != len(batch_sanitized):
                    raise WarehouseConsistencyError(
                        f"Commit markers are inconsistent with the stream: batch {batch_idx} replays "
                        f"{len(batch_sanitized)} rows but the warehouse recorded {committed_rows}"
                    )
            else:
                if batch_sanitized:
                    iceberg_table.append_batch(
                        batch_sanitized,
                        summary_extra={
                            "lakectl.run": run_id,
                            "lakectl.batch": str(batch_idx),
                            "lakectl.offsets": json.dumps(broker.position(TOPIC, GROUP_ID)),
                        },
                    )
                if fault_after_append_batch == batch_idx:
                    raise SimulatedCrash(f"simulated crash after Silver commit of batch {batch_idx}")
            watermark.register_committed(batch_sanitized)
            broker.commit(TOPIC, GROUP_ID)

    assert pre_v2_snapshot_id is not None
    assert iceberg_table.current_snapshot_id is not None
    latest_snapshot_id = iceberg_table.current_snapshot_id
    active_files_after_ingest = len(iceberg_table.active_data_files())
    silver_tbl = iceberg_table.read_snapshot()

    quarantine_dropped = sum(_write_quarantine_files(wh_path, gate, watermark).values())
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
                duplicate_conflicts=watermark.duplicate_conflicts,
                dlq_outliers=watermark.outlier_quarantine,
                quarantine_dropped=quarantine_dropped,
            )

            # Audit PII across every sink: broker log, all DLQs, Silver, and all Gold tables (files scanned later)
            silver_rows = silver_tbl.to_pylist()
            broker_records = broker.records(TOPIC)
            sinks_scanned = ["broker", "contract_dlq", "late_dlq", "conflict_dlq", "outlier_dlq", "silver"]
            raw_pan_hits = find_pans(silver_rows, numbers=False, allow_system_ids=True)  # typed columns: text only
            raw_pan_hits += scan_for_raw_pan([{"key": r.key, "value": r.value} for r in broker_records])
            raw_pan_hits += scan_for_raw_pan(
                [{"payload": r.raw_payload, "reason": r.reason, "pid": r.payment_id} for r in gate.dlq]
            )
            for sink in (watermark.dlq_quarantine, watermark.duplicate_conflicts, watermark.outlier_quarantine):
                raw_pan_hits += scan_for_raw_pan([r.raw_payload for r in sink])
            card_pan_columns_present = "card_pan" in silver_tbl.column_names

            for tbl_name in mart_summary.table_counts:
                col_info = gold_con.execute(f"DESCRIBE {tbl_name}").fetchall()
                col_names = [str(c[0]) for c in col_info]
                if "card_pan" in col_names:
                    card_pan_columns_present = True
                rows = gold_con.execute(f"SELECT * FROM {tbl_name}").fetchall()
                raw_pan_hits.extend(find_pans(rows, numbers=False, allow_system_ids=True))
                sinks_scanned.append(tbl_name)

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
                    AND attribution_status = 'ATTRIBUTED'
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
    telemetry.duplicate_conflicts = len(watermark.duplicate_conflicts)
    telemetry.watermark_outliers = len(watermark.outlier_quarantine)
    telemetry.processing_errors = sum(1 for r in gate.dlq if r.error_code == "PROCESSING_ERROR")
    telemetry.unattributed_rows = reconciliation.unattributed_rows
    telemetry.fx_missing_rows = reconciliation.fx_missing_rows
    telemetry.quarantine_dropped = quarantine_dropped
    telemetry.events_unaccounted = reconciliation.events_total - reconciliation.events_accounted
    telemetry.out_of_contract_count = reconciliation.out_of_contract_count
    telemetry.accepted_rollback = iceberg_table.rolled_back
    telemetry.late_dlq_fraction = reconciliation.late_dlq_fraction
    telemetry.late_fraction_ok = reconciliation.late_fraction_ok
    telemetry.resumed_batches = resumed_batches
    telemetry.cent_drift = reconciliation.total_cent_drift
    telemetry.duplicate_settlements = reconciliation.duplicate_settlements
    telemetry.iceberg_snapshots = len(iceberg_table.snapshots)
    telemetry.active_parquet_files = active_files_after_ingest
    telemetry.max_event_ts = watermark.max_event_ts
    telemetry.watermark_ts = watermark.watermark_ts

    manifest_summary = {
        "pre_v2_snapshot_id": pre_v2_snapshot_id,
        "pre_v2_row_count": pre_v2_row_count,
        "pre_v2_minor_sum": pre_v2_minor_sum,
        "latest_snapshot_id": latest_snapshot_id,
        "pan_key_source": pan_source,
        "resumed_batches": resumed_batches,
        "mart_counts": mart_summary.table_counts,
        "reconciliation": reconciliation.to_dict(),
    }
    telemetry.write_json(wh_path / "telemetry" / "metrics.json")
    (wh_path / "run_manifest.json").write_text(json.dumps(manifest_summary, indent=2), encoding="utf-8")

    # Final audit of everything persisted as JSON (telemetry, manifest, Iceberg metadata, quarantine files)
    audit_report = audit.scan_warehouse(wh_path)  # names, raw bytes and decoded values of every persisted file
    raw_pan_hits += audit_report.hits
    telemetry.unscannable_files = len(audit_report.unscannable)
    sinks_scanned += ["telemetry", "run_manifest", "iceberg_metadata", "parquet_files", "duckdb_file", "quarantine_files"]
    telemetry.raw_pan_leaks = len(raw_pan_hits)
    telemetry.write_json(wh_path / "telemetry" / "metrics.json")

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
        broker=broker,
        pan_key_source=pan_source,
        pan_sinks_scanned=tuple(sinks_scanned),
        unscannable_files=tuple(audit_report.unscannable),
        recovery_notes=tuple(iceberg_table.recovery_notes),
        clock_by_seq=clock_by_seq,
    )


def run_golden_eval_suite(
    num_events: int = 5000,
    seed: int = 42,
    warehouse_dir: str | Path | None = None,
    pan_key: str | None = None,
    accept_rollback: bool = False,
) -> EvalSuiteReport:
    """Execute all 14 Golden Chaos invariants (`S-01` .. `S-14`) and verify zero cent/dup drift."""
    if warehouse_dir is not None:
        return _evaluate_in_warehouse(
            Path(warehouse_dir), num_events=num_events, seed=seed, pan_key=pan_key, accept_rollback=accept_rollback
        )

    with tempfile.TemporaryDirectory(prefix="lakectl_eval_") as tmp_dir:
        return _evaluate_in_warehouse(
            Path(tmp_dir), num_events=num_events, seed=seed, pan_key=pan_key, accept_rollback=accept_rollback
        )


def _evaluate_in_warehouse(
    wh_dir: Path, num_events: int, seed: int, pan_key: str | None = None, accept_rollback: bool = False
) -> EvalSuiteReport:
    key, _ = resolve_pan_key(pan_key)
    art = execute_lakehouse_pipeline(
        wh_dir, num_events=num_events, seed=seed, num_batches=6, pan_key=pan_key, accept_rollback=accept_rollback
    )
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

    # S-07: Zero raw PAN in any sink (broker, every DLQ, Silver, Gold, telemetry, manifests)
    s07_ok = (
        len(art.raw_pan_hits) == 0
        and not art.card_pan_columns_present
        and art.all_tokens_valid
        and "broker" in art.pan_sinks_scanned
        and "contract_dlq" in art.pan_sinks_scanned
        and not art.unscannable_files
    )
    s07 = ScenarioResult(
        "S-07",
        "No PAN found across broker, DLQs, Silver, Gold, telemetry, manifests and file names (heuristic scan)",
        s07_ok,
        f"raw_pan_hits={len(art.raw_pan_hits)}, tokens_valid={art.all_tokens_valid}, "
        f"sinks={len(art.pan_sinks_scanned)}, unscannable={len(art.unscannable_files)}, key={art.pan_key_source}",
    )

    # S-08: Iceberg-style snapshot time-travel restores exact pre-v2 state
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
        "Iceberg-style snapshot time-travel restores exact pre-v2 state",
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

    s13 = _scenario_future_timestamp_poisoning(art, key)
    s14 = _scenario_crash_restart(key, num_events=num_events)

    scenarios = [s01, s02, s03, s04, s05, s06, s07, s08, s09, s10, s11, s12, s13, s14]
    passed_count = sum(1 for s in scenarios if s.passed)
    overall_passed = (
        passed_count == len(scenarios)
        and art.reconciliation.passed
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


def _count_status(outcomes: Sequence[WatermarkOutcome], status: str) -> int:
    return sum(1 for o in outcomes if o.status == status)


def _replay_engine(
    values: Sequence[dict[str, Any]],
    nows: Sequence[datetime],
    key: str,
    **engine_kwargs: Any,
) -> WatermarkEngine:
    engine = WatermarkEngine(pii_key=key, **engine_kwargs)
    for value, now in zip(values, nows):
        engine.process_event(dict(value), now=now)
    return engine


def _scenario_future_timestamp_poisoning(art: PipelineExecutionArtifacts, key: str) -> ScenarioResult:
    """S-13: a forged far-future timestamp must not strand legitimate events. Three independent layers are exercised.

    (a) edge: the contract gate rejects it against the processing clock; (b) engine only: the reference-clock ceiling
    quarantines it with no gate in front; (c) lagging stream: when the data trails the clock by hours the ceiling
    cannot help, so the watermark-jump guard must hold a +2 h leap, and the run with the guard disabled must strand
    events (proof the guard matters).
    """
    contracts = SchemaRegistry.from_directory(default_contracts_dir())
    v1, v2 = contracts["payment_event.v1"], contracts["payment_event.v2"]
    ds = art.dataset
    pos = max(1, len(ds.events) // 4)
    template = next(
        e for i, e in enumerate(ds.events[pos:], start=pos) if ds.event_labels[i] == "clean" and "card_pan" in e
    )
    attacker = {**template, "payment_id": "PAY-ATTACK-FUTURE", "event_ts": "2099-01-01T00:00:00Z"}

    # (a) full edge + engine with the attacker injected
    gate = ContractGate(pii_key=key)
    broker, _, _, clock_by_seq = _publish_through_edge(with_injected_events(ds, [(pos, attacker)]), v1, v2, gate, key)
    engine = WatermarkEngine(pii_key=key)
    outs: list[WatermarkOutcome] = []
    _process_records(broker.poll(TOPIC, "s13"), gate, engine, outs, clock_by_seq)
    edge = (len(engine.dlq_quarantine), _count_status(outs, "ACCEPTED"), sum(1 for r in gate.dlq if r.error_code == "EVENT_TS_IMPLAUSIBLE"))
    baseline_late = len(art.watermark.dlq_quarantine)
    baseline_accepted = _count_status(art.outcomes, "ACCEPTED")

    # (b)/(c) replay the already-validated, tokenized records through bare engines
    records = art.broker.records(TOPIC)
    values = [dict(r.value) for r in records]
    nows = [art.clock_by_seq[r.sequence_id] for r in records]
    at = max(1, len(values) // 4)
    clean_b = _replay_engine(values, nows, key)
    forged = {**values[at], "payment_id": "PAY-ATTACK-FUTURE", "event_ts": "2099-01-01T00:00:00Z"}
    hit_b = _replay_engine([*values[:at], forged, *values[at:]], [*nows[:at], nows[at], *nows[at:]], key)
    ceiling_ok = (
        len(hit_b.dlq_quarantine) == len(clean_b.dlq_quarantine)
        and len(hit_b.outlier_quarantine) == 1
        and hit_b.outlier_quarantine[0].reason == "EVENT_TS_AHEAD_OF_CLOCK"
    )

    lag_now = parse_iso_utc(ds.base_ts) + timedelta(hours=12)
    lag_nows = [lag_now] * (len(values) + 1)
    leap_ts = (parse_iso_utc(values[at]["event_ts"]) + timedelta(hours=2)).isoformat().replace("+00:00", "Z")
    leaping = {**values[at], "payment_id": "PAY-ATTACK-LEAP", "event_ts": leap_ts}
    stream = [*values[:at], leaping, *values[at:]]
    lag_clean = _replay_engine(values, lag_nows[:-1], key)
    guarded = _replay_engine(stream, lag_nows, key)
    unguarded = _replay_engine(stream, lag_nows, key, max_watermark_jump_sec=10**9)
    guard_ok = (
        len(guarded.dlq_quarantine) == len(lag_clean.dlq_quarantine)
        and len(guarded.outlier_quarantine) == 1
        and len(unguarded.dlq_quarantine) > len(lag_clean.dlq_quarantine)
    )

    ok = (edge == (baseline_late, baseline_accepted, 1) and ceiling_ok and guard_ok and art.reconciliation.late_fraction_ok)
    return ScenarioResult(
        "S-13",
        "Forged future timestamps cannot strand legitimate events (edge bound, clock ceiling, watermark-jump guard)",
        ok,
        f"late_dlq={edge[0]} (baseline {baseline_late}), edge_rejects={edge[2]}, "
        f"ceiling_outliers={len(hit_b.outlier_quarantine)}, jump_guard: guarded_late={len(guarded.dlq_quarantine)} "
        f"vs unguarded_late={len(unguarded.dlq_quarantine)} (baseline {len(lag_clean.dlq_quarantine)})",
    )


def _scenario_crash_restart(key: str, num_events: int) -> ScenarioResult:
    """S-14: crash between the Iceberg commit and the offset commit, restart, and prove no Silver duplicates."""
    small = generate_synthetic_dataset(num_events=min(max(num_events, 100), 400), seed=7)
    with tempfile.TemporaryDirectory(prefix="lakectl_s14_") as tmp:
        wh = Path(tmp)
        crashed = False
        try:
            execute_lakehouse_pipeline(wh, dataset=small, pan_key=key, fault_after_append_batch=2)
        except SimulatedCrash:
            crashed = True
        resumed = execute_lakehouse_pipeline(wh, dataset=small, pan_key=key)
        pids = IcebergTable(wh, "silver_payments").read_snapshot()["payment_id"].to_pylist()
    duplicates = len(pids) - len(set(pids))
    accepted = _count_status(resumed.outcomes, "ACCEPTED")
    ok = (
        crashed
        and duplicates == 0
        and len(pids) == accepted
        and resumed.telemetry.resumed_batches == 3
        and resumed.reconciliation.passed
    )
    return ScenarioResult(
        "S-14",
        "Crash between Silver commit and offset commit restarts with zero duplicate rows",
        ok,
        f"duplicates={duplicates}, rows={len(pids)}/{accepted}, resumed_batches={resumed.telemetry.resumed_batches}",
    )

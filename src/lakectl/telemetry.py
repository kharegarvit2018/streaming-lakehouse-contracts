"""Structured SLA telemetry and stage latency collector for the streaming lakehouse."""

from __future__ import annotations

import json
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


@dataclass
class PipelineTelemetry:
    """Telemetry snapshot emitted on each `lakectl` pipeline execution."""

    dataset_domain: str = "AegisPay Global Clearing"
    recorded_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    )
    bronze_events_total: int = 0
    silver_accepted_total: int = 0
    out_of_order_recovered: int = 0
    duplicate_replays_suppressed: int = 0
    dlq_contract_quarantined: int = 0
    dlq_late_quarantined: int = 0
    raw_pan_leaks: int = 0
    cent_drift: int = 0
    duplicate_settlements: int = 0
    duplicate_conflicts: int = 0
    watermark_outliers: int = 0
    processing_errors: int = 0
    unattributed_rows: int = 0
    fx_missing_rows: int = 0
    quarantine_dropped: int = 0
    events_unaccounted: int = 0
    out_of_contract_count: int = 0
    unscannable_files: int = 0
    accepted_rollback: bool = False
    late_dlq_fraction: float = 0.0
    late_fraction_ok: bool = True
    resumed_batches: int = 0
    pan_key_source: str = "unset"
    iceberg_snapshots: int = 0
    active_parquet_files: int = 0
    max_event_ts: str | None = None
    watermark_ts: str | None = None
    stage_timings_ms: dict[str, float] = field(default_factory=dict)

    @contextmanager
    def measure(self, stage_name: str) -> Iterator[None]:
        start = time.perf_counter()
        try:
            yield
        finally:
            elapsed_ms = round((time.perf_counter() - start) * 1000.0, 2)
            self.stage_timings_ms[stage_name] = elapsed_ms

    @property
    def sla_healthy(self) -> bool:
        return (
            self.raw_pan_leaks == 0
            and self.cent_drift == 0
            and self.duplicate_settlements == 0
            and self.late_fraction_ok
            and self.events_unaccounted == 0
            and self.quarantine_dropped == 0
            and self.unscannable_files == 0
        )

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["sla_healthy"] = self.sla_healthy
        return payload

    def write_json(self, output_path: str | Path) -> Path:
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(self.to_dict(), indent=2), encoding="utf-8")
        return target

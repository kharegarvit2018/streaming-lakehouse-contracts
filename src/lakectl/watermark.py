"""Stateful event-time watermark engine with tumbling/sliding fraud velocity windows and dedup."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from lakectl.contracts import parse_iso_utc
from lakectl.pii import DEFAULT_PII_SALT, sanitize_payment_event


def _epoch_to_iso(epoch_sec: int) -> str:
    return datetime.fromtimestamp(epoch_sec, tz=timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass
class WindowBucket:
    """Stateful event-time window aggregation bucket."""

    window_type: str
    window_start_epoch: int
    window_end_epoch: int
    card_token: str
    merchant_id: str
    currency: str
    tx_count: int = 0
    total_amount_minor: int = 0
    out_of_order_count: int = 0
    payment_ids: list[str] = field(default_factory=list)
    is_closed: bool = False

    @property
    def window_start(self) -> str:
        return _epoch_to_iso(self.window_start_epoch)

    @property
    def window_end(self) -> str:
        return _epoch_to_iso(self.window_end_epoch)

    def state_digest(self) -> str:
        payload = (
            f"{self.window_type}|{self.window_start_epoch}|{self.window_end_epoch}|"
            f"{self.card_token}|{self.merchant_id}|{self.currency}|"
            f"{self.tx_count}|{self.total_amount_minor}|{','.join(self.payment_ids)}"
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class LateQuarantineRecord:
    """Late straggler quarantined because `event_ts < watermark`."""

    payment_id: str
    event_ts: str
    watermark_ts: str
    lateness_sec: int
    reason: str
    amount_minor: int
    currency: str
    raw_payload: dict[str, Any]


@dataclass(frozen=True)
class DuplicateReplayRecord:
    """Idempotently suppressed broker replay duplicate."""

    payment_id: str
    event_ts: str
    amount_minor: int
    currency: str


@dataclass(frozen=True)
class WatermarkOutcome:
    """Per-event routing decision emitted by `WatermarkEngine.process_event`."""

    status: str  # ACCEPTED | DUPLICATE_REPLAY | LATE_STRAGGLER
    payment_id: str
    event_ts: str
    watermark_ts: str | None
    tumbling_window_start: str | None = None
    tumbling_window_end: str | None = None
    arrival_window_start: str | None = None
    was_out_of_order: bool = False
    reason: str | None = None
    sanitized_record: dict[str, Any] | None = None


class WatermarkEngine:
    """Stateful event-time processor with watermark advancement, window sealing, and payment_id dedup."""

    def __init__(
        self,
        allowed_lateness_sec: int = 120,
        window_sec: int = 60,
        slide_sec: int = 60,
        sliding_window_sec: int = 300,
        pii_salt: str = DEFAULT_PII_SALT,
    ) -> None:
        if allowed_lateness_sec < 0:
            raise ValueError("allowed_lateness_sec must be >= 0")
        if window_sec <= 0 or slide_sec <= 0 or sliding_window_sec <= 0:
            raise ValueError("Window durations must be positive integers")
        if sliding_window_sec % slide_sec != 0:
            raise ValueError("sliding_window_sec must be an integer multiple of slide_sec")

        self.allowed_lateness_sec = allowed_lateness_sec
        self.window_sec = window_sec
        self.slide_sec = slide_sec
        self.sliding_window_sec = sliding_window_sec
        self.pii_salt = pii_salt

        self.max_event_epoch: int | None = None
        self.watermark_epoch: int | None = None

        self._seen_payment_ids: set[str] = set()
        self._quarantined_payment_ids: set[str] = set()

        self.accepted_records: list[dict[str, Any]] = []
        self.dlq_quarantine: list[LateQuarantineRecord] = []
        self.duplicate_replays: list[DuplicateReplayRecord] = []

        self.tumbling_windows: dict[tuple[int, int, str, str, str], WindowBucket] = {}
        self.sliding_windows: dict[tuple[int, int, str, str, str], WindowBucket] = {}
        self._open_tumbling_by_end: dict[int, list[tuple[int, int, str, str, str]]] = {}
        self._open_sliding_by_end: dict[int, list[tuple[int, int, str, str, str]]] = {}
        self._sealed_digests: dict[tuple[str, int, int, str, str, str], str] = {}

    @property
    def max_event_ts(self) -> str | None:
        return _epoch_to_iso(self.max_event_epoch) if self.max_event_epoch is not None else None

    @property
    def watermark_ts(self) -> str | None:
        return _epoch_to_iso(self.watermark_epoch) if self.watermark_epoch is not None else None

    def process_event(self, event: Mapping[str, Any]) -> WatermarkOutcome:
        """Process a validated payment event with idempotency, watermark enforcement, and window bucketing."""
        payment_id = str(event["payment_id"])
        event_dt = parse_iso_utc(str(event["event_ts"]))
        event_epoch = int(event_dt.timestamp())
        amount_minor = int(event["amount_minor"])
        currency = str(event["currency"])

        # 1. Idempotent deduplication by payment_id prior to window or Silver state mutation
        if payment_id in self._seen_payment_ids or payment_id in self._quarantined_payment_ids:
            self.duplicate_replays.append(
                DuplicateReplayRecord(
                    payment_id=payment_id,
                    event_ts=str(event["event_ts"]),
                    amount_minor=amount_minor,
                    currency=currency,
                )
            )
            return WatermarkOutcome(
                status="DUPLICATE_REPLAY",
                payment_id=payment_id,
                event_ts=str(event["event_ts"]),
                watermark_ts=self.watermark_ts,
                reason="DUPLICATE_PAYMENT_ID",
            )

        prev_max = self.max_event_epoch
        was_out_of_order = prev_max is not None and event_epoch < prev_max

        # 2. Advance max_event_ts and watermark = max_event_ts - allowed_lateness_sec
        if self.max_event_epoch is None or event_epoch > self.max_event_epoch:
            self.max_event_epoch = event_epoch
            self.watermark_epoch = self.max_event_epoch - self.allowed_lateness_sec
            self._seal_expired_windows(self.watermark_epoch)

        assert self.max_event_epoch is not None and self.watermark_epoch is not None
        arrival_w_start = (self.max_event_epoch // self.window_sec) * self.window_sec

        # 3. Quarantine late stragglers strictly behind the current watermark
        if event_epoch < self.watermark_epoch:
            self._quarantined_payment_ids.add(payment_id)
            lateness = self.max_event_epoch - event_epoch
            q_rec = LateQuarantineRecord(
                payment_id=payment_id,
                event_ts=str(event["event_ts"]),
                watermark_ts=_epoch_to_iso(self.watermark_epoch),
                lateness_sec=lateness,
                reason="LATE_BEYOND_WATERMARK",
                amount_minor=amount_minor,
                currency=currency,
                raw_payload=dict(event),
            )
            self.dlq_quarantine.append(q_rec)
            return WatermarkOutcome(
                status="LATE_STRAGGLER",
                payment_id=payment_id,
                event_ts=str(event["event_ts"]),
                watermark_ts=_epoch_to_iso(self.watermark_epoch),
                arrival_window_start=_epoch_to_iso(arrival_w_start),
                was_out_of_order=True,
                reason="LATE_BEYOND_WATERMARK",
            )

        # 4. Accept in-order or within-watermark out-of-order event, tokenize PII, and update windows
        self._seen_payment_ids.add(payment_id)
        sanitized = sanitize_payment_event(event, salt=self.pii_salt)
        self.accepted_records.append(sanitized)

        card_token = sanitized["card_token"]
        merchant_id = str(sanitized["merchant_id"])

        # 1-min tumbling window bucketed by true event_ts
        t_start = (event_epoch // self.window_sec) * self.window_sec
        t_end = t_start + self.window_sec
        t_key = (t_start, t_end, card_token, merchant_id, currency)
        t_bucket = self.tumbling_windows.get(t_key)
        if t_bucket is None:
            t_bucket = WindowBucket(
                window_type="tumbling_1m",
                window_start_epoch=t_start,
                window_end_epoch=t_end,
                card_token=card_token,
                merchant_id=merchant_id,
                currency=currency,
            )
            self.tumbling_windows[t_key] = t_bucket
            self._open_tumbling_by_end.setdefault(t_end, []).append(t_key)
        if t_bucket.is_closed:  # pragma: no cover - guarded by watermark invariant
            raise RuntimeError("Attempted to mutate a closed tumbling window")
        t_bucket.tx_count += 1
        t_bucket.total_amount_minor += amount_minor
        if was_out_of_order:
            t_bucket.out_of_order_count += 1
        t_bucket.payment_ids.append(payment_id)

        # 5-min sliding fraud-velocity windows (sliding every slide_sec)
        num_slides = self.sliding_window_sec // self.slide_sec
        anchor = (event_epoch // self.slide_sec) * self.slide_sec
        for step in range(num_slides):
            s_start = anchor - (step * self.slide_sec)
            s_end = s_start + self.sliding_window_sec
            if s_start <= event_epoch < s_end:
                s_key = (s_start, s_end, card_token, merchant_id, currency)
                s_bucket = self.sliding_windows.get(s_key)
                if s_bucket is None:
                    s_bucket = WindowBucket(
                        window_type="sliding_5m",
                        window_start_epoch=s_start,
                        window_end_epoch=s_end,
                        card_token=card_token,
                        merchant_id=merchant_id,
                        currency=currency,
                    )
                    self.sliding_windows[s_key] = s_bucket
                    self._open_sliding_by_end.setdefault(s_end, []).append(s_key)
                if s_bucket.is_closed:  # pragma: no cover - guarded by watermark invariant
                    raise RuntimeError("Attempted to mutate a closed sliding window")
                s_bucket.tx_count += 1
                s_bucket.total_amount_minor += amount_minor
                if was_out_of_order:
                    s_bucket.out_of_order_count += 1
                s_bucket.payment_ids.append(payment_id)

        return WatermarkOutcome(
            status="ACCEPTED",
            payment_id=payment_id,
            event_ts=str(event["event_ts"]),
            watermark_ts=_epoch_to_iso(self.watermark_epoch),
            tumbling_window_start=_epoch_to_iso(t_start),
            tumbling_window_end=_epoch_to_iso(t_end),
            arrival_window_start=_epoch_to_iso(arrival_w_start),
            was_out_of_order=was_out_of_order,
            sanitized_record=sanitized,
        )

    def _seal_expired_windows(self, watermark_epoch: int) -> None:
        expired_t = [end_ep for end_ep in self._open_tumbling_by_end if end_ep <= watermark_epoch]
        for end_ep in expired_t:
            for key in self._open_tumbling_by_end.pop(end_ep):
                w_start, w_end, c_tok, m_id, ccy = key
                bucket = self.tumbling_windows[key]
                bucket.is_closed = True
                self._sealed_digests[("tumbling_1m", w_start, w_end, c_tok, m_id, ccy)] = bucket.state_digest()

        expired_s = [end_ep for end_ep in self._open_sliding_by_end if end_ep <= watermark_epoch]
        for end_ep in expired_s:
            for key in self._open_sliding_by_end.pop(end_ep):
                s_start, s_end, c_tok, m_id, ccy = key
                bucket = self.sliding_windows[key]
                bucket.is_closed = True
                self._sealed_digests[("sliding_5m", s_start, s_end, c_tok, m_id, ccy)] = bucket.state_digest()

    def verify_closed_windows_immutable(self) -> bool:
        """Verify that every sealed window's cryptographic state digest matches its seal-time snapshot."""
        for (w_type, w_start, w_end, c_tok, m_id, ccy), expected_digest in self._sealed_digests.items():
            store = self.tumbling_windows if w_type == "tumbling_1m" else self.sliding_windows
            bucket = store[(w_start, w_end, c_tok, m_id, ccy)]
            if not bucket.is_closed or bucket.state_digest() != expected_digest:
                return False
        return True

    def export_tumbling_rows(self) -> list[dict[str, Any]]:
        """Export 1-minute tumbling fraud-velocity windows sorted deterministically."""
        rows: list[dict[str, Any]] = []
        for key in sorted(self.tumbling_windows.keys()):
            b = self.tumbling_windows[key]
            rows.append(
                {
                    "window_start": b.window_start,
                    "window_end": b.window_end,
                    "card_token": b.card_token,
                    "merchant_id": b.merchant_id,
                    "currency": b.currency,
                    "tx_count": b.tx_count,
                    "window_amount_minor": b.total_amount_minor,
                    "out_of_order_count": b.out_of_order_count,
                    "is_closed": b.is_closed,
                }
            )
        return rows

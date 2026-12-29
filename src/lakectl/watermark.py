"""Stateful event-time watermark engine with tumbling/sliding fraud velocity windows and dedup."""

from __future__ import annotations

import hashlib
import heapq
import json
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from lakectl.contracts import parse_iso_utc
from lakectl.pii import redact_payload, resolve_pan_key, sanitize_payment_event

MIN_EVENT_EPOCH = int(datetime(2000, 1, 1, tzinfo=timezone.utc).timestamp())
MAX_EVENT_EPOCH = int(datetime(2100, 1, 1, tzinfo=timezone.utc).timestamp())
DEFAULT_REPLAY_WINDOW_SEC = 3600
DEFAULT_MAX_WATERMARK_JUMP_SEC = 3600
DEFAULT_MAX_FUTURE_SKEW_SEC = 60


def _epoch_to_iso(epoch_sec: int) -> str:
    return datetime.fromtimestamp(epoch_sec, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def payload_fingerprint(sanitized: Mapping[str, Any]) -> str:
    """Canonical SHA-256 of a sanitized event (None-valued optionals ignored) used to tell replays from conflicts."""
    canonical = json.dumps({k: v for k, v in sanitized.items() if v is not None}, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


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
class DuplicateConflictRecord:
    """Same `payment_id` re-delivered with a different payload: quarantined, never silently dropped."""

    payment_id: str
    event_ts: str
    amount_minor: int
    currency: str
    original_fingerprint: str
    conflicting_fingerprint: str
    raw_payload: dict[str, Any]
    reason: str = "DUPLICATE_CONFLICT"


@dataclass(frozen=True)
class OutlierQuarantineRecord:
    """Event whose timestamp is ahead of the reference clock or would jump the watermark implausibly far."""

    payment_id: str
    event_ts: str
    max_event_ts: str | None
    jump_sec: int
    amount_minor: int
    currency: str
    raw_payload: dict[str, Any]
    reason: str = "WATERMARK_OUTLIER"  # or EVENT_TS_AHEAD_OF_CLOCK


@dataclass(frozen=True)
class WatermarkOutcome:
    """Per-event routing decision emitted by `WatermarkEngine.process_event`."""

    status: str  # ACCEPTED | DUPLICATE_REPLAY | DUPLICATE_CONFLICT | LATE_STRAGGLER | WATERMARK_OUTLIER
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
    """Stateful event-time processor: watermark advancement, window sealing, payload-aware dedup, bounded state.

    Dedup ledger and closed windows are evicted once they fall more than `dedup_horizon_sec` behind the newest
    event time (default: watermark delay + a one-hour replay window), so state is O(horizon), not O(stream). A
    replay older than the horizon is necessarily behind the watermark and is quarantined as late, never re-accepted.

    The jump guard (opt-in `outlier_resync_after` resync is OFF by default) holds a leap of more than
    `max_watermark_jump_sec` within the clock; the watermark can never be advanced past `reference clock + max_future_skew_sec` (the clock is injectable and
    defaults to wall-clock time; `process_event(now=...)` overrides it per event), so an event with a forged future
    timestamp is quarantined however many of them arrive. `register_committed` lets the caller feed the engine the
    ids/payloads already committed to Silver, which survive ledger eviction (an index that grows with Silver rows).
    """

    def __init__(
        self,
        allowed_lateness_sec: int = 120,
        window_sec: int = 60,
        slide_sec: int = 60,
        sliding_window_sec: int = 300,
        pii_key: str | None = None,
        dedup_horizon_sec: int | None = None,
        max_watermark_jump_sec: int = DEFAULT_MAX_WATERMARK_JUMP_SEC,
        outlier_resync_after: int | None = None,
        retain_accepted_records: bool = True,
        on_window_evicted: Callable[[str, dict[str, Any]], None] | None = None,
        clock: Callable[[], datetime] | None = None,
        max_future_skew_sec: int | None = None,
    ) -> None:
        if allowed_lateness_sec < 0:
            raise ValueError("allowed_lateness_sec must be >= 0")
        if window_sec <= 0 or slide_sec <= 0 or sliding_window_sec <= 0:
            raise ValueError("Window durations must be positive integers")
        if sliding_window_sec % slide_sec != 0:
            raise ValueError("sliding_window_sec must be an integer multiple of slide_sec")
        horizon = allowed_lateness_sec + DEFAULT_REPLAY_WINDOW_SEC if dedup_horizon_sec is None else dedup_horizon_sec
        if horizon < allowed_lateness_sec:
            raise ValueError("dedup_horizon_sec must be >= allowed_lateness_sec (the watermark delay)")
        if max_watermark_jump_sec <= 0 or (outlier_resync_after is not None and outlier_resync_after < 1):
            raise ValueError("max_watermark_jump_sec must be > 0 and outlier_resync_after None or >= 1")
        skew = min(DEFAULT_MAX_FUTURE_SKEW_SEC, allowed_lateness_sec) if max_future_skew_sec is None else max_future_skew_sec
        if skew < 0 or skew > allowed_lateness_sec:
            raise ValueError("max_future_skew_sec must be between 0 and allowed_lateness_sec")
        self.max_future_skew_sec = skew
        self._clock = clock or (lambda: datetime.now(timezone.utc))

        self.allowed_lateness_sec = allowed_lateness_sec
        self.window_sec = window_sec
        self.slide_sec = slide_sec
        self.sliding_window_sec = sliding_window_sec
        self.dedup_horizon_sec = horizon
        self.max_watermark_jump_sec = max_watermark_jump_sec
        self.outlier_resync_after = outlier_resync_after
        self.retain_accepted_records = retain_accepted_records
        self._on_window_evicted = on_window_evicted
        self._pii_key, self.pii_key_source = resolve_pan_key(pii_key)

        self.max_event_epoch: int | None = None
        self.watermark_epoch: int | None = None

        # payment_id -> (payload fingerprint, event epoch) for accepted AND late-quarantined payments
        self._ledger: dict[str, tuple[str, int]] = {}
        self._ledger_heap: list[tuple[int, str]] = []
        self._committed: dict[str, str] = {}  # payment_id -> fingerprint of what Silver already holds
        self._outlier_streak: list[int] = []

        self.accepted_records: list[dict[str, Any]] = []
        self.dlq_quarantine: list[LateQuarantineRecord] = []
        self.duplicate_replays: list[DuplicateReplayRecord] = []
        self.duplicate_conflicts: list[DuplicateConflictRecord] = []
        self.outlier_quarantine: list[OutlierQuarantineRecord] = []

        self.tumbling_windows: dict[tuple[int, int, str, str, str], WindowBucket] = {}
        self.sliding_windows: dict[tuple[int, int, str, str, str], WindowBucket] = {}
        self._open_tumbling_by_end: dict[int, list[tuple[int, int, str, str, str]]] = {}
        self._open_sliding_by_end: dict[int, list[tuple[int, int, str, str, str]]] = {}
        self._sealed_digests: dict[tuple[str, int, int, str, str, str], str] = {}
        self._closed_heap: list[tuple[int, str, tuple[int, int, str, str, str]]] = []

    @property
    def max_event_ts(self) -> str | None:
        return _epoch_to_iso(self.max_event_epoch) if self.max_event_epoch is not None else None

    @property
    def watermark_ts(self) -> str | None:
        return _epoch_to_iso(self.watermark_epoch) if self.watermark_epoch is not None else None

    def state_size(self) -> dict[str, int]:
        """Entry counts of every in-memory state structure (for boundedness assertions and telemetry)."""
        return {
            "ledger": len(self._ledger),
            "committed_index": len(self._committed),
            "tumbling": len(self.tumbling_windows),
            "sliding": len(self.sliding_windows),
            "sealed_digests": len(self._sealed_digests),
        }

    def register_committed(self, sanitized_records: Iterable[Mapping[str, Any]]) -> None:
        """Record payments committed to Silver so beyond-horizon replays/changed re-sends are caught after eviction."""
        for record in sanitized_records:
            self._committed[str(record["payment_id"])] = payload_fingerprint(record)[:32]

    def process_event(self, event: Mapping[str, Any], now: datetime | None = None) -> WatermarkOutcome:
        """Process one validated event: dedup by payload, guard the watermark, enforce lateness, bucket windows.

        All fallible work (sanitizing, parsing, range checks) happens before any state is mutated, so an exception
        leaves the engine unchanged and the caller can quarantine just this event.
        """
        sanitized = sanitize_payment_event(event, key=self._pii_key)
        payment_id = str(sanitized["payment_id"]).strip().upper()  # ids are case/whitespace-insensitive
        sanitized["payment_id"] = payment_id
        event_ts_raw = str(sanitized["event_ts"])
        event_epoch = int(parse_iso_utc(event_ts_raw).timestamp())
        if not MIN_EVENT_EPOCH <= event_epoch <= MAX_EVENT_EPOCH:
            raise ValueError("event_ts outside the supported 2000-2100 range")
        amount_minor = int(sanitized["amount_minor"])
        currency = str(sanitized["currency"])
        fingerprint = payload_fingerprint(sanitized)
        reference_epoch = int((now if now is not None else self._clock()).timestamp())
        clock_ceiling = reference_epoch + self.max_future_skew_sec

        # 1. Idempotent dedup by payment_id: identical payload is a replay, a different payload is a conflict.
        #    Ledger first (streaming state), then the committed-Silver index (survives ledger eviction).
        known = self._ledger.get(payment_id)
        if known is None and payment_id in self._committed:
            known = (self._committed[payment_id], 0)
            full_match = self._committed[payment_id] == fingerprint[:32]
        else:
            full_match = known is not None and known[0] == fingerprint
        if known is not None:
            if full_match:
                self.duplicate_replays.append(
                    DuplicateReplayRecord(payment_id, event_ts_raw, amount_minor, currency)
                )
                return WatermarkOutcome(
                    status="DUPLICATE_REPLAY",
                    payment_id=payment_id,
                    event_ts=event_ts_raw,
                    watermark_ts=self.watermark_ts,
                    reason="DUPLICATE_PAYMENT_ID",
                )
            self.duplicate_conflicts.append(
                DuplicateConflictRecord(
                    payment_id=payment_id,
                    event_ts=event_ts_raw,
                    amount_minor=amount_minor,
                    currency=currency,
                    original_fingerprint=known[0],
                    conflicting_fingerprint=fingerprint,
                    raw_payload=redact_payload(sanitized, self._pii_key),
                )
            )
            return WatermarkOutcome(
                status="DUPLICATE_CONFLICT",
                payment_id=payment_id,
                event_ts=event_ts_raw,
                watermark_ts=self.watermark_ts,
                reason="DUPLICATE_CONFLICT",
            )

        # 2a. Reference-clock ceiling: the watermark can never be pushed past the clock, whatever else happens
        if event_epoch > clock_ceiling:
            return self._quarantine_outlier(
                payment_id, event_ts_raw, event_epoch, amount_minor, currency, sanitized, "EVENT_TS_AHEAD_OF_CLOCK"
            )

        # 2b. Jump guard: a sudden leap within the clock must be confirmed by consecutive events before we follow it
        if self.max_event_epoch is not None and event_epoch - self.max_event_epoch > self.max_watermark_jump_sec:
            streak = self._outlier_streak
            if streak and abs(event_epoch - streak[0]) > self.max_watermark_jump_sec:
                streak.clear()
            streak.append(event_epoch)
            if self.outlier_resync_after is None or len(streak) < self.outlier_resync_after:
                return self._quarantine_outlier(
                    payment_id, event_ts_raw, event_epoch, amount_minor, currency, sanitized, "WATERMARK_OUTLIER"
                )
            streak.clear()  # consistent events, all at or behind the clock: a genuine gap, resync to it
        else:
            self._outlier_streak.clear()

        prev_max = self.max_event_epoch
        was_out_of_order = prev_max is not None and event_epoch < prev_max

        # 3. Advance max_event_ts and watermark = max_event_ts - allowed_lateness_sec
        if self.max_event_epoch is None or event_epoch > self.max_event_epoch:
            self.max_event_epoch = event_epoch
            self.watermark_epoch = self.max_event_epoch - self.allowed_lateness_sec
            self._seal_expired_windows(self.watermark_epoch)
            self._evict_state()

        assert self.max_event_epoch is not None and self.watermark_epoch is not None
        arrival_w_start = (self.max_event_epoch // self.window_sec) * self.window_sec

        # 4. Quarantine late stragglers strictly behind the current watermark. An event older than the dedup horizon
        #    may be a replay of something already settled (its ledger entry is gone): label it so a DLQ re-drive
        #    knows to dedupe against Silver before re-processing.
        if event_epoch < self.watermark_epoch:
            beyond_horizon = event_epoch < self.max_event_epoch - self.dedup_horizon_sec
            late_reason = "REPLAY_OR_LATE_BEYOND_HORIZON" if beyond_horizon else "LATE_BEYOND_WATERMARK"
            self._remember(payment_id, fingerprint, event_epoch)
            self.dlq_quarantine.append(
                LateQuarantineRecord(
                    payment_id=payment_id,
                    event_ts=event_ts_raw,
                    watermark_ts=_epoch_to_iso(self.watermark_epoch),
                    lateness_sec=self.max_event_epoch - event_epoch,
                    reason=late_reason,
                    amount_minor=amount_minor,
                    currency=currency,
                    raw_payload=redact_payload(sanitized, self._pii_key),
                )
            )
            return WatermarkOutcome(
                status="LATE_STRAGGLER",
                payment_id=payment_id,
                event_ts=event_ts_raw,
                watermark_ts=_epoch_to_iso(self.watermark_epoch),
                arrival_window_start=_epoch_to_iso(arrival_w_start),
                was_out_of_order=True,
                reason=late_reason,
            )

        # 5. Accept in-order or within-watermark out-of-order event and update windows
        self._remember(payment_id, fingerprint, event_epoch)
        if self.retain_accepted_records:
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
            event_ts=event_ts_raw,
            watermark_ts=_epoch_to_iso(self.watermark_epoch),
            tumbling_window_start=_epoch_to_iso(t_start),
            tumbling_window_end=_epoch_to_iso(t_end),
            arrival_window_start=_epoch_to_iso(arrival_w_start),
            was_out_of_order=was_out_of_order,
            sanitized_record=sanitized,
        )

    def _quarantine_outlier(
        self,
        payment_id: str,
        event_ts_raw: str,
        event_epoch: int,
        amount_minor: int,
        currency: str,
        sanitized: Mapping[str, Any],
        reason: str,
    ) -> WatermarkOutcome:
        self.outlier_quarantine.append(
            OutlierQuarantineRecord(
                payment_id=payment_id,
                event_ts=event_ts_raw,
                max_event_ts=self.max_event_ts,
                jump_sec=event_epoch - (self.max_event_epoch if self.max_event_epoch is not None else event_epoch),
                amount_minor=amount_minor,
                currency=currency,
                raw_payload=redact_payload(sanitized, self._pii_key),
                reason=reason,
            )
        )
        return WatermarkOutcome(
            status="WATERMARK_OUTLIER",
            payment_id=payment_id,
            event_ts=event_ts_raw,
            watermark_ts=self.watermark_ts,
            reason=reason,
        )

    def _remember(self, payment_id: str, fingerprint: str, event_epoch: int) -> None:
        self._ledger[payment_id] = (fingerprint, event_epoch)
        heapq.heappush(self._ledger_heap, (event_epoch, payment_id))

    def _seal_expired_windows(self, watermark_epoch: int) -> None:
        for kind, open_by_end, store in (
            ("tumbling_1m", self._open_tumbling_by_end, self.tumbling_windows),
            ("sliding_5m", self._open_sliding_by_end, self.sliding_windows),
        ):
            for end_ep in [e for e in open_by_end if e <= watermark_epoch]:
                for key in open_by_end.pop(end_ep):
                    w_start, w_end, c_tok, m_id, ccy = key
                    bucket = store[key]
                    bucket.is_closed = True
                    self._sealed_digests[(kind, w_start, w_end, c_tok, m_id, ccy)] = bucket.state_digest()
                    heapq.heappush(self._closed_heap, (w_end, kind, key))

    def _evict_state(self) -> None:
        """Drop dedup entries and closed windows that fell more than the horizon behind the newest event time."""
        assert self.max_event_epoch is not None
        cutoff = self.max_event_epoch - self.dedup_horizon_sec
        while self._ledger_heap and self._ledger_heap[0][0] < cutoff:
            _, pid = heapq.heappop(self._ledger_heap)
            entry = self._ledger.get(pid)
            if entry is not None and entry[1] < cutoff:
                del self._ledger[pid]
        while self._closed_heap and self._closed_heap[0][0] < cutoff:
            _, kind, key = heapq.heappop(self._closed_heap)
            store = self.tumbling_windows if kind == "tumbling_1m" else self.sliding_windows
            bucket = store.pop(key)
            self._sealed_digests.pop((kind, *key), None)
            if self._on_window_evicted is not None:
                self._on_window_evicted(kind, self._bucket_row(bucket))

    def verify_closed_windows_immutable(self) -> bool:
        """Verify that every sealed window's cryptographic state digest matches its seal-time snapshot."""
        for (w_type, w_start, w_end, c_tok, m_id, ccy), expected_digest in self._sealed_digests.items():
            store = self.tumbling_windows if w_type == "tumbling_1m" else self.sliding_windows
            bucket = store[(w_start, w_end, c_tok, m_id, ccy)]
            if not bucket.is_closed or bucket.state_digest() != expected_digest:
                return False
        return True

    @staticmethod
    def _bucket_row(b: WindowBucket) -> dict[str, Any]:
        return {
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

    def export_tumbling_rows(self) -> list[dict[str, Any]]:
        """Export retained 1-minute tumbling windows (evicted ones went to `on_window_evicted`), sorted."""
        return [self._bucket_row(self.tumbling_windows[key]) for key in sorted(self.tumbling_windows)]

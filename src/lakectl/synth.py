"""Deterministic synthetic chaos generator for the AegisPay Global Clearing dataset."""

from __future__ import annotations

import math
import random
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Any

DATASET_DOMAIN = "AegisPay Global Clearing"
BASE_EPOCH = datetime(2026, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
MIDPOINT_OFFSET_SEC = 3 * 3600  # T + 03:00:00Z
STREAM_SPAN_SEC = 6 * 3600      # 6-hour clearing window [00:00:00Z, 06:00:00Z]
INITIAL_EFFECTIVE_TS = "2026-01-01T00:00:00Z"

CURRENCIES: tuple[str, ...] = ("AED", "INR", "EUR", "GBP", "USD", "SGD")
MERCHANT_COUNTRIES: tuple[str, ...] = ("AE", "IN", "NL", "DE", "GB", "US")

COUNTRY_CORRIDORS: dict[str, tuple[str, ...]] = {
    "AE": ("AE-DOM", "AE-IN", "AE-GB"),
    "IN": ("IN-DOM", "IN-AE", "IN-SG"),
    "NL": ("EU-SEPA", "NL-GB", "NL-US"),
    "DE": ("EU-SEPA", "DE-US", "DE-GB"),
    "GB": ("GB-DOM", "GB-EU", "GB-AE"),
    "US": ("US-DOM", "US-EU", "US-GB"),
}

FX_RATES_TABLE: tuple[dict[str, Any], ...] = (
    {"currency": "AED", "effective_date": "2026-06-01", "rate_to_usd": 0.272294, "rate_to_eur": 0.250510, "minor_unit_scale": 100},
    {"currency": "INR", "effective_date": "2026-06-01", "rate_to_usd": 0.011950, "rate_to_eur": 0.010994, "minor_unit_scale": 100},
    {"currency": "EUR", "effective_date": "2026-06-01", "rate_to_usd": 1.086957, "rate_to_eur": 1.000000, "minor_unit_scale": 100},
    {"currency": "GBP", "effective_date": "2026-06-01", "rate_to_usd": 1.270000, "rate_to_eur": 1.168400, "minor_unit_scale": 100},
    {"currency": "USD", "effective_date": "2026-06-01", "rate_to_usd": 1.000000, "rate_to_eur": 0.920000, "minor_unit_scale": 100},
    {"currency": "SGD", "effective_date": "2026-06-01", "rate_to_usd": 0.742000, "rate_to_eur": 0.682640, "minor_unit_scale": 100},
)


def _format_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class SyntheticClearingDataset:
    """Complete deterministic synthetic chaos dataset for AegisPay Global Clearing."""

    events: list[dict[str, Any]]
    event_labels: list[str]
    merchants_changelog: list[dict[str, Any]]
    fx_rates: list[dict[str, Any]]
    base_ts: str
    midpoint_ts: str
    v2_cutover_index: int
    pinned_pre_change_payment_id: str
    pinned_post_change_payment_id: str
    summary_counts: dict[str, int]
    # Simulated ingest clock: seconds after `base_ts` at which each event reaches the edge (deterministic under seed)
    ingest_offsets_sec: list[int] = field(default_factory=list)


def luhn_complete(partial_pan: str) -> str:
    """Append the Luhn check digit to a digits-only partial PAN."""
    total = 0
    for idx, ch in enumerate(reversed(partial_pan)):
        n = int(ch)
        if idx % 2 == 0:
            n = n * 2 - 9 if n > 4 else n * 2
        total += n
    return partial_pan + str((10 - total % 10) % 10)


def with_injected_events(
    dataset: SyntheticClearingDataset,
    injections: Sequence[tuple[int, Mapping[str, Any]]],
) -> SyntheticClearingDataset:
    """Return a copy with extra events inserted *before* the given original positions (adversarial test hook).

    Injected events inherit the ingest time of the event they are inserted before, are labelled `injected`, and
    shift the schema-v2 cutover when they land ahead of it.
    """
    events = list(dataset.events)
    labels = list(dataset.event_labels)
    ingest = list(dataset.ingest_offsets_sec)
    cutover = dataset.v2_cutover_index
    for pos, event in sorted(injections, key=lambda item: item[0], reverse=True):
        events.insert(pos, dict(event))
        labels.insert(pos, "injected")
        ingest.insert(pos, ingest[min(pos, len(ingest) - 1)])
        if pos < cutover:
            cutover += 1
    counts = {**dataset.summary_counts, "total": len(events), "injected": len(injections)}
    return replace(
        dataset,
        events=events,
        event_labels=labels,
        ingest_offsets_sec=ingest,
        v2_cutover_index=cutover,
        summary_counts=counts,
    )


def build_merchants_changelog(base_epoch: datetime = BASE_EPOCH) -> list[dict[str, Any]]:
    """Build 40 merchants across 6 countries plus 12 midpoint SCD2 risk-tier & MDR evolutions."""
    midpoint_iso = _format_utc(base_epoch + timedelta(seconds=MIDPOINT_OFFSET_SEC))
    changelog: list[dict[str, Any]] = []

    for idx in range(1, 41):
        merchant_id = f"M-{idx:03d}"
        country = MERCHANT_COUNTRIES[(idx - 1) % len(MERCHANT_COUNTRIES)]
        if idx <= 12:
            initial_tier, initial_bps = "LOW", 180
        elif idx <= 28:
            initial_tier, initial_bps = "LOW", 155
        else:
            initial_tier, initial_bps = "MEDIUM", 215

        changelog.append(
            {
                "merchant_id": merchant_id,
                "merchant_name": f"AegisPay Merchant {idx:03d} ({country})",
                "country": country,
                "risk_tier": initial_tier,
                "mdr_bps": initial_bps,
                "effective_ts": INITIAL_EFFECTIVE_TS,
            }
        )

    # 12 merchants evolve risk_tier LOW -> HIGH_RISK and mdr_bps 180 -> 295 at exact midpoint T + 03:00:00Z
    for idx in range(1, 13):
        merchant_id = f"M-{idx:03d}"
        country = MERCHANT_COUNTRIES[(idx - 1) % len(MERCHANT_COUNTRIES)]
        changelog.append(
            {
                "merchant_id": merchant_id,
                "merchant_name": f"AegisPay Merchant {idx:03d} ({country})",
                "country": country,
                "risk_tier": "HIGH_RISK",
                "mdr_bps": 295,
                "effective_ts": midpoint_iso,
            }
        )

    return changelog


def generate_synthetic_dataset(
    num_events: int = 5000,
    seed: int = 42,
    base_epoch: datetime = BASE_EPOCH,
) -> SyntheticClearingDataset:
    """Generate `num_events` deterministic payment clearing events across all 6 chaos classes.

    Chaos class distribution:
      - 82% clean v1 in-order
      -  8% out-of-order (<120s behind max_event_ts, inside watermark)
      -  2% too-late stragglers (>120s behind watermark)
      -  5% at-least-once broker replay duplicates (identical payment_id)
      -  2% schema v2 additive events (sca_3ds_status + device_risk_score)
      -  1% poison-pill contract breaches
    """
    if num_events < 100:
        raise ValueError("num_events must be >= 100 to represent all 6 chaos classes cleanly")

    rng = random.Random(seed)
    merchants_changelog = build_merchants_changelog(base_epoch=base_epoch)
    merchant_countries = {
        row["merchant_id"]: row["country"]
        for row in merchants_changelog
        if row["effective_ts"] == INITIAL_EFFECTIVE_TS
    }
    merchant_ids = sorted(merchant_countries.keys())

    # Pool of 240 synthetic 16-digit Luhn-valid card PANs (400000 test BIN range)
    card_pans = [luhn_complete(f"400000{rng.randint(100000000, 999999999)}") for _ in range(240)]

    n_poison = max(1, round(num_events * 0.01))
    n_dup = max(1, round(num_events * 0.05))
    n_late = max(1, round(num_events * 0.02))
    n_v2 = max(1, round(num_events * 0.02))
    n_ooo = max(1, round(num_events * 0.08))
    n_clean = num_events - (n_poison + n_dup + n_late + n_v2 + n_ooo)

    # Monotonic stream clock spanning [0, STREAM_SPAN_SEC]
    slot_offsets = [int((i * STREAM_SPAN_SEC) // num_events) for i in range(num_events)]

    # Pin exact T+01:30:00Z (5400s) and T+04:15:00Z (15300s) slots for deterministic S-10 temporal audit
    pre_pin_idx = min(range(num_events), key=lambda i: abs(slot_offsets[i] - 5400))
    post_pin_idx = min(range(num_events), key=lambda i: abs(slot_offsets[i] - 15300))
    slot_offsets[pre_pin_idx] = 5400
    slot_offsets[post_pin_idx] = 15300
    # Preserve monotonicity immediately around pinned indices
    for idx in range(1, num_events):
        if slot_offsets[idx] < slot_offsets[idx - 1]:
            slot_offsets[idx] = slot_offsets[idx - 1]

    v2_cutover_index = num_events // 2
    warmup_idx = max(12, math.ceil((660 * num_events) / STREAM_SPAN_SEC) + 2)
    pinned = {pre_pin_idx, post_pin_idx}

    labels = ["clean"] * num_events

    # Assign v2 slots in second half (i >= v2_cutover_index)
    second_half_candidates = [i for i in range(v2_cutover_index, num_events) if i not in pinned]
    v2_slots = set(rng.sample(second_half_candidates, n_v2))
    for i in v2_slots:
        labels[i] = "schema_v2"

    # Assign remaining chaos slots after warmup (so max_event_ts >= T + 660s for clean OOO & late offsets)
    remaining_candidates = [
        i for i in range(warmup_idx, num_events)
        if i not in pinned and i not in v2_slots
    ]
    sampled = rng.sample(remaining_candidates, n_ooo + n_late + n_poison + n_dup)
    ooo_slots = set(sampled[:n_ooo])
    late_slots = set(sampled[n_ooo : n_ooo + n_late])
    poison_slots = set(sampled[n_ooo + n_late : n_ooo + n_late + n_poison])
    dup_slots = set(sampled[n_ooo + n_late + n_poison :])

    for i in ooo_slots:
        labels[i] = "out_of_order"
    for i in late_slots:
        labels[i] = "late_straggler"
    for i in poison_slots:
        labels[i] = "poison_pill"
    for i in dup_slots:
        labels[i] = "duplicate_replay"

    events: list[dict[str, Any]] = []
    accepted_history: list[dict[str, Any]] = []
    max_seen_offset_sec = 0
    poison_counter = 0

    for i in range(num_events):
        label = labels[i]

        if label == "duplicate_replay":
            # Replay a recent accepted event (identical payment_id & payload)
            window_pool = accepted_history[-25:] if len(accepted_history) >= 25 else accepted_history
            source_ev = rng.choice(window_pool)
            events.append(dict(source_ev))
            continue

        payment_id = f"PAY-{i + 1:06d}"
        merchant_id = "M-001" if i in pinned else merchant_ids[i % len(merchant_ids)]
        if i not in pinned and rng.random() < 0.35:
            merchant_id = rng.choice(merchant_ids[:12])

        country = merchant_countries[merchant_id]
        corridor = rng.choice(COUNTRY_CORRIDORS[country])
        currency = CURRENCIES[(i + rng.randint(0, 5)) % len(CURRENCIES)]
        card_pan = rng.choice(card_pans)
        amount_minor = rng.randint(250, 250_000)
        status = "CLEARED" if (i in pinned or rng.random() < 0.78) else "AUTHORIZED"
        client_ip = f"10.{rng.randint(10, 240)}.{rng.randint(1, 254)}.{rng.randint(2, 253)}"

        if label in ("clean", "schema_v2"):
            ev_offset = slot_offsets[i]
            if ev_offset > max_seen_offset_sec:
                max_seen_offset_sec = ev_offset
        elif label == "out_of_order":
            # Strictly <120s behind max_event_ts AND >=65s so it lands in an earlier 1-min event-time bucket
            lateness_sec = rng.randint(65, 110)
            ev_offset = max(0, max_seen_offset_sec - lateness_sec)
        elif label == "late_straggler":
            # Strictly >120s behind watermark (= >240s behind max_event_ts)
            lateness_sec = rng.randint(260, 540)
            ev_offset = max(0, max_seen_offset_sec - lateness_sec)
        else:
            ev_offset = slot_offsets[i]

        event_ts = _format_utc(base_epoch + timedelta(seconds=ev_offset))
        record: dict[str, Any] = {
            "payment_id": payment_id,
            "event_ts": event_ts,
            "merchant_id": merchant_id,
            "card_pan": card_pan,
            "amount_minor": amount_minor,
            "currency": currency,
            "corridor": corridor,
            "status": status,
            "client_ip": client_ip,
        }

        if label == "schema_v2":
            record["sca_3ds_status"] = "CHALLENGE" if rng.random() < 0.35 else "FRICTIONLESS"
            record["device_risk_score"] = round(rng.uniform(0.02, 0.96), 4)

        if label == "poison_pill":
            poison_kind = poison_counter % 4
            poison_counter += 1
            if poison_kind == 0:
                record["amount_minor"] = 0  # violates amount_minor >= 1
            elif poison_kind == 1:
                record["merchant_id"] = ""  # violates non_empty identifier
            elif poison_kind == 2:
                record["status"] = "SETTLEMENT_ABORTED"  # violates enum[AUTHORIZED, CLEARED]
            else:
                record["card_pan"] = "400012"  # violates min_length=12

        events.append(record)
        if label in ("clean", "out_of_order", "schema_v2"):
            accepted_history.append(record)

    summary_counts = {
        "total": num_events,
        "clean": n_clean,
        "out_of_order": n_ooo,
        "late_straggler": n_late,
        "duplicate_replay": n_dup,
        "schema_v2": n_v2,
        "poison_pill": n_poison,
    }

    return SyntheticClearingDataset(
        events=events,
        event_labels=labels,
        merchants_changelog=merchants_changelog,
        fx_rates=[dict(r) for r in FX_RATES_TABLE],
        base_ts=_format_utc(base_epoch),
        midpoint_ts=_format_utc(base_epoch + timedelta(seconds=MIDPOINT_OFFSET_SEC)),
        v2_cutover_index=v2_cutover_index,
        pinned_pre_change_payment_id=events[pre_pin_idx]["payment_id"],
        pinned_post_change_payment_id=events[post_pin_idx]["payment_id"],
        summary_counts=summary_counts,
        ingest_offsets_sec=[int(slot) for slot in slot_offsets],
    )

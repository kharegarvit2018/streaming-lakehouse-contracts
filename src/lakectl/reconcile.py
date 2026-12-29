"""Bronze-to-Silver-to-Gold integer minor-unit conservation auditor (`cent_drift == 0`)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, field
from typing import Any

import duckdb
import pyarrow as pa

from lakectl.contracts import MAX_AMOUNT_MINOR, DLQRecord, SUPPORTED_CURRENCIES
from lakectl.watermark import (
    DuplicateConflictRecord,
    DuplicateReplayRecord,
    LateQuarantineRecord,
    OutlierQuarantineRecord,
)

SORTED_CURRENCIES: tuple[str, ...] = tuple(sorted(SUPPORTED_CURRENCIES))
DEFAULT_MAX_LATE_FRACTION = 0.05


@dataclass(frozen=True)
class CurrencyConservation:
    """Exact integer minor-unit ledger across Bronze, Silver, DLQ, and Gold for a single currency."""

    currency: str
    bronze_ingested_minor: int
    silver_dedup_minor: int
    bronze_duplicate_replay_minor: int
    dlq_late_minor: int
    dlq_contract_minor: int
    bronze_conservation_drift: int
    silver_settled_minor: int
    gold_fct_settled_minor: int
    settlement_drift: int
    cent_drift: int
    dlq_conflict_minor: int = 0
    dlq_outlier_minor: int = 0


@dataclass(frozen=True)
class ReconciliationReport:
    """Aggregate multi-currency financial conservation report."""

    by_currency: dict[str, CurrencyConservation]
    total_cent_drift: int
    duplicate_settlements: int
    passed: bool
    late_dlq_fraction: float = 0.0
    max_late_fraction: float = DEFAULT_MAX_LATE_FRACTION
    late_fraction_ok: bool = True
    unattributed_rows: int = 0
    unattributed_minor: int = 0
    fx_missing_rows: int = 0
    fx_missing_minor: int = 0
    events_total: int = 0
    events_accounted: int = 0
    count_balanced: bool = True
    out_of_contract_count: int = 0
    out_of_contract_minor: dict[str, int] = field(default_factory=dict)
    unparseable_amount_count: int = 0
    quarantine_dropped: int = 0
    quarantine_ok: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "by_currency": {ccy: asdict(row) for ccy, row in self.by_currency.items()},
            "total_cent_drift": self.total_cent_drift,
            "duplicate_settlements": self.duplicate_settlements,
            "late_dlq_fraction": self.late_dlq_fraction,
            "max_late_fraction": self.max_late_fraction,
            "late_fraction_ok": self.late_fraction_ok,
            "unattributed_rows": self.unattributed_rows,
            "unattributed_minor": self.unattributed_minor,
            "fx_missing_rows": self.fx_missing_rows,
            "fx_missing_minor": self.fx_missing_minor,
            "events_total": self.events_total,
            "events_accounted": self.events_accounted,
            "count_balanced": self.count_balanced,
            "out_of_contract_count": self.out_of_contract_count,
            "out_of_contract_minor": self.out_of_contract_minor,
            "unparseable_amount_count": self.unparseable_amount_count,
            "quarantine_dropped": self.quarantine_dropped,
            "quarantine_ok": self.quarantine_ok,
            "passed": self.passed,
        }


def _extract_minor_units_from_mappings(records: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    totals = {ccy: 0 for ccy in SORTED_CURRENCIES}
    for row in records:
        if not isinstance(row, Mapping):
            continue
        ccy = row.get("currency")
        amt = row.get("amount_minor")
        if (
            isinstance(ccy, str)
            and ccy in totals
            and isinstance(amt, int)
            and not isinstance(amt, bool)
            and 0 < amt <= MAX_AMOUNT_MINOR  # out-of-contract amounts are not money
        ):
            totals[ccy] += amt
    return totals


def reconcile_lakehouse(
    bronze_events: Iterable[Mapping[str, Any]],
    silver_table: pa.Table,
    duplicate_replays: Iterable[DuplicateReplayRecord],
    dlq_late: Iterable[LateQuarantineRecord],
    dlq_contract: Iterable[DLQRecord],
    gold_con: duckdb.DuckDBPyConnection,
    duplicate_conflicts: Iterable[DuplicateConflictRecord] = (),
    dlq_outliers: Iterable[OutlierQuarantineRecord] = (),
    max_late_fraction: float = DEFAULT_MAX_LATE_FRACTION,
    quarantine_dropped: int = 0,
) -> ReconciliationReport:
    """Verify exact integer minor-unit conservation across all 6 settlement currencies.

    Invariants enforced per currency:
      1. bronze_ingested_minor == silver_dedup_minor + replay + late + contract-DLQ + conflict + outlier buckets
      2. silver_settled_minor == gold_fct_settled_minor
      3. 0 duplicate payment_id rows in fct_clearing_settlements
    Plus a plausibility gate: the share of events routed to the late DLQ must stay <= `max_late_fraction`
    (a poisoned watermark conserves cents but strands legitimate events, so conservation alone is blind to it).
    Unattributed payments (no point-in-time merchant version) are conserved but reported as their own bucket.

    Conservation is also COUNT-based: every input event must land in exactly one bucket (Silver, replay, conflict,
    contract DLQ, late, outlier), otherwise `count_balanced` is False. Events whose amount or currency is outside
    the contract are counted separately (`out_of_contract_*`) because they carry no ledger amount. A truncated
    quarantine (`quarantine_dropped > 0`) fails the run.
    """
    bronze_list = list(bronze_events)
    bronze_minor = _extract_minor_units_from_mappings(bronze_list)
    late_list = list(dlq_late)
    replay_list = list(duplicate_replays)
    conflict_list = list(duplicate_conflicts)
    outlier_list = list(dlq_outliers)
    contract_list = list(dlq_contract)
    ooc_count, unparseable = 0, 0
    ooc_minor: dict[str, int] = {}
    for row in bronze_list:
        if not isinstance(row, Mapping):
            ooc_count += 1
            unparseable += 1
            continue
        ccy, amt = row.get("currency"), row.get("amount_minor")
        if isinstance(ccy, str) and ccy in SUPPORTED_CURRENCIES and isinstance(amt, int) and not isinstance(amt, bool) and 0 < amt <= MAX_AMOUNT_MINOR:
            continue
        ooc_count += 1
        if isinstance(amt, int) and not isinstance(amt, bool):
            key = ccy if isinstance(ccy, str) and len(ccy) <= 8 and ccy.isalnum() and ccy.isascii() else "UNKNOWN"
            ooc_minor[key] = ooc_minor.get(key, 0) + amt
        else:
            unparseable += 1
    accounted = silver_table.num_rows + len(replay_list) + len(conflict_list) + len(contract_list) + len(late_list) + len(outlier_list)

    silver_rows = silver_table.to_pylist()
    silver_dedup_minor = _extract_minor_units_from_mappings(silver_rows)
    silver_settled_minor = _extract_minor_units_from_mappings(
        row for row in silver_rows if row.get("status") == "CLEARED"
    )

    replay_minor = {ccy: 0 for ccy in SORTED_CURRENCIES}
    for rep in replay_list:
        if rep.currency in replay_minor and rep.amount_minor > 0:
            replay_minor[rep.currency] += rep.amount_minor

    late_minor = {ccy: 0 for ccy in SORTED_CURRENCIES}
    for late in late_list:
        if late.currency in late_minor and late.amount_minor > 0:
            late_minor[late.currency] += late.amount_minor

    conflict_minor = {ccy: 0 for ccy in SORTED_CURRENCIES}
    for conflict in conflict_list:
        if conflict.currency in conflict_minor and conflict.amount_minor > 0:
            conflict_minor[conflict.currency] += conflict.amount_minor

    outlier_minor = {ccy: 0 for ccy in SORTED_CURRENCIES}
    for outlier in outlier_list:
        if outlier.currency in outlier_minor and outlier.amount_minor > 0:
            outlier_minor[outlier.currency] += outlier.amount_minor

    contract_minor = _extract_minor_units_from_mappings(rec.raw_payload for rec in contract_list)

    gold_settled_minor = {ccy: 0 for ccy in SORTED_CURRENCIES}
    gold_rows = gold_con.execute(
        "SELECT currency, COALESCE(SUM(amount_minor), 0) FROM fct_clearing_settlements GROUP BY currency"
    ).fetchall()
    for ccy, total in gold_rows:
        if ccy in gold_settled_minor:
            gold_settled_minor[str(ccy)] = int(total)

    total_rows, distinct_pids = gold_con.execute(
        "SELECT COUNT(*), COUNT(DISTINCT payment_id) FROM fct_clearing_settlements"
    ).fetchone()
    dup_settlements = int(total_rows) - int(distinct_pids)
    unattr_rows, unattr_minor = gold_con.execute(
        "SELECT COUNT(*), COALESCE(SUM(amount_minor), 0) FROM int_payments_pit_enriched "
        "WHERE attribution_status = 'UNATTRIBUTED'"
    ).fetchone()
    fx_rows, fx_minor = gold_con.execute(
        "SELECT COUNT(*), COALESCE(SUM(amount_minor), 0) FROM int_payments_pit_enriched WHERE fx_missing"
    ).fetchone()
    late_fraction = len(late_list) / len(bronze_list) if bronze_list else 0.0
    late_ok = late_fraction <= max_late_fraction

    by_currency: dict[str, CurrencyConservation] = {}
    total_drift = 0

    for ccy in SORTED_CURRENCIES:
        b_ing = bronze_minor[ccy]
        s_ded = silver_dedup_minor[ccy]
        b_rep = replay_minor[ccy]
        d_lat = late_minor[ccy]
        d_con = contract_minor[ccy]
        d_cfl = conflict_minor[ccy]
        d_out = outlier_minor[ccy]

        bronze_drift = b_ing - (s_ded + b_rep + d_lat + d_con + d_cfl + d_out)
        s_set = silver_settled_minor[ccy]
        g_set = gold_settled_minor[ccy]
        settle_drift = s_set - g_set
        ccy_drift = abs(bronze_drift) + abs(settle_drift)
        total_drift += ccy_drift

        by_currency[ccy] = CurrencyConservation(
            currency=ccy,
            bronze_ingested_minor=b_ing,
            silver_dedup_minor=s_ded,
            bronze_duplicate_replay_minor=b_rep,
            dlq_late_minor=d_lat,
            dlq_contract_minor=d_con,
            bronze_conservation_drift=bronze_drift,
            silver_settled_minor=s_set,
            gold_fct_settled_minor=g_set,
            settlement_drift=settle_drift,
            cent_drift=ccy_drift,
            dlq_conflict_minor=d_cfl,
            dlq_outlier_minor=d_out,
        )

    return ReconciliationReport(
        by_currency=by_currency,
        total_cent_drift=total_drift,
        duplicate_settlements=dup_settlements,
        passed=(
            total_drift == 0 and dup_settlements == 0 and late_ok and accounted == len(bronze_list) and quarantine_dropped == 0
        ),
        late_dlq_fraction=late_fraction,
        max_late_fraction=max_late_fraction,
        late_fraction_ok=late_ok,
        unattributed_rows=int(unattr_rows),
        unattributed_minor=int(unattr_minor),
        fx_missing_rows=int(fx_rows),
        fx_missing_minor=int(fx_minor),
        events_total=len(bronze_list),
        events_accounted=accounted,
        count_balanced=accounted == len(bronze_list),
        out_of_contract_count=ooc_count,
        out_of_contract_minor=ooc_minor,
        unparseable_amount_count=unparseable,
        quarantine_dropped=quarantine_dropped,
        quarantine_ok=quarantine_dropped == 0,
    )

"""Bronze-to-Silver-to-Gold integer minor-unit conservation auditor (`cent_drift == 0`)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass
from typing import Any

import duckdb
import pyarrow as pa

from lakectl.contracts import DLQRecord, SUPPORTED_CURRENCIES
from lakectl.watermark import DuplicateReplayRecord, LateQuarantineRecord

SORTED_CURRENCIES: tuple[str, ...] = tuple(sorted(SUPPORTED_CURRENCIES))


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


@dataclass(frozen=True)
class ReconciliationReport:
    """Aggregate multi-currency financial conservation report."""

    by_currency: dict[str, CurrencyConservation]
    total_cent_drift: int
    duplicate_settlements: int
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "by_currency": {ccy: asdict(row) for ccy, row in self.by_currency.items()},
            "total_cent_drift": self.total_cent_drift,
            "duplicate_settlements": self.duplicate_settlements,
            "passed": self.passed,
        }


def _extract_minor_units_from_mappings(records: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    totals = {ccy: 0 for ccy in SORTED_CURRENCIES}
    for row in records:
        ccy = row.get("currency")
        amt = row.get("amount_minor")
        if (
            isinstance(ccy, str)
            and ccy in totals
            and isinstance(amt, int)
            and not isinstance(amt, bool)
            and amt > 0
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
) -> ReconciliationReport:
    """Verify exact integer minor-unit conservation across all 6 settlement currencies.

    Invariants enforced per currency:
      1. bronze_ingested_minor == silver_dedup_minor + bronze_duplicate_replay_minor + dlq_late_minor + dlq_contract_minor
      2. silver_settled_minor == gold_fct_settled_minor
      3. 0 duplicate payment_id rows in fct_clearing_settlements
    """
    bronze_minor = _extract_minor_units_from_mappings(bronze_events)

    silver_rows = silver_table.to_pylist()
    silver_dedup_minor = _extract_minor_units_from_mappings(silver_rows)
    silver_settled_minor = _extract_minor_units_from_mappings(
        row for row in silver_rows if row.get("status") == "CLEARED"
    )

    replay_minor = {ccy: 0 for ccy in SORTED_CURRENCIES}
    for rep in duplicate_replays:
        if rep.currency in replay_minor and rep.amount_minor > 0:
            replay_minor[rep.currency] += rep.amount_minor

    late_minor = {ccy: 0 for ccy in SORTED_CURRENCIES}
    for late in dlq_late:
        if late.currency in late_minor and late.amount_minor > 0:
            late_minor[late.currency] += late.amount_minor

    contract_minor = _extract_minor_units_from_mappings(rec.raw_payload for rec in dlq_contract)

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

    by_currency: dict[str, CurrencyConservation] = {}
    total_drift = 0

    for ccy in SORTED_CURRENCIES:
        b_ing = bronze_minor[ccy]
        s_ded = silver_dedup_minor[ccy]
        b_rep = replay_minor[ccy]
        d_lat = late_minor[ccy]
        d_con = contract_minor[ccy]

        bronze_drift = b_ing - (s_ded + b_rep + d_lat + d_con)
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
        )

    return ReconciliationReport(
        by_currency=by_currency,
        total_cent_drift=total_drift,
        duplicate_settlements=dup_settlements,
        passed=(total_drift == 0 and dup_settlements == 0),
    )

"""Command-line interface (`lakectl`) for the AegisPay Global Clearing streaming lakehouse.

PAN tokenization key: set `LAKECTL_PAN_KEY` (>= 16 chars). Without it a per-run random demo key is used and the
output is marked `pan_key=ephemeral-demo`. `--warehouse` defaults to `$LAKEHOUSE_DATA_DIR`.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path

import duckdb
import pyarrow.compute as pc

from lakectl.evals import (
    WarehouseConsistencyError,
    WarehouseRunMismatchError,
    execute_lakehouse_pipeline,
    run_golden_eval_suite,
)
from lakectl.iceberg_store import (
    CommitConflictError,
    IcebergTable,
    IntegrityError,
    InvalidTableNameError,
    RollbackDetectedError,
)
from lakectl.marts import CANONICAL_MART_MODELS, TARGET_DIALECTS, InvalidInputError, transpile_models
from lakectl.pii import PAN_KEY_ENV, InvalidKeyError


WAREHOUSE_ENV = "LAKEHOUSE_DATA_DIR"
WAREHOUSE_COMMANDS = frozenset({"run", "compact", "time-travel", "inspect"})


def _warehouse_arg(parser: argparse.ArgumentParser, help_text: str) -> None:
    parser.add_argument(
        "--warehouse",
        default=os.environ.get(WAREHOUSE_ENV),
        help=f"{help_text} (default: ${WAREHOUSE_ENV})",
    )
    parser.add_argument(
        "--accept-rollback",
        action="store_true",
        help="Proceed even if a committed metadata file is missing or corrupt (the table loses its newest commit)",
    )


def _warn_recovery(notes: Sequence[str]) -> None:
    for note in notes:
        print(f"lakectl: WARNING: {note}", file=sys.stderr)


def _expand_dialects(dialects: Sequence[str]) -> list[str]:
    """Expand `all` to every target dialect and reject anything sqlglot should not be asked to write."""
    expanded: list[str] = []
    for raw in dialects:
        name = raw.strip().lower()
        for dialect in TARGET_DIALECTS if name == "all" else (name,):
            if dialect not in TARGET_DIALECTS:
                raise ValueError(f"Unknown dialect '{raw}'. Available: all, {', '.join(TARGET_DIALECTS)}")
            if dialect not in expanded:
                expanded.append(dialect)
    return expanded


EXIT_OPERATIONAL_ERROR = 2
KEY_HINT = f"set {PAN_KEY_ENV} to a fixed value (>=16 chars) to resume or re-run, or use a fresh --warehouse"

# Expected operational failures: (message override or None to use str(exc), hint). Anything else is a bug and surfaces.
OPERATIONAL_ERRORS: dict[type[Exception], tuple[str | None, str]] = {
    WarehouseRunMismatchError: (
        "warehouse holds a different run (other dataset/seed/batches or a changed PAN key)",
        KEY_HINT,
    ),
    InvalidKeyError: (None, f"set {PAN_KEY_ENV} to a secret of at least 16 characters, or unset it for a demo key"),
    InvalidTableNameError: (None, "use letters, digits and underscore, starting with a letter (max 63 characters)"),
    CommitConflictError: (None, "another writer committed a newer version; re-run the command (interrupted commits are recovered automatically)"),
    RollbackDetectedError: (
        None,
        "a committed metadata file is missing or corrupt, so the table would silently lose its newest commit; "
        "restore it, or pass --accept-rollback to accept the loss",
    ),
    InvalidInputError: (None, "fix the reference data (merchant changes / FX rates) and re-run"),
    IntegrityError: (None, "table metadata or data files were modified or are corrupt; restore them or use a fresh --warehouse"),
    WarehouseConsistencyError: (None, "the warehouse was modified or is corrupt; use a fresh --warehouse"),
}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="lakectl",
        description="AegisPay Global Clearing: contract-gated streaming lakehouse control plane.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # 1. run
    p_run = sub.add_parser("run", help="Run Bronze -> Silver (Iceberg-style) -> Gold (DuckDB) pipeline")
    _warehouse_arg(p_run, "Target lakehouse directory path")
    p_run.add_argument("--events", type=int, default=5000, help="Number of synthetic events (default: 5000)")
    p_run.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed (default: 42)")
    p_run.add_argument("--batches", type=int, default=6, help="Micro-batch count (default: 6)")

    # 2. compact
    p_compact = sub.add_parser("compact", help="Compact small Iceberg-style Parquet files into target files")
    _warehouse_arg(p_compact, "Existing lakehouse directory path")
    p_compact.add_argument("--table", default="silver_payments", help="Iceberg table name")
    p_compact.add_argument("--target-files", type=int, default=1, help="Compacted Parquet file target")

    # 3. time-travel
    p_tt = sub.add_parser("time-travel", help="Inspect snapshots or query Iceberg table AS OF snapshot_id")
    _warehouse_arg(p_tt, "Existing lakehouse directory path")
    p_tt.add_argument("--table", default="silver_payments", help="Iceberg table name")
    p_tt.add_argument("--snapshot-id", type=int, default=None, help="Historical snapshot ID to query")

    # 4. transpile
    p_tr = sub.add_parser("transpile", help="Transpile Kimball SCD2 & mart SQL across cloud warehouses")
    p_tr.add_argument(
        "--dialects",
        "--dialect",
        nargs="+",
        default=list(TARGET_DIALECTS),
        help="Target sqlglot dialects, or 'all' (default: snowflake databricks bigquery)",
    )
    p_tr.add_argument("--model", default=None, help="Optional single model name filter")
    p_tr.add_argument("--output-dir", default=None, help="Optional directory to write transpiled .sql files")

    # 5. eval
    p_eval = sub.add_parser("eval", help="Execute the 14-scenario Golden Chaos Suite")
    p_eval.add_argument("--events", type=int, default=5000, help="Number of synthetic events (default: 5000)")
    p_eval.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed (default: 42)")
    p_eval.add_argument("--warehouse", default=None, help="Optional persistent warehouse directory")
    p_eval.add_argument("--accept-rollback", action="store_true", help="Proceed after a silent-rollback detection")
    p_eval.add_argument("--json", action="store_true", help="Emit full JSON evaluation report")

    # 6. inspect
    p_insp = sub.add_parser("inspect", help="Inspect Iceberg-style metadata, Gold marts, and SLA telemetry")
    _warehouse_arg(p_insp, "Existing lakehouse directory path")

    return parser


def _cmd_run(args: argparse.Namespace) -> int:
    art = execute_lakehouse_pipeline(
        warehouse_dir=args.warehouse,
        num_events=args.events,
        seed=args.seed,
        num_batches=args.batches,
        accept_rollback=args.accept_rollback,
    )
    _warn_recovery(art.recovery_notes)
    print(
        f"run complete | bronze={art.telemetry.bronze_events_total} | "
        f"silver={art.telemetry.silver_accepted_total} | "
        f"dlq_contract={art.telemetry.dlq_contract_quarantined} | "
        f"dlq_late={art.telemetry.dlq_late_quarantined} | "
        f"replays_suppressed={art.telemetry.duplicate_replays_suppressed} | "
        f"conflicts={art.telemetry.duplicate_conflicts} | "
        f"out_of_contract={art.reconciliation.out_of_contract_count} | "
        f"unaccounted={art.reconciliation.events_total - art.reconciliation.events_accounted} | "
        f"quarantine_dropped={art.reconciliation.quarantine_dropped} | "
        f"cent_drift={art.reconciliation.total_cent_drift} | "
        f"pan_key={art.pan_key_source}"
    )
    return 0 if art.reconciliation.passed else 1


def _open_table(args: argparse.Namespace, name: str) -> IcebergTable:
    table = IcebergTable(args.warehouse, table_name=name, accept_rollback=args.accept_rollback)
    _warn_recovery(table.recovery_notes)
    return table


def _cmd_compact(args: argparse.Namespace) -> int:
    table = _open_table(args, args.table)
    stats = table.compact_small_files(target_files=args.target_files)
    print(
        f"compact complete | table={args.table} | "
        f"files {stats['files_before']}->{stats['files_after']} | "
        f"rows={stats['rows_preserved']} | "
        f"minor_units={stats['minor_units_preserved']} | "
        f"snapshot={stats['new_snapshot_id']}"
    )
    return 0


def _cmd_time_travel(args: argparse.Namespace) -> int:
    table = _open_table(args, args.table)
    if args.snapshot_id is None:
        for snap in table.snapshots:
            print(
                f"snapshot_id={snap['snapshot-id']} | "
                f"schema_id={snap['schema-id']} | "
                f"op={snap['summary']['operation']} | "
                f"records={snap['summary']['total-records']} | "
                f"files={snap['summary']['total-data-files']}"
            )
        return 0

    tbl = table.read_snapshot(snapshot_id=args.snapshot_id)
    minor_total = int(pc.sum(tbl["amount_minor"]).as_py() or 0) if tbl.num_rows > 0 else 0
    print(
        f"time-travel AS OF {args.snapshot_id} | "
        f"rows={tbl.num_rows} | "
        f"columns={','.join(tbl.column_names)} | "
        f"minor_units={minor_total}"
    )
    return 0


def _cmd_transpile(args: argparse.Namespace) -> int:
    selected_models = CANONICAL_MART_MODELS
    if args.model is not None:
        if args.model not in CANONICAL_MART_MODELS:
            raise ValueError(f"Unknown model '{args.model}'. Available: {sorted(CANONICAL_MART_MODELS)}")
        selected_models = {args.model: CANONICAL_MART_MODELS[args.model]}

    results = transpile_models(dialects=_expand_dialects(args.dialects), models=selected_models)
    out_root = Path(args.output_dir) if args.output_dir else None

    for dialect, model_map in results.items():
        for model_name, res in model_map.items():
            if out_root is not None:
                target_file = out_root / dialect / f"{model_name}.sql"
                target_file.parent.mkdir(parents=True, exist_ok=True)
                target_file.write_text(res.sql + "\n", encoding="utf-8")
            print(
                f"transpiled | dialect={dialect} | model={model_name} | "
                f"ast={res.ast_node_type} | valid={res.ast_valid}"
            )
    return 0


def _cmd_eval(args: argparse.Namespace) -> int:
    report = run_golden_eval_suite(
        num_events=args.events,
        seed=args.seed,
        warehouse_dir=args.warehouse,
        accept_rollback=args.accept_rollback,
    )
    if args.json:
        print(json.dumps(report.to_dict(), indent=2))
    else:
        for sc in report.scenarios:
            verdict = "PASS" if sc.passed else "FAIL"
            print(f"[{verdict}] {sc.scenario_id}: {sc.title} ({sc.detail})")
    print(report.banner)
    return 0 if report.passed else 1


def _cmd_inspect(args: argparse.Namespace) -> int:
    wh = Path(args.warehouse)
    table = _open_table(args, "silver_payments")
    db_path = wh / "gold_marts.duckdb"
    metrics_path = wh / "telemetry" / "metrics.json"

    mart_counts: dict[str, int] = {}
    if db_path.exists():
        con = duckdb.connect(str(db_path), read_only=True)
        try:
            for model_name in CANONICAL_MART_MODELS:
                cnt = int(con.execute(f"SELECT COUNT(*) FROM {model_name}").fetchone()[0])
                mart_counts[model_name] = cnt
        finally:
            con.close()

    sla_healthy = None
    if metrics_path.exists():
        metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
        sla_healthy = metrics.get("sla_healthy")

    summary = {
        "warehouse": str(wh),
        "iceberg_format_version": table.metadata["format-version"],
        "metadata_version": table.metadata_version,
        "current_schema_id": table.metadata["current-schema-id"],
        "snapshot_count": len(table.snapshots),
        "active_parquet_files": len(table.active_data_files()),
        "mart_counts": mart_counts,
        "sla_healthy": sla_healthy,
    }
    print(json.dumps(summary, indent=2))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for `lakectl`."""
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.command in WAREHOUSE_COMMANDS and args.warehouse is None:
        parser.error(f"--warehouse is required (or set {WAREHOUSE_ENV})")

    dispatch = {
        "run": _cmd_run,
        "compact": _cmd_compact,
        "time-travel": _cmd_time_travel,
        "transpile": _cmd_transpile,
        "eval": _cmd_eval,
        "inspect": _cmd_inspect,
    }
    try:
        return dispatch[args.command](args)
    except tuple(OPERATIONAL_ERRORS) as exc:
        message, hint = OPERATIONAL_ERRORS[next(t for t in OPERATIONAL_ERRORS if isinstance(exc, t))]
        print(f"lakectl: error: {message or exc}", file=sys.stderr)
        print(f"hint: {hint}", file=sys.stderr)
        return EXIT_OPERATIONAL_ERROR

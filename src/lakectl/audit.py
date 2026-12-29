"""Warehouse-wide PAN audit (S-07). HEURISTIC: it raises the cost of hiding a PAN, it cannot prove none exists.

The structural defence is upstream (strict identifier formats, allow-list redaction); this scan is the backstop. It
covers file and directory NAMES, the decoded values of Parquet files (compression would hide a PAN from a byte scan),
JSON/JSONL structurally (string values, plus numbers in JSONL) and as raw text, DuckDB catalog names and text values,
and raw bytes (strict mode) of everything. Each string is checked on its digit projection (NFKC-normalised, all
separators/letters removed, Unicode digits mapped, base64/hex decodings tried, Luhn windows of 13-19 digits). Files it
cannot inspect (compressed archives, unreadable files) are reported as UNSCANNABLE and fail S-07 rather than being
skipped. System identifiers (tokens, digests, UUIDs, timestamps, known file names and path values) are exempt.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from lakectl.pii import find_pans

_PATH_KEYS = frozenset({"location", "manifest-list", "metadata-file", "file_path"})
_SYSTEM_KEYS = frozenset(
    {"table-uuid", "manifest-sha256", "previous-metadata-sha256", "sha256", "lakectl.run", "lakectl.batch", "lakectl.offsets"}
)
_JSON_PATH_VALUE = re.compile(r'"(?:location|manifest-list|metadata-file|file_path)"\s*:\s*"(?:[^"\\]|\\.)*"')
_JSON_SYSTEM_VALUE = re.compile(
    r'"(?:table-uuid|manifest-sha256|previous-metadata-sha256|sha256|lakectl\.run|lakectl\.batch|lakectl\.offsets)"\s*:\s*"(?:[^"\\]|\\.)*"'
)
_JSON_NUMBER = re.compile(r"(?<=[:\[,\s])-?\d[\d.eE+-]*(?=[,\s\]}])")
_SYSTEM_NAME = re.compile(
    r"^(?:(?:part|merge|compact-\d{3})-\d{5}-[0-9a-f]{8}\.parquet|snap-s\d{5}-[0-9a-f]{8}-manifest\.json|"
    r"v\d+\.metadata\.json(?:\.aborted-\d+)?|\.?v\d+\.metadata\.json\.tmp-[0-9a-f]{8}|version-hint\.text|"
    r"\.version-hint\.tmp-[0-9a-f]{8}|gold_marts\.duckdb(?:\.wal)?|run_manifest\.json|metrics\.json|"
    r"(?:contract|late|conflict|outlier)_dlq\.jsonl)$"
)
_COMPRESSED_MAGIC = (b"\x1f\x8b", b"PK\x03\x04", b"BZh", b"\xfd7zXZ\x00", b"(\xb5/\xfd", b"7z\xbc\xaf\x27\x1c")
_COMPRESSED_SUFFIXES = frozenset({".gz", ".zip", ".bz2", ".xz", ".zst", ".7z", ".tgz"})
_MAX_DUCKDB_VALUES = 200_000


@dataclass
class AuditReport:
    """Result of a warehouse scan: PAN-like hits plus files that could not be inspected (both fail S-07)."""

    hits: list[str] = field(default_factory=list)
    unscannable: list[str] = field(default_factory=list)
    files_scanned: int = 0


def _clean(node: Any, skip: frozenset[str]) -> Any:
    if isinstance(node, dict):
        return {k: ("" if k in skip else _clean(v, skip)) for k, v in node.items()}
    if isinstance(node, list):
        return [_clean(v, skip) for v in node]
    return node


def _scan_json(path: Path, data: bytes) -> list[str]:
    text = data.decode("utf-8", "replace")
    is_lines = path.suffix == ".jsonl"
    hits: list[str] = []
    try:
        docs = [json.loads(line) for line in text.splitlines() if line.strip()] if is_lines else [json.loads(text)]
        hits += find_pans(_clean(docs, _PATH_KEYS | _SYSTEM_KEYS), numbers=is_lines, allow_system_ids=True)
    except ValueError:
        hits += find_pans(text, allow_system_ids=True)
    raw_view = _JSON_NUMBER.sub("0", _JSON_SYSTEM_VALUE.sub('""', _JSON_PATH_VALUE.sub('""', text)))
    return hits + find_pans(raw_view, allow_system_ids=True, projection=False)


def _scan_parquet(data: bytes) -> list[str]:
    hits: list[str] = []
    table = pq.read_table(pa.BufferReader(data))
    for name in table.column_names:
        hits += find_pans(name, allow_system_ids=True)
    for column in table.columns:
        if pa.types.is_string(column.type) or pa.types.is_large_string(column.type):
            hits += find_pans(column.to_pylist(), numbers=False, allow_system_ids=True)
    return hits


def _scan_duckdb(path: Path) -> list[str]:
    hits: list[str] = []
    con = duckdb.connect(str(path), read_only=True)
    try:
        catalog = con.execute(
            "SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns"
        ).fetchall()
        hits += find_pans(catalog, numbers=False, allow_system_ids=True)
        for schema, table, column, dtype in catalog:
            if str(dtype).upper().startswith(("VARCHAR", "TEXT", "STRING")):
                rows = con.execute(
                    f'SELECT DISTINCT "{column}" FROM "{schema}"."{table}" LIMIT {_MAX_DUCKDB_VALUES}'
                ).fetchall()
                hits += find_pans(rows, numbers=False, allow_system_ids=True)
    finally:
        con.close()
    return hits


def scan_file_for_pan(path: str | Path) -> list[str]:
    """Return PAN-like digit strings found in one persisted file (decoded values and raw bytes). May raise."""
    target = Path(path)
    data = target.read_bytes()
    if target.suffix in (".json", ".jsonl"):
        return _scan_json(target, data)
    hits: list[str] = []
    if target.suffix == ".parquet":
        hits += _scan_parquet(data)
    elif target.suffix == ".duckdb":
        hits += _scan_duckdb(target)
    return hits + find_pans(data.decode("latin-1"), numbers=False, allow_system_ids=True, strict=True)


def _is_unscannable(path: Path) -> bool:
    if path.suffix in _COMPRESSED_SUFFIXES:
        return True
    if path.suffix in (".parquet", ".duckdb"):
        return False
    with open(path, "rb") as fh:
        head = fh.read(8)
    return head.startswith(_COMPRESSED_MAGIC)


def scan_warehouse(warehouse: str | Path) -> AuditReport:
    """Scan every file and directory name and every file's content under `warehouse`."""
    root = Path(warehouse)
    report = AuditReport()
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root)
        if not _SYSTEM_NAME.match(path.name):  # file AND directory names can carry a PAN
            report.hits += find_pans(path.name, allow_system_ids=True)
        if not path.is_file():
            continue
        try:
            if _is_unscannable(path):
                report.unscannable.append(rel.as_posix())
                continue
            report.hits += scan_file_for_pan(path)
            report.files_scanned += 1
        except Exception:  # noqa: BLE001 - an unreadable file is a failed audit, never a silent skip
            report.unscannable.append(rel.as_posix())
    return report


def scan_warehouse_for_pan(warehouse: str | Path) -> list[str]:
    """Hits only (empty list == clean); unscannable files are reported as `UNSCANNABLE:<path>` entries."""
    report = scan_warehouse(warehouse)
    return report.hits + [f"UNSCANNABLE:{name}" for name in report.unscannable]

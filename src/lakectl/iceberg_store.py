"""Iceberg-style table store (v2-shaped metadata) over PyArrow Parquet: snapshots, time-travel, compaction.

Commits are atomic (temp file + hard-link create = compare-and-swap), metadata files are hash-chained, and every
manifest and data file carries a SHA-256 verified on read. There is no signing: an attacker who can rewrite the
whole warehouse consistently (data, manifests and the whole metadata chain) is not stopped.
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
import re
import time
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

TABLE_NAME_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,62}$")
WINDOWS_RESERVED_NAMES = frozenset({"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))})
_METADATA_FILE = re.compile(r"^v(\d+)\.metadata\.json$")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class CommitConflictError(RuntimeError):
    """Another writer committed a newer metadata version; reload the table and retry."""


class IntegrityError(RuntimeError):
    """Persisted table state no longer matches the checksums recorded for it."""


class ManifestIntegrityError(IntegrityError):
    """A manifest file no longer matches the checksum recorded in the snapshot that references it."""


class DataFileIntegrityError(IntegrityError):
    """A Parquet data file no longer matches the SHA-256 recorded in its manifest."""


class MetadataIntegrityError(IntegrityError):
    """The hash chain of metadata files is broken (a past version was modified or removed)."""


class RollbackDetectedError(IntegrityError):
    """The version hint records a newer commit than any valid metadata file: the table would silently roll back."""


class InvalidTableNameError(ValueError):
    """Table name is outside the allow-list or would resolve outside the warehouse."""


def _new_table_uuid() -> str:
    """UUID4 whose last group always contains a hex letter (keeps it from looking like a 12-digit number)."""
    while True:
        candidate = str(uuid.uuid4())
        if not candidate.rsplit("-", 1)[1].isdigit():
            return candidate


def validate_table_name(name: str) -> str:
    """Allow-list table names (letters, digits, underscore; no separators) so they cannot escape the warehouse."""
    reserved = isinstance(name, str) and name.split(".")[0].upper() in WINDOWS_RESERVED_NAMES
    if not isinstance(name, str) or not TABLE_NAME_PATTERN.fullmatch(name) or reserved:
        raise InvalidTableNameError(f"invalid table name {name!r}: use 1-63 chars of [A-Za-z0-9_] starting with a letter, not a reserved device name")
    return name


ICEBERG_TYPE_TO_ARROW: dict[str, pa.DataType] = {
    "string": pa.string(),
    "long": pa.int64(),
    "int": pa.int32(),
    "double": pa.float64(),
    "boolean": pa.bool_(),
}

SILVER_SCHEMA_V1: dict[str, Any] = {
    "type": "struct",
    "schema-id": 0,
    "fields": [
        {"id": 1, "name": "payment_id", "required": True, "type": "string"},
        {"id": 2, "name": "event_ts", "required": True, "type": "string"},
        {"id": 3, "name": "merchant_id", "required": True, "type": "string"},
        {"id": 4, "name": "card_token", "required": True, "type": "string"},
        {"id": 5, "name": "amount_minor", "required": True, "type": "long"},
        {"id": 6, "name": "currency", "required": True, "type": "string"},
        {"id": 7, "name": "corridor", "required": True, "type": "string"},
        {"id": 8, "name": "status", "required": True, "type": "string"},
        {"id": 9, "name": "client_ip_subnet", "required": False, "type": "string"},
    ],
}

SILVER_V2_EXTRA_FIELDS: tuple[dict[str, Any], ...] = (
    {"id": 10, "name": "sca_3ds_status", "required": False, "type": "string"},
    {"id": 11, "name": "device_risk_score", "required": False, "type": "double"},
)


def _iceberg_schema_to_arrow(iceberg_schema: Mapping[str, Any]) -> pa.Schema:
    arrow_fields: list[pa.Field] = []
    for col in iceberg_schema["fields"]:
        dtype = ICEBERG_TYPE_TO_ARROW[col["type"]]
        nullable = not bool(col.get("required", False))
        arrow_fields.append(pa.field(col["name"], dtype, nullable=nullable))
    return pa.schema(arrow_fields)


def _records_to_arrow_table(
    records: Sequence[Mapping[str, Any]],
    arrow_schema: pa.Schema,
) -> pa.Table:
    columns: dict[str, pa.Array] = {}
    for field in arrow_schema:
        values = [row.get(field.name) for row in records]
        columns[field.name] = pa.array(values, type=field.type)
    return pa.table(columns, schema=arrow_schema)


def _align_table_to_schema(table: pa.Table, target_schema: pa.Schema) -> pa.Table:
    """Align a Parquet table (e.g., written under schema v1) to `target_schema` (e.g., schema v2) with zero rewrite."""
    existing_names = set(table.column_names)
    arrays: list[pa.Array | pa.ChunkedArray] = []
    for field in target_schema:
        if field.name in existing_names:
            col = table[field.name]
            if col.type != field.type:
                col = pc.cast(col, field.type)
            arrays.append(col)
        else:
            arrays.append(pa.nulls(table.num_rows, type=field.type))
    return pa.Table.from_arrays(arrays, schema=target_schema)


def _compute_file_stats(table: pa.Table, iceberg_schema: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    null_counts: dict[str, int] = {}
    lower_bounds: dict[str, Any] = {}
    upper_bounds: dict[str, Any] = {}

    for col_spec in iceberg_schema["fields"]:
        col_id = str(col_spec["id"])
        col_name = col_spec["name"]
        arr = table[col_name]
        null_counts[col_id] = arr.null_count
        if table.num_rows > arr.null_count:
            min_max = pc.min_max(arr).as_py()
            lower_bounds[col_id] = min_max["min"]
            upper_bounds[col_id] = min_max["max"]
    return {
        "null_value_counts": null_counts,
        "lower_bounds": lower_bounds,
        "upper_bounds": upper_bounds,
    }


class IcebergTable:
    """Iceberg-style table backed by Parquet data files and versioned, hash-chained JSON metadata/manifests."""

    def __init__(
        self,
        warehouse_dir: str | Path,
        table_name: str = "silver_payments",
        initial_schema: Mapping[str, Any] | None = None,
        accept_rollback: bool = False,
    ) -> None:
        self.warehouse_dir = Path(warehouse_dir)
        self.table_name = validate_table_name(table_name)
        self.table_dir = self.warehouse_dir / table_name
        if not self.table_dir.resolve().is_relative_to(self.warehouse_dir.resolve()):  # pragma: no cover - defense in depth
            raise InvalidTableNameError(f"invalid table name {table_name!r}: resolves outside the warehouse")
        self.data_dir = self.table_dir / "data"
        self.metadata_dir = self.table_dir / "metadata"
        self.version_hint_path = self.metadata_dir / "version-hint.text"

        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.metadata_dir.mkdir(parents=True, exist_ok=True)

        self.recovery_notes: list[str] = []
        self.accept_rollback = accept_rollback
        self.rolled_back = False
        versions = self._versions_on_disk()
        if versions:
            self._load_head(versions)
            self._repair_hint()
        else:
            schema_0 = dict(initial_schema) if initial_schema is not None else json.loads(json.dumps(SILVER_SCHEMA_V1))
            max_col_id = max(col["id"] for col in schema_0["fields"])
            now_ms = self._next_timestamp_ms(0)
            self._version = 0
            self._head_sha: str | None = None
            self._metadata: dict[str, Any] = {
                "format-version": 2,
                "table-uuid": _new_table_uuid(),
                "location": str(self.table_dir),
                "last-sequence-number": 0,
                "last-updated-ms": now_ms,
                "last-column-id": max_col_id,
                "current-schema-id": int(schema_0["schema-id"]),
                "schemas": [schema_0],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
                "properties": {
                    "write.format.default": "parquet",
                    "write.parquet.compression-codec": "zstd",
                },
                "current-snapshot-id": None,
                "snapshots": [],
                "snapshot-log": [],
                "metadata-log": [],
            }
            self._commit_metadata(copy.deepcopy(self._metadata), first=True)

    def _versions_on_disk(self) -> list[int]:
        found = [int(m.group(1)) for f in self.metadata_dir.iterdir() if (m := _METADATA_FILE.match(f.name))]
        return sorted(found)

    def _move_aside(self, path: Path) -> None:
        aside = path.with_name(f"{path.name}.aborted-{int(time.time() * 1000)}")
        path.rename(aside)
        self.recovery_notes.append(f"moved aborted/truncated commit file {path.name} aside as {aside.name}")

    @staticmethod
    def _parse_metadata(raw: bytes) -> dict[str, Any] | None:
        try:
            doc = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return None
        return doc if isinstance(doc, dict) and "snapshots" in doc and "schemas" in doc else None

    def _hinted_version(self) -> int | None:
        try:
            return int(self.version_hint_path.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return None

    def _load_head(self, versions: list[int]) -> None:
        """Pick the highest VALID metadata file and verify the hash chain.

        An unparsable head newer than the recorded version hint is an aborted (never committed) commit and is moved
        aside. If the hint records a version newer than any valid file (a committed file was corrupted or deleted)
        the table would silently roll back: that raises `RollbackDetectedError` unless `accept_rollback`.
        """
        invalid_heads: list[int] = []
        while versions:
            head = versions[-1]
            raw = self._metadata_path(head).read_bytes()
            doc = self._parse_metadata(raw)
            if doc is not None:
                break
            invalid_heads.append(head)
            versions = versions[:-1]
        else:
            raise MetadataIntegrityError(f"No valid metadata file found for table {self.table_name}")
        hinted = self._hinted_version()
        if hinted is not None and hinted > versions[-1]:
            if not self.accept_rollback:
                raise RollbackDetectedError(
                    f"Table {self.table_name} would silently roll back from committed version {hinted} to "
                    f"{versions[-1]} (newest metadata file missing or corrupt)"
                )
            self.rolled_back = True
            self.recovery_notes.append(f"ROLLED BACK table {self.table_name} from v{hinted} to v{versions[-1]}")
        for bad in invalid_heads:
            self._move_aside(self._metadata_path(bad))
        if versions != list(range(1, versions[-1] + 1)):
            raise MetadataIntegrityError(f"Metadata versions of table {self.table_name} are not contiguous: {versions}")
        prev_raw = b""
        for version in versions:
            cur_raw = raw if version == versions[-1] else self._metadata_path(version).read_bytes()
            cur = doc if version == versions[-1] else self._parse_metadata(cur_raw)
            if cur is None:
                raise MetadataIntegrityError(f"Metadata file v{version} of table {self.table_name} is unreadable")
            expected = None if version == 1 else _sha256(prev_raw)
            if cur.get("previous-metadata-sha256") != expected:
                raise MetadataIntegrityError(
                    f"Metadata chain of table {self.table_name} is broken at v{version} (a previous version was modified)"
                )
            prev_raw = cur_raw
        self._version, self._metadata, self._head_sha = versions[-1], doc, _sha256(raw)

    def _write_hint(self) -> None:
        tmp = self.version_hint_path.with_name(f".version-hint.tmp-{uuid.uuid4().hex[:8]}")
        tmp.write_text(str(self._version), encoding="utf-8")
        os.replace(tmp, self.version_hint_path)

    def _repair_hint(self) -> None:
        try:
            current = int(self.version_hint_path.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            current = -1
        if current != self._version:
            self._write_hint()

    def _atomic_create(self, version: int, payload: bytes) -> None:
        """Create metadata file `version` fully written or not at all; exactly one writer can win (CAS)."""
        target = self._metadata_path(version)
        tmp = target.with_name(f".{target.name}.tmp-{uuid.uuid4().hex[:8]}")
        with open(tmp, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            for attempt in (1, 2):
                try:
                    os.link(tmp, target)
                    return
                except FileExistsError as exc:
                    if attempt == 1 and self._parse_metadata(target.read_bytes()) is None:
                        self._move_aside(target)  # leftover of an aborted commit: heal and retry once
                        continue
                    raise CommitConflictError(
                        f"Commit conflict on table {self.table_name}: another writer committed a newer version "
                        f"({target.name} exists). Reload the table and retry."
                    ) from exc
        finally:
            tmp.unlink(missing_ok=True)

    def _commit_metadata(self, new_meta: dict[str, Any], first: bool = False) -> None:
        """Write `new_meta` as the next version; in-memory state changes only after the commit succeeded."""
        if not first:
            new_meta["metadata-log"] = [
                *new_meta["metadata-log"],
                {
                    "timestamp-ms": self._metadata["last-updated-ms"],
                    "metadata-file": str(self._metadata_path(self._version)),
                },
            ]
            new_meta["previous-metadata-sha256"] = self._head_sha
        payload = json.dumps(new_meta, indent=2).encode("utf-8")
        self._atomic_create(self._version + 1, payload)
        self._metadata, self._version, self._head_sha = new_meta, self._version + 1, _sha256(payload)
        self._write_hint()

    def _metadata_path(self, version: int) -> Path:
        return self.metadata_dir / f"v{version}.metadata.json"

    @staticmethod
    def _next_timestamp_ms(prev_ms: int) -> int:
        now = int(time.time() * 1000)
        return now if now > prev_ms else prev_ms + 1

    @property
    def metadata_version(self) -> int:
        return self._version

    @property
    def metadata(self) -> dict[str, Any]:
        return json.loads(json.dumps(self._metadata))

    @property
    def current_snapshot_id(self) -> int | None:
        return self._metadata["current-snapshot-id"]

    @property
    def snapshots(self) -> list[dict[str, Any]]:
        return list(self._metadata["snapshots"])

    def _schema_by_id(self, schema_id: int) -> dict[str, Any]:
        for schema in self._metadata["schemas"]:
            if int(schema["schema-id"]) == int(schema_id):
                return schema
        raise KeyError(f"Schema ID {schema_id} not found in table {self.table_name}")

    @property
    def current_schema(self) -> dict[str, Any]:
        return self._schema_by_id(int(self._metadata["current-schema-id"]))

    def _get_snapshot_entry(self, snapshot_id: int) -> dict[str, Any]:
        for snap in self._metadata["snapshots"]:
            if int(snap["snapshot-id"]) == int(snapshot_id):
                return snap
        raise KeyError(f"Snapshot {snapshot_id} does not exist in table {self.table_name}")

    def _load_manifest_files(self, snapshot_id: int | None) -> list[dict[str, Any]]:
        if snapshot_id is None:
            return []
        snap = self._get_snapshot_entry(snapshot_id)
        manifest_path = Path(snap["manifest-list"])
        manifest_bytes = manifest_path.read_bytes()
        expected = snap.get("manifest-sha256")
        if expected is None or hashlib.sha256(manifest_bytes).hexdigest() != expected:
            raise ManifestIntegrityError(
                f"Manifest {manifest_path.name} of snapshot {snapshot_id} failed its checksum (tampered or corrupt)"
            )
        return list(json.loads(manifest_bytes.decode("utf-8")).get("files", []))

    @staticmethod
    def _read_data_file(entry: Mapping[str, Any]) -> pa.Table:
        """Read a Parquet data file after verifying its SHA-256 against the manifest entry."""
        path = Path(entry["file_path"])
        data = path.read_bytes()
        if entry.get("sha256") is None or _sha256(data) != entry["sha256"]:
            raise DataFileIntegrityError(f"Data file {path.name} failed its checksum (modified or corrupt)")
        return pq.read_table(pa.BufferReader(data))

    def active_data_files(self, snapshot_id: int | None = None) -> list[dict[str, Any]]:
        """Return manifest file entries for `snapshot_id` (or current snapshot if None)."""
        target_id = self.current_snapshot_id if snapshot_id is None else snapshot_id
        return self._load_manifest_files(target_id)

    def _write_parquet_entry(
        self,
        table: pa.Table,
        iceberg_schema: Mapping[str, Any],
        prefix: str,
        seq_num: int,
    ) -> dict[str, Any]:
        file_name = f"{prefix}-{seq_num:05d}-{uuid.uuid4().hex[:8]}.parquet"
        file_path = self.data_dir / file_name
        pq.write_table(table, file_path, compression="zstd")
        stats = _compute_file_stats(table, iceberg_schema)
        return {
            "content": 0,
            "file_path": str(file_path),
            "file_format": "PARQUET",
            "record_count": table.num_rows,
            "file_size_in_bytes": file_path.stat().st_size,
            "sha256": _sha256(file_path.read_bytes()),
            "schema_id": int(iceberg_schema["schema-id"]),
            "column_stats": stats,
        }

    def _commit_snapshot(
        self,
        operation: str,
        active_files: list[dict[str, Any]],
        added_files: int,
        deleted_files: int,
        added_records: int,
        summary_extra: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        seq_num = int(self._metadata["last-sequence-number"]) + 1
        ts_ms = self._next_timestamp_ms(int(self._metadata["last-updated-ms"]))
        parent_id = self._metadata["current-snapshot-id"]
        snapshot_id = ts_ms * 1000 + seq_num

        manifest_path = self.metadata_dir / f"snap-s{seq_num:05d}-{uuid.uuid4().hex[:8]}-manifest.json"
        manifest_payload = {
            "format-version": 2,
            "snapshot-id": snapshot_id,
            "sequence-number": seq_num,
            "schema-id": int(self._metadata["current-schema-id"]),
            "files": active_files,
        }
        manifest_text = json.dumps(manifest_payload, indent=2)
        manifest_path.write_bytes(manifest_text.encode("utf-8"))

        total_records = sum(int(f["record_count"]) for f in active_files)
        total_bytes = sum(int(f["file_size_in_bytes"]) for f in active_files)

        snapshot_entry: dict[str, Any] = {
            "sequence-number": seq_num,
            "snapshot-id": snapshot_id,
            "parent-snapshot-id": parent_id,
            "timestamp-ms": ts_ms,
            "schema-id": int(self._metadata["current-schema-id"]),
            "summary": {
                "operation": operation,
                "added-data-files": str(added_files),
                "deleted-data-files": str(deleted_files),
                "added-records": str(added_records),
                "total-records": str(total_records),
                "total-files-size": str(total_bytes),
                "total-data-files": str(len(active_files)),
            },
            "manifest-list": str(manifest_path),
            "manifest-sha256": hashlib.sha256(manifest_text.encode("utf-8")).hexdigest(),
        }
        if summary_extra:
            snapshot_entry["summary"].update({str(k): str(v) for k, v in summary_extra.items()})

        new_meta = copy.deepcopy(self._metadata)
        new_meta["last-sequence-number"] = seq_num
        new_meta["last-updated-ms"] = ts_ms
        new_meta["current-snapshot-id"] = snapshot_id
        new_meta["snapshots"].append(snapshot_entry)
        new_meta["snapshot-log"].append({"timestamp-ms": ts_ms, "snapshot-id": snapshot_id})
        self._commit_metadata(new_meta)
        return snapshot_entry

    def commit_markers(self, key: str) -> list[tuple[int, str]]:
        """Return `(snapshot_id, value)` for every snapshot whose summary carries `key` (e.g. a batch checkpoint)."""
        return [
            (int(snap["snapshot-id"]), str(snap["summary"][key]))
            for snap in self._metadata["snapshots"]
            if key in snap["summary"]
        ]

    def append_batch(
        self,
        records: Sequence[Mapping[str, Any]],
        summary_extra: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """Materialize a micro-batch Parquet file and commit an ACID `append` snapshot.

        `summary_extra` is written into the snapshot summary in the same atomic metadata commit as the data, which
        is how a stream processor records its input offsets/batch id exactly-once with the table write.
        """
        if not records:
            raise ValueError("append_batch requires at least 1 record")

        schema_spec = self.current_schema
        arrow_schema = _iceberg_schema_to_arrow(schema_spec)
        batch_table = _records_to_arrow_table(records, arrow_schema)

        next_seq = int(self._metadata["last-sequence-number"]) + 1
        new_file_entry = self._write_parquet_entry(batch_table, schema_spec, prefix="part", seq_num=next_seq)
        prior_files = self._load_manifest_files(self.current_snapshot_id)
        active_files = [*prior_files, new_file_entry]

        return self._commit_snapshot(
            operation="append",
            active_files=active_files,
            added_files=1,
            deleted_files=0,
            added_records=batch_table.num_rows,
            summary_extra=summary_extra,
        )

    def upsert_merge(
        self,
        records: Sequence[Mapping[str, Any]],
        key: str = "payment_id",
    ) -> dict[str, Any]:
        """ACID copy-on-write merge deduplicating existing + incoming rows by `key`."""
        schema_spec = self.current_schema
        arrow_schema = _iceberg_schema_to_arrow(schema_spec)

        prior_files = self._load_manifest_files(self.current_snapshot_id)
        existing_rows: list[dict[str, Any]] = []
        if self.current_snapshot_id is not None:
            existing_rows = self.read_snapshot(self.current_snapshot_id).to_pylist()

        merged_by_key: dict[Any, dict[str, Any]] = {}
        for row in existing_rows:
            merged_by_key[row[key]] = dict(row)
        for row in records:
            if key not in row or row[key] is None:
                raise ValueError(f"Incoming record missing merge key '{key}'")
            merged_by_key[row[key]] = dict(row)

        merged_rows = list(merged_by_key.values())
        merged_table = _records_to_arrow_table(merged_rows, arrow_schema)
        next_seq = int(self._metadata["last-sequence-number"]) + 1
        new_file_entry = self._write_parquet_entry(merged_table, schema_spec, prefix="merge", seq_num=next_seq)

        net_added = max(0, len(merged_rows) - len(existing_rows))
        return self._commit_snapshot(
            operation="overwrite",
            active_files=[new_file_entry],
            added_files=1,
            deleted_files=len(prior_files),
            added_records=net_added,
        )

    def evolve_schema_v2(self) -> dict[str, Any]:
        """Perform zero-rewrite metadata evolution adding `sca_3ds_status` and `device_risk_score`."""
        for existing in self._metadata["schemas"]:
            if int(existing["schema-id"]) == 1:
                return dict(existing)

        base_fields = json.loads(json.dumps(self.current_schema["fields"]))
        existing_names = {f["name"] for f in base_fields}
        for extra in SILVER_V2_EXTRA_FIELDS:
            if extra["name"] not in existing_names:
                base_fields.append(dict(extra))

        schema_v2 = {
            "type": "struct",
            "schema-id": 1,
            "fields": base_fields,
        }
        max_col_id = max(col["id"] for col in base_fields)
        new_meta = copy.deepcopy(self._metadata)
        new_meta["schemas"].append(schema_v2)
        new_meta["current-schema-id"] = 1
        new_meta["last-column-id"] = max_col_id
        new_meta["last-updated-ms"] = self._next_timestamp_ms(int(self._metadata["last-updated-ms"]))
        self._commit_metadata(new_meta)
        return schema_v2

    def read_snapshot(self, snapshot_id: int | None = None) -> pa.Table:
        """Read current table state or time-travel `AS OF snapshot_id`, unifying evolved nullable columns."""
        target_id = self.current_snapshot_id if snapshot_id is None else snapshot_id
        if target_id is None:
            return _records_to_arrow_table([], _iceberg_schema_to_arrow(self.current_schema))

        snap = self._get_snapshot_entry(target_id)
        schema_id = int(snap.get("schema-id", self._metadata["current-schema-id"]))
        # When reading latest snapshot, project to current table schema; when time-traveling, use snapshot's schema
        if snapshot_id is None:
            schema_id = int(self._metadata["current-schema-id"])
        target_arrow_schema = _iceberg_schema_to_arrow(self._schema_by_id(schema_id))

        files = self._load_manifest_files(target_id)
        if not files:
            return _records_to_arrow_table([], target_arrow_schema)

        fragments = [
            _align_table_to_schema(self._read_data_file(entry), target_arrow_schema)
            for entry in files
        ]
        return pa.concat_tables(fragments)

    def compact_small_files(self, target_files: int = 1) -> dict[str, Any]:
        """Rewrite active small Parquet files into `target_files` compacted file(s) in a `replace` snapshot."""
        if target_files < 1:
            raise ValueError("target_files must be >= 1")
        if self.current_snapshot_id is None:
            raise RuntimeError("Cannot compact an empty Iceberg table without snapshots")

        prior_snapshot_id = self.current_snapshot_id
        prior_files = self._load_manifest_files(prior_snapshot_id)
        before_table = self.read_snapshot(prior_snapshot_id)
        rows_before = before_table.num_rows
        cents_before = (
            int(pc.sum(before_table["amount_minor"]).as_py() or 0)
            if "amount_minor" in before_table.column_names and rows_before > 0
            else 0
        )

        schema_spec = self.current_schema
        next_seq = int(self._metadata["last-sequence-number"]) + 1
        actual_files = min(target_files, max(1, rows_before))
        chunk_size = (rows_before + actual_files - 1) // actual_files if rows_before > 0 else 0

        new_entries: list[dict[str, Any]] = []
        for idx in range(actual_files):
            start = idx * chunk_size
            length = min(chunk_size, max(0, rows_before - start)) if rows_before > 0 else 0
            slice_tbl = before_table.slice(start, length)
            entry = self._write_parquet_entry(
                slice_tbl,
                schema_spec,
                prefix=f"compact-{idx:03d}",
                seq_num=next_seq,
            )
            new_entries.append(entry)

        snapshot = self._commit_snapshot(
            operation="replace",
            active_files=new_entries,
            added_files=len(new_entries),
            deleted_files=len(prior_files),
            added_records=0,
        )

        after_table = self.read_snapshot(snapshot["snapshot-id"])
        rows_after = after_table.num_rows
        cents_after = (
            int(pc.sum(after_table["amount_minor"]).as_py() or 0)
            if "amount_minor" in after_table.column_names and rows_after > 0
            else 0
        )
        if rows_after != rows_before or cents_after != cents_before:  # pragma: no cover
            raise RuntimeError(
                f"Compaction invariant violated: rows {rows_before}->{rows_after}, "
                f"minor_units {cents_before}->{cents_after}"
            )

        return {
            "previous_snapshot_id": prior_snapshot_id,
            "new_snapshot_id": snapshot["snapshot-id"],
            "files_before": len(prior_files),
            "files_after": len(new_entries),
            "rows_preserved": rows_after,
            "minor_units_preserved": cents_after,
        }

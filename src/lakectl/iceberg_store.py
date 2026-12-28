"""Apache Iceberg Table Format v2 store over PyArrow Parquet with ACID snapshots, time-travel, and compaction."""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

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
    """Apache Iceberg Format v2 table backed by Parquet data files and versioned JSON metadata/manifests."""

    def __init__(
        self,
        warehouse_dir: str | Path,
        table_name: str = "silver_payments",
        initial_schema: Mapping[str, Any] | None = None,
    ) -> None:
        self.warehouse_dir = Path(warehouse_dir)
        self.table_name = table_name
        self.table_dir = self.warehouse_dir / table_name
        self.data_dir = self.table_dir / "data"
        self.metadata_dir = self.table_dir / "metadata"
        self.version_hint_path = self.metadata_dir / "version-hint.text"

        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.metadata_dir.mkdir(parents=True, exist_ok=True)

        if self.version_hint_path.exists():
            self._version = int(self.version_hint_path.read_text(encoding="utf-8").strip())
            self._metadata = json.loads(self._metadata_path(self._version).read_text(encoding="utf-8"))
        else:
            schema_0 = dict(initial_schema) if initial_schema is not None else json.loads(json.dumps(SILVER_SCHEMA_V1))
            max_col_id = max(col["id"] for col in schema_0["fields"])
            now_ms = self._next_timestamp_ms(0)
            self._version = 1
            self._metadata = {
                "format-version": 2,
                "table-uuid": str(uuid.uuid4()),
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
            self._persist_metadata(increment_version=False)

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

    def _persist_metadata(self, increment_version: bool = True) -> Path:
        if increment_version:
            prev_version = self._version
            self._metadata["metadata-log"].append(
                {
                    "timestamp-ms": self._metadata["last-updated-ms"],
                    "metadata-file": str(self._metadata_path(prev_version)),
                }
            )
            self._version += 1

        target = self._metadata_path(self._version)
        target.write_text(json.dumps(self._metadata, indent=2), encoding="utf-8")
        self.version_hint_path.write_text(str(self._version), encoding="utf-8")
        return target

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
        manifest_doc = json.loads(manifest_path.read_text(encoding="utf-8"))
        return list(manifest_doc.get("files", []))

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
    ) -> dict[str, Any]:
        seq_num = int(self._metadata["last-sequence-number"]) + 1
        ts_ms = self._next_timestamp_ms(int(self._metadata["last-updated-ms"]))
        parent_id = self._metadata["current-snapshot-id"]
        snapshot_id = ts_ms * 1000 + seq_num

        manifest_path = self.metadata_dir / f"snap-{snapshot_id}-manifest.json"
        manifest_payload = {
            "format-version": 2,
            "snapshot-id": snapshot_id,
            "sequence-number": seq_num,
            "schema-id": int(self._metadata["current-schema-id"]),
            "files": active_files,
        }
        manifest_path.write_text(json.dumps(manifest_payload, indent=2), encoding="utf-8")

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
        }

        self._metadata["last-sequence-number"] = seq_num
        self._metadata["last-updated-ms"] = ts_ms
        self._metadata["current-snapshot-id"] = snapshot_id
        self._metadata["snapshots"].append(snapshot_entry)
        self._metadata["snapshot-log"].append(
            {"timestamp-ms": ts_ms, "snapshot-id": snapshot_id}
        )
        self._persist_metadata(increment_version=True)
        return snapshot_entry

    def append_batch(self, records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
        """Materialize a micro-batch Parquet file and commit an ACID `append` snapshot."""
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
                self._metadata["current-schema-id"] = 1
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
        self._metadata["schemas"].append(schema_v2)
        self._metadata["current-schema-id"] = 1
        self._metadata["last-column-id"] = max_col_id
        self._metadata["last-updated-ms"] = self._next_timestamp_ms(int(self._metadata["last-updated-ms"]))
        self._persist_metadata(increment_version=True)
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
            _align_table_to_schema(pq.read_table(entry["file_path"]), target_arrow_schema)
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

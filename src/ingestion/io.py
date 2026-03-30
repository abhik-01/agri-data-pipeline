"""Ingestion I/O helpers: discovery, checkpoints, and writes."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.ingestion.models import FileDescriptor, utc_now_iso


def discover_files(raw_dir: str, pattern: str = "*.parquet") -> list[Path]:
    root = Path(raw_dir)
    if not root.exists():
        return []
    return sorted(path for path in root.glob(pattern) if path.is_file())


def compute_file_fingerprint(path: Path, chunk_size: int = 1024 * 1024) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as file_obj:
        while True:
            chunk = file_obj.read(chunk_size)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def build_file_descriptors(paths: list[Path]) -> list[FileDescriptor]:
    descriptors: list[FileDescriptor] = []
    for path in paths:
        stat = path.stat()
        descriptors.append(
            FileDescriptor(
                path=str(path.as_posix()),
                name=path.name,
                size_bytes=stat.st_size,
                modified_ts=str(stat.st_mtime),
                fingerprint=compute_file_fingerprint(path),
            )
        )
    return descriptors


class CheckpointStore:
    """Manages per-file processing state for idempotent batch ingestion."""

    def __init__(self, checkpoint_file: str) -> None:
        self._path = Path(checkpoint_file)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._state = self._load()

    def _load(self) -> dict:
        if not self._path.exists():
            return {"version": 1, "files": []}
        with self._path.open("r", encoding="utf-8") as file_obj:
            return json.load(file_obj)

    def _persist(self) -> None:
        temp = self._path.with_suffix(".tmp")
        with temp.open("w", encoding="utf-8") as file_obj:
            json.dump(self._state, file_obj, indent=2)
        temp.replace(self._path)

    def _find_entry(self, path: str, fingerprint: str) -> dict | None:
        for entry in self._state["files"]:
            if entry["path"] == path and entry["fingerprint"] == fingerprint:
                return entry
        return None

    def _has_duplicate_event(self, path: str, fingerprint: str, reason: str) -> bool:
        for entry in self._state["files"]:
            if (
                entry["path"] == path
                and entry["fingerprint"] == fingerprint
                and entry.get("status") == "duplicate"
                and entry.get("error") == reason
            ):
                return True
        return False

    def has_successful_fingerprint(self, fingerprint: str) -> bool:
        for entry in self._state["files"]:
            if entry["fingerprint"] == fingerprint and entry["status"] == "success":
                return True
        return False

    def has_successful_file(self, path: str, fingerprint: str) -> bool:
        entry = self._find_entry(path=path, fingerprint=fingerprint)
        return bool(entry and entry["status"] == "success")

    def mark_started(self, descriptor: FileDescriptor, run_id: str) -> None:
        existing = self._find_entry(path=descriptor.path, fingerprint=descriptor.fingerprint)
        payload = {
            "path": descriptor.path,
            "name": descriptor.name,
            "fingerprint": descriptor.fingerprint,
            "size_bytes": descriptor.size_bytes,
            "modified_ts": descriptor.modified_ts,
            "status": "started",
            "run_id": run_id,
            "updated_at": utc_now_iso(),
            "error": None,
            "metrics": None,
        }
        if existing:
            existing.update(payload)
        else:
            self._state["files"].append(payload)
        self._persist()

    def mark_success(self, descriptor: FileDescriptor, run_id: str, metrics: dict) -> None:
        entry = self._find_entry(path=descriptor.path, fingerprint=descriptor.fingerprint)
        if entry is None:
            self.mark_started(descriptor=descriptor, run_id=run_id)
            entry = self._find_entry(path=descriptor.path, fingerprint=descriptor.fingerprint)
        if entry is None:
            raise RuntimeError("Unable to persist checkpoint success state")

        entry["status"] = "success"
        entry["run_id"] = run_id
        entry["updated_at"] = utc_now_iso()
        entry["error"] = None
        entry["metrics"] = metrics
        self._persist()

    def mark_failed(self, descriptor: FileDescriptor, run_id: str, error: str) -> None:
        entry = self._find_entry(path=descriptor.path, fingerprint=descriptor.fingerprint)
        if entry is None:
            self.mark_started(descriptor=descriptor, run_id=run_id)
            entry = self._find_entry(path=descriptor.path, fingerprint=descriptor.fingerprint)
        if entry is None:
            raise RuntimeError("Unable to persist checkpoint failed state")

        entry["status"] = "failed"
        entry["run_id"] = run_id
        entry["updated_at"] = utc_now_iso()
        entry["error"] = error
        self._persist()

    def mark_duplicate(self, descriptor: FileDescriptor, run_id: str, reason: str) -> bool:
        if self._has_duplicate_event(descriptor.path, descriptor.fingerprint, reason):
            return False

        payload = {
            "path": descriptor.path,
            "name": descriptor.name,
            "fingerprint": descriptor.fingerprint,
            "size_bytes": descriptor.size_bytes,
            "modified_ts": descriptor.modified_ts,
            "status": "duplicate",
            "run_id": run_id,
            "updated_at": utc_now_iso(),
            "error": reason,
            "metrics": None,
        }
        self._state["files"].append(payload)
        self._persist()
        return True


def _is_empty(df: DataFrame) -> bool:
    return len(df.take(1)) == 0


def _namespace_from_table(table_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) < 3:
        raise ValueError(f"Expected catalog.namespace.table format, got: {table_name}")
    return ".".join(parts[:-1])


def ensure_namespace_exists(spark: SparkSession, table_name: str) -> None:
    namespace = _namespace_from_table(table_name)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")


def _merge_insert_only(df: DataFrame, table_name: str, merge_keys: list[str]) -> None:
    if not merge_keys:
        raise ValueError("merge_keys are required when write mode is merge")

    spark = df.sparkSession
    temp_view = f"merge_source_{abs(hash((table_name, tuple(df.columns))))}"
    df.createOrReplaceTempView(temp_view)

    on_clause = " AND ".join([f"target.{key} = source.{key}" for key in merge_keys])
    spark.sql(
        f"""
        MERGE INTO {table_name} AS target
        USING {temp_view} AS source
        ON {on_clause}
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def write_to_iceberg(
    df: DataFrame,
    table_name: str,
    mode: str = "append",
    merge_keys: list[str] | None = None,
    partition_columns: list[str] | None = None,
    compression_codec: str = "snappy",
) -> None:
    if _is_empty(df):
        return

    spark = df.sparkSession
    ensure_namespace_exists(spark, table_name)
    compression = compression_codec.lower()

    table_exists = spark.catalog.tableExists(table_name)
    if not table_exists:
        create_writer = (
            df.writeTo(table_name)
            .using("iceberg")
            .tableProperty("write.format.default", "parquet")
            .tableProperty("write.parquet.compression-codec", compression)
        )
        valid_partition_columns = [column for column in (partition_columns or []) if column in df.columns]
        if valid_partition_columns:
            create_writer = create_writer.partitionedBy(*[F.col(column) for column in valid_partition_columns])
        create_writer.create()
        return

    spark.sql(
        f"""
        ALTER TABLE {table_name}
        SET TBLPROPERTIES (
          'write.format.default'='parquet',
          'write.parquet.compression-codec'='{compression}'
        )
        """
    )

    if mode == "merge":
        _merge_insert_only(df=df, table_name=table_name, merge_keys=merge_keys or [])
        return

    df.writeTo(table_name).append()


def write_metrics(metrics_dir: str, run_id: str, payload: dict) -> str:
    output_dir = Path(metrics_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / f"ingestion_metrics_{run_id}.json"
    with output_file.open("w", encoding="utf-8") as file_obj:
        json.dump(payload, file_obj, indent=2)
    return str(output_file.as_posix())

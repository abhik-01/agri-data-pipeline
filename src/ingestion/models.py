"""Data models for ingestion orchestration and metrics."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone


def utc_now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


@dataclass(frozen=True)
class FileDescriptor:
    path: str
    name: str
    size_bytes: int
    modified_ts: str
    fingerprint: str


@dataclass
class IngestionStats:
    run_id: str
    started_at: str
    files_discovered: int = 0
    files_selected: int = 0
    files_read: int = 0
    files_failed: int = 0
    duplicate_files: int = 0
    records_input: int = 0
    records_valid: int = 0
    records_invalid: int = 0
    records_deduped: int = 0
    records_written_bronze: int = 0

    def to_dict(self) -> dict:
        return asdict(self)

from __future__ import annotations

from src.ingestion.io import CheckpointStore
from src.ingestion.models import FileDescriptor


def _descriptor(path: str, fingerprint: str) -> FileDescriptor:
    return FileDescriptor(
        path=path,
        name=path.split("/")[-1],
        size_bytes=123,
        modified_ts="123.4",
        fingerprint=fingerprint,
    )


def test_checkpoint_success_and_duplicate_detection(tmp_path):
    checkpoint_file = tmp_path / "ingestion_ledger.json"
    store = CheckpointStore(str(checkpoint_file))

    descriptor = _descriptor("data/raw/2026-03-29.parquet", "abc123")
    store.mark_started(descriptor, run_id="run-1")
    store.mark_success(descriptor, run_id="run-1", metrics={"rows": 10})

    assert store.has_successful_file(descriptor.path, descriptor.fingerprint)
    assert store.has_successful_fingerprint(descriptor.fingerprint)

    dup_descriptor = _descriptor("data/raw/2026-03-29-copy.parquet", "abc123")
    store.mark_duplicate(dup_descriptor, run_id="run-2", reason="duplicate_file_fingerprint")

    assert store.has_successful_fingerprint("abc123")

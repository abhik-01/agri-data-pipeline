from __future__ import annotations

from src.ingestion.io import build_file_descriptors, discover_files


def test_discover_files_and_descriptors(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)

    file_one = raw_dir / "2026-03-28.parquet"
    file_one.write_bytes(b"abc")
    file_two = raw_dir / "2026-03-29.parquet"
    file_two.write_bytes(b"abc")

    files = discover_files(str(raw_dir), "*.parquet")
    descriptors = build_file_descriptors(files)

    assert len(files) == 2
    assert len(descriptors) == 2
    assert descriptors[0].fingerprint == descriptors[1].fingerprint

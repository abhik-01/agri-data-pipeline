from __future__ import annotations

import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.common.config import IngestionConfig
from src.common.config import PathsConfig
from src.common.config import PipelineConfig
from src.common.config import SchemaEvolutionConfig
from src.common.config import SparkConfig
from src.common.config import TableConfig
from src.common.config import ValidationConfig
from src.ingestion.models import FileDescriptor
from src.ingestion.runner import IngestionRunner
from src.ingestion.schema import SchemaEvolutionResult


@pytest.fixture(scope="module")
def spark_test() -> SparkSession:
    spark = (
        SparkSession.builder.appName("ingestion-idempotency-test")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def _build_config(tmp_path: Path) -> PipelineConfig:
    return PipelineConfig(
        paths=PathsConfig(
            raw_dir=str((tmp_path / "raw").as_posix()),
            checkpoint_file=str((tmp_path / "checkpoints" / "ingestion_ledger.json").as_posix()),
            metrics_dir=str((tmp_path / "metrics").as_posix()),
        ),
        spark=SparkConfig(
            app_name="ingestion-idempotency-test",
            master="local[1]",
            catalog_name="local",
            warehouse_path=str((tmp_path / "warehouse").as_posix()),
            timezone="UTC",
        ),
        ingestion=IngestionConfig(
            file_pattern="*.parquet",
            required_columns=("sensor_id", "timestamp", "reading_type", "value", "battery_level"),
            max_invalid_pct=80.0,
            bronze_write_mode="merge",
        ),
        tables=TableConfig(
            bronze_table="default.bronze_sensor_readings_it",
            quarantine_table="default.quarantine_sensor_readings_it",
        ),
        validation=ValidationConfig(
            battery_min=0.0,
            battery_max=100.0,
        ),
        schema_evolution=SchemaEvolutionConfig(
            enabled=True,
            allow_add_columns=True,
            allow_type_promotion=True,
            fail_on_incompatible=True,
        ),
    )


@pytest.mark.skipif(sys.platform.startswith("win"), reason="Local PySpark worker startup is unstable on Windows hosts")
def test_ingestion_is_idempotent_and_duplicate_file_quarantine_is_idempotent(tmp_path, spark_test, monkeypatch):
    config = _build_config(tmp_path)

    table_store: dict[str, object] = {}

    class FakeCatalog:
        def tableExists(self, table_name: str) -> bool:  # noqa: N802
            return table_name in table_store

    class FakeReader:
        def __init__(self, datasets: dict[str, object]) -> None:
            self._datasets = datasets

        def parquet(self, path: str):
            return self._datasets[path]

    class FakeSpark:
        def __init__(self, spark: SparkSession, datasets: dict[str, object]) -> None:
            self._spark = spark
            self.read = FakeReader(datasets)
            self.catalog = FakeCatalog()

        def createDataFrame(self, data):  # noqa: N802
            return self._spark.createDataFrame(data)

        def table(self, table_name: str):
            return table_store[table_name]

    def fake_write_to_table(df, table_name: str, mode: str = "append", merge_keys: list[str] | None = None):
        if table_name not in table_store:
            table_store[table_name] = df
            return

        if mode == "merge" and merge_keys:
            existing_keys = table_store[table_name].select(*merge_keys).distinct()
            to_insert = df.join(existing_keys, on=merge_keys, how="left_anti")
            table_store[table_name] = table_store[table_name].unionByName(to_insert)
            return

        table_store[table_name] = table_store[table_name].unionByName(df)

    def passthrough_evolve_and_align(spark, table_name: str, df, policy):
        return df, SchemaEvolutionResult()

    monkeypatch.setattr("src.ingestion.runner.write_to_iceberg", fake_write_to_table)
    monkeypatch.setattr("src.ingestion.runner.evolve_and_align", passthrough_evolve_and_align)

    rows = [
        {
            "sensor_id": "S1",
            "timestamp": "2026-03-29T08:00:00",
            "reading_type": "temperature",
            "value": 25.5,
            "battery_level": 80.0,
        },
        {
            "sensor_id": "S2",
            "timestamp": "2026-03-29T08:00:00",
            "reading_type": "humidity",
            "value": 44.1,
            "battery_level": 150.0,
        },
    ]

    datasets = {
        "data/raw/2026-03-29.parquet": spark_test.createDataFrame(rows),
    }
    discovered_descriptors = [
        FileDescriptor(
            path="data/raw/2026-03-29.parquet",
            name="2026-03-29.parquet",
            size_bytes=100,
            modified_ts="1.0",
            fingerprint="fp-001",
        )
    ]

    monkeypatch.setattr("src.ingestion.runner.discover_files", lambda raw_dir, pattern: [])
    monkeypatch.setattr("src.ingestion.runner.build_file_descriptors", lambda paths: discovered_descriptors)

    fake_spark = FakeSpark(spark=spark_test, datasets=datasets)
    runner = IngestionRunner(spark=fake_spark, config=config)
    runner.run()

    bronze_count_after_run1 = table_store[config.tables.bronze_table].count()
    quarantine_count_after_run1 = table_store[config.tables.quarantine_table].count()

    runner.run()
    bronze_count_after_run2 = table_store[config.tables.bronze_table].count()
    quarantine_count_after_run2 = table_store[config.tables.quarantine_table].count()

    assert bronze_count_after_run2 == bronze_count_after_run1
    assert quarantine_count_after_run2 == quarantine_count_after_run1

    discovered_descriptors.append(
        FileDescriptor(
            path="data/raw/2026-03-29-copy.parquet",
            name="2026-03-29-copy.parquet",
            size_bytes=100,
            modified_ts="2.0",
            fingerprint="fp-001",
        )
    )

    runner.run()
    duplicate_events_after_run3 = table_store[config.tables.quarantine_table].where(
        "error_reason = 'duplicate_file_fingerprint'"
    ).count()

    runner.run()
    duplicate_events_after_run4 = table_store[config.tables.quarantine_table].where(
        "error_reason = 'duplicate_file_fingerprint'"
    ).count()

    assert duplicate_events_after_run3 == 1
    assert duplicate_events_after_run4 == 1

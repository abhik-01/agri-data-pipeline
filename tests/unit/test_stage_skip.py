from __future__ import annotations
from typing import cast

from pyspark.sql import SparkSession

from src.common.config import IngestionConfig
from src.common.config import PathsConfig
from src.common.config import PipelineConfig
from src.common.config import SchemaEvolutionConfig
from src.common.config import SparkConfig
from src.common.config import TableConfig
from src.common.config import TransformationConfig
from src.common.config import ValidationConfig
from src.transformation.runner import GoldRunner
from src.transformation.runner import SilverRunner


class FakeCatalog:
    def __init__(self, existing_tables: set[str]) -> None:
        self._existing_tables = existing_tables

    def tableExists(self, table_name: str) -> bool:  # noqa: N802
        return table_name in self._existing_tables


class FakeSpark:
    def __init__(self, existing_tables: set[str]) -> None:
        self.catalog = FakeCatalog(existing_tables)


def _build_config() -> PipelineConfig:
    return PipelineConfig(
        paths=PathsConfig(
            raw_dir="data/raw",
            checkpoint_file="data/checkpoints/ingestion_ledger.json",
            metrics_dir="data/metrics",
            quality_report_path="data/reports/data_quality_report.csv",
        ),
        spark=SparkConfig(
            app_name="test-stage-skip",
            master="local[*]",
            catalog_name="local",
            warehouse_path="data/processed",
            timezone="UTC",
        ),
        ingestion=IngestionConfig(
            file_pattern="*.parquet",
            required_columns=("sensor_id", "timestamp", "reading_type", "value", "battery_level"),
            max_invalid_pct=40.0,
            bronze_write_mode="merge",
        ),
        tables=TableConfig(
            bronze_table="local.agri.bronze_sensor_readings",
            quarantine_table="local.agri.quarantine_sensor_readings",
            silver_table="local.agri.silver_sensor_readings",
            gold_summary_table="local.agri.gold_sensor_metrics_summary",
            gold_detail_table="local.agri.gold_sensor_metrics_detail",
        ),
        validation=ValidationConfig(
            battery_min=0.0,
            battery_max=100.0,
        ),
        transformation=TransformationConfig(
            target_timezone="UTC",
            outlier_zscore_threshold=3.0,
            missing_value_strategy="impute_then_drop",
            expected_ranges={"temperature": (-20.0, 60.0)},
            calibration_params={"temperature": (1.0, 0.0)},
        ),
        schema_evolution=SchemaEvolutionConfig(
            enabled=True,
            allow_add_columns=True,
            allow_type_promotion=True,
            fail_on_incompatible=True,
        ),
    )


def test_silver_stage_skips_when_bronze_table_missing() -> None:
    config = _build_config()
    spark = FakeSpark(existing_tables=set())

    summary = SilverRunner(spark=cast(SparkSession, spark), config=config).run()

    assert summary["status"] == "skipped"
    assert "Bronze table not found" in summary["reason"]
    assert summary["silver_rows"] == 0


def test_gold_stage_skips_when_silver_table_missing() -> None:
    config = _build_config()
    spark = FakeSpark(existing_tables={config.tables.bronze_table})

    summary = GoldRunner(spark=cast(SparkSession, spark), config=config).run()

    assert summary["status"] == "skipped"
    assert "Silver table not found" in summary["reason"]
    assert summary["gold_summary_rows"] == 0
    assert summary["gold_detail_rows"] == 0

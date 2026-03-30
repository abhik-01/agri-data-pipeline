"""Configuration loader for the pipeline."""

from __future__ import annotations
from configparser import ConfigParser
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class PathsConfig:
    raw_dir: str
    checkpoint_file: str
    metrics_dir: str
    quality_report_path: str


@dataclass(frozen=True)
class SparkConfig:
    app_name: str
    master: str
    catalog_name: str
    warehouse_path: str
    timezone: str


@dataclass(frozen=True)
class IngestionConfig:
    file_pattern: str
    required_columns: tuple[str, ...]
    max_invalid_pct: float
    bronze_write_mode: str


@dataclass(frozen=True)
class TableConfig:
    bronze_table: str
    quarantine_table: str
    silver_table: str
    gold_summary_table: str
    gold_detail_table: str


@dataclass(frozen=True)
class ValidationConfig:
    battery_min: float
    battery_max: float


@dataclass(frozen=True)
class TransformationConfig:
    target_timezone: str
    outlier_zscore_threshold: float
    missing_value_strategy: str
    expected_ranges: dict[str, tuple[float, float]]
    calibration_params: dict[str, tuple[float, float]]


@dataclass(frozen=True)
class SchemaEvolutionConfig:
    enabled: bool
    allow_add_columns: bool
    allow_type_promotion: bool
    fail_on_incompatible: bool


@dataclass(frozen=True)
class PipelineConfig:
    paths: PathsConfig
    spark: SparkConfig
    ingestion: IngestionConfig
    tables: TableConfig
    validation: ValidationConfig
    transformation: TransformationConfig
    schema_evolution: SchemaEvolutionConfig


def _csv_to_tuple(raw: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in raw.split(",") if item.strip())


def _parse_triplet_map(raw: str) -> dict[str, tuple[float, float]]:
    parsed: dict[str, tuple[float, float]] = {}
    if not raw:
        return parsed

    for token in raw.split(","):
        item = token.strip()
        if not item:
            continue
        parts = [value.strip() for value in item.split(":")]
        if len(parts) != 3:
            raise ValueError(f"Invalid triplet mapping token: {item}")
        key, first, second = parts
        parsed[key] = (float(first), float(second))
    return parsed


def _default_expected_ranges() -> dict[str, tuple[float, float]]:
    return {
        "temperature": (-20.0, 60.0),
        "humidity": (0.0, 100.0),
        "soil_moisture": (0.0, 100.0),
        "light_intensity": (0.0, 200000.0),
    }


def load_config(config_path: str) -> PipelineConfig:
    parser = ConfigParser()
    config_file = Path(config_path)
    if not config_file.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    parser.read(config_file)

    paths = PathsConfig(
        raw_dir=parser.get("paths", "raw_dir"),
        checkpoint_file=parser.get("paths", "checkpoint_file"),
        metrics_dir=parser.get("paths", "metrics_dir"),
        quality_report_path=parser.get("paths", "quality_report_path", fallback="data/reports/data_quality_report.csv"),
    )

    spark = SparkConfig(
        app_name=parser.get("spark", "app_name", fallback="agri-etl-pipeline"),
        master=parser.get("spark", "master", fallback="local[*]"),
        catalog_name=parser.get("spark", "catalog_name", fallback="local"),
        warehouse_path=parser.get("spark", "warehouse_path"),
        timezone=parser.get("spark", "timezone", fallback="UTC"),
    )

    ingestion = IngestionConfig(
        file_pattern=parser.get("ingestion", "file_pattern", fallback="*.parquet"),
        required_columns=_csv_to_tuple(parser.get("ingestion", "required_columns")),
        max_invalid_pct=parser.getfloat("ingestion", "max_invalid_pct", fallback=40.0),
        bronze_write_mode=parser.get("ingestion", "bronze_write_mode", fallback="append").lower(),
    )

    tables = TableConfig(
        bronze_table=parser.get("tables", "bronze_table"),
        quarantine_table=parser.get("tables", "quarantine_table"),
        silver_table=parser.get("tables", "silver_table", fallback="local.agri.silver_sensor_readings"),
        gold_summary_table=parser.get(
            "tables",
            "gold_summary_table",
            fallback=parser.get("tables", "gold_daily_table", fallback="local.agri.gold_sensor_metrics_summary"),
        ),
        gold_detail_table=parser.get(
            "tables",
            "gold_detail_table",
            fallback=parser.get("tables", "gold_rolling_table", fallback="local.agri.gold_sensor_metrics_detail"),
        ),
    )

    validation = ValidationConfig(
        battery_min=parser.getfloat("validation", "battery_min", fallback=0.0),
        battery_max=parser.getfloat("validation", "battery_max", fallback=100.0),
    )

    expected_ranges_raw = parser.get("transformation", "expected_ranges", fallback="")
    calibration_raw = parser.get("transformation", "calibration_params", fallback="")
    transformation = TransformationConfig(
        target_timezone=parser.get("transformation", "target_timezone", fallback="Asia/Kolkata"),
        outlier_zscore_threshold=parser.getfloat("transformation", "outlier_zscore_threshold", fallback=3.0),
        missing_value_strategy=parser.get("transformation", "missing_value_strategy", fallback="impute_then_drop").lower(),
        expected_ranges=_parse_triplet_map(expected_ranges_raw) or _default_expected_ranges(),
        calibration_params=_parse_triplet_map(calibration_raw),
    )

    schema_evolution = SchemaEvolutionConfig(
        enabled=parser.getboolean("schema_evolution", "enabled", fallback=True),
        allow_add_columns=parser.getboolean("schema_evolution", "allow_add_columns", fallback=True),
        allow_type_promotion=parser.getboolean("schema_evolution", "allow_type_promotion", fallback=True),
        fail_on_incompatible=parser.getboolean("schema_evolution", "fail_on_incompatible", fallback=True),
    )

    return PipelineConfig(
        paths=paths,
        spark=spark,
        ingestion=ingestion,
        tables=tables,
        validation=validation,
        transformation=transformation,
        schema_evolution=schema_evolution,
    )

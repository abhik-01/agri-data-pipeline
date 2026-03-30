from __future__ import annotations

from src.common.config import load_config


def test_load_config_reads_expected_sections(tmp_path):
    config_file = tmp_path / "pipeline.conf"
    config_file.write_text(
        """
[paths]
raw_dir = data/raw
checkpoint_file = data/checkpoints/ingestion_ledger.json
metrics_dir = data/metrics
quality_report_path = data/reports/data_quality_report.csv

[spark]
app_name = test-app
master = local[*]
catalog_name = local
warehouse_path = data/warehouse
timezone = UTC

[tables]
bronze_table = local.agri.bronze
quarantine_table = local.agri.quarantine
silver_table = local.agri.silver
gold_summary_table = local.agri.gold_summary
gold_detail_table = local.agri.gold_detail

[ingestion]
file_pattern = *.parquet
required_columns = sensor_id,timestamp,reading_type,value,battery_level
max_invalid_pct = 50
bronze_write_mode = merge

[validation]
battery_min = 0
battery_max = 100

[transformation]
target_timezone = Asia/Kolkata
outlier_zscore_threshold = 3.0
missing_value_strategy = impute_then_drop
expected_ranges = temperature:-20:60,humidity:0:100
calibration_params = temperature:1.1:0.2,humidity:1.0:0.0

[schema_evolution]
enabled = true
allow_add_columns = true
allow_type_promotion = true
fail_on_incompatible = true
""".strip(),
        encoding="utf-8",
    )

    config = load_config(str(config_file))

    assert config.paths.raw_dir == "data/raw"
    assert config.spark.app_name == "test-app"
    assert config.tables.bronze_table == "local.agri.bronze"
    assert config.tables.silver_table == "local.agri.silver"
    assert config.tables.gold_summary_table == "local.agri.gold_summary"
    assert config.tables.gold_detail_table == "local.agri.gold_detail"
    assert "sensor_id" in config.ingestion.required_columns
    assert config.ingestion.bronze_write_mode == "merge"
    assert config.paths.quality_report_path.endswith("data_quality_report.csv")
    assert config.transformation.target_timezone == "Asia/Kolkata"
    assert config.transformation.calibration_params["temperature"] == (1.1, 0.2)
    assert config.schema_evolution.enabled is True

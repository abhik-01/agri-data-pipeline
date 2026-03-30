"""Data quality validation and report generation."""

from __future__ import annotations

import shutil
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_data_quality_report(silver_df: DataFrame) -> DataFrame:
    iso_pattern = r"^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}(Z|[+\\-]\\d{2}:\\d{2})$"

    missing_profile = (
        silver_df.groupBy("reading_type")
        .agg(F.avg(F.col("normalized_value").isNull().cast("double")).alias("metric_value"))
        .withColumn("metric_name", F.lit("missing_value_pct"))
        .withColumn("metric_value", F.round(F.col("metric_value") * F.lit(100.0), 2))
        .withColumn("sensor_id", F.lit(None).cast("string"))
        .withColumn("details", F.lit("percentage of missing normalized values"))
        .select("metric_name", "sensor_id", "reading_type", "metric_value", "details")
    )

    anomalous_profile = (
        silver_df.groupBy("reading_type")
        .agg(F.avg(F.col("anomalous_reading").cast("double")).alias("metric_value"))
        .withColumn("metric_name", F.lit("anomalous_reading_pct"))
        .withColumn("metric_value", F.round(F.col("metric_value") * F.lit(100.0), 2))
        .withColumn("sensor_id", F.lit(None).cast("string"))
        .withColumn("details", F.lit("percentage of anomalous readings"))
        .select("metric_name", "sensor_id", "reading_type", "metric_value", "details")
    )

    range_violation_profile = (
        silver_df.where(F.col("expected_range").isNotNull())
        .groupBy("reading_type")
        .agg(
            F.sum(
                ((F.col("normalized_value") < F.col("range_min")) | (F.col("normalized_value") > F.col("range_max"))
            ).cast("long")
            ).alias("metric_value")
        )
        .withColumn("metric_name", F.lit("range_violation_count"))
        .withColumn("sensor_id", F.lit(None).cast("string"))
        .withColumn("details", F.lit("count of values outside configured range"))
        .select("metric_name", "sensor_id", "reading_type", "metric_value", "details")
    )

    sensor_coverage = silver_df.select(
        "sensor_id", F.date_trunc("hour", F.col("event_timestamp_local")).alias("hour_bucket")
    ).distinct()

    sensor_bounds = sensor_coverage.groupBy("sensor_id").agg(
        F.min("hour_bucket").alias("min_hour"),
        F.max("hour_bucket").alias("max_hour"),
    )

    expected_hours = sensor_bounds.select(
        "sensor_id",
        F.explode(F.expr("sequence(min_hour, max_hour, interval 1 hour)")).alias("hour_bucket"),
    )

    missing_hours = expected_hours.join(sensor_coverage, on=["sensor_id", "hour_bucket"], how="left_anti")
    gap_profile = (
        missing_hours.groupBy("sensor_id")
        .agg(F.count(F.lit(1)).alias("metric_value"))
        .withColumn("metric_name", F.lit("hourly_gap_count"))
        .withColumn("reading_type", F.lit(None).cast("string"))
        .withColumn("details", F.lit("missing expected hourly timestamps"))
        .select("metric_name", "sensor_id", "reading_type", "metric_value", "details")
    )

    type_validation = (
        silver_df.agg(
            F.sum(F.col("event_timestamp_local").isNull().cast("long")).alias("invalid_timestamp_count"),
            F.sum(F.col("normalized_value").isNull().cast("long")).alias("invalid_value_count"),
            F.sum((~F.col("event_timestamp_iso8601").rlike(iso_pattern)).cast("long")).alias("invalid_iso8601_count"),
            F.sum(F.isnan(F.col("normalized_value")).cast("long")).alias("invalid_numeric_nan_count"),
        )
        .select(
            F.lit("type_validation_issue_count").alias("metric_name"),
            F.lit(None).cast("string").alias("sensor_id"),
            F.lit(None).cast("string").alias("reading_type"),
            (
                F.col("invalid_timestamp_count")
                + F.col("invalid_value_count")
                + F.col("invalid_iso8601_count")
                + F.col("invalid_numeric_nan_count")
            )
            .cast("double")
            .alias("metric_value"),
            F.lit("invalid timestamp/value rows, ISO format issues, or NaN numeric values").alias("details"),
        )
    )

    return missing_profile.unionByName(anomalous_profile).unionByName(range_violation_profile).unionByName(
        gap_profile
    ).unionByName(type_validation)


def write_quality_report_csv(report_df: DataFrame, report_path: str) -> str:
    target_file = Path(report_path)
    target_file.parent.mkdir(parents=True, exist_ok=True)

    temp_dir = target_file.parent / f"_{target_file.stem}_tmp"
    if temp_dir.exists():
        shutil.rmtree(temp_dir)

    report_df.coalesce(1).write.mode("overwrite").option("header", True).csv(str(temp_dir))
    part_file = next(temp_dir.glob("part-*.csv"))
    shutil.move(str(part_file), str(target_file))
    shutil.rmtree(temp_dir)
    return str(target_file.as_posix())

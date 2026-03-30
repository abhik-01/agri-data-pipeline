"""Validation, quality split, and dedup utilities."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def split_valid_invalid(df: DataFrame, battery_min: float, battery_max: float) -> tuple[DataFrame, DataFrame]:
    reason_candidates = F.array(
        F.when(F.col("sensor_id").isNull() | (F.length(F.col("sensor_id")) == 0), F.lit("missing_sensor_id")),
        F.when(F.col("reading_type").isNull() | (F.length(F.col("reading_type")) == 0), F.lit("missing_reading_type")),
        F.when(F.col("raw_timestamp").isNull() | F.col("event_timestamp").isNull(), F.lit("invalid_timestamp")),
        F.when(F.col("value").isNull(), F.lit("invalid_value")),
        F.when(
            F.col("battery_level").isNull()
            | (F.col("battery_level") < F.lit(battery_min))
            | (F.col("battery_level") > F.lit(battery_max)),
            F.lit("invalid_battery_level"),
        ),
    )
    reason_array = F.filter(reason_candidates, lambda reason: reason.isNotNull())

    with_reasons = df.withColumn("error_reasons", reason_array)
    invalid_df = with_reasons.where(F.size(F.col("error_reasons")) > 0).withColumn(
        "error_reason", F.concat_ws(",", F.col("error_reasons"))
    )
    valid_df = with_reasons.where(F.size(F.col("error_reasons")) == 0).drop("error_reasons")
    return valid_df, invalid_df.drop("error_reasons")


def deduplicate_records(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["record_hash"])


def add_quarantine_record_hash(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "quarantine_record_hash",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(F.col("record_hash"), F.lit("")),
                F.coalesce(F.col("error_reason"), F.lit("")),
                F.coalesce(F.col("source_file"), F.lit("")),
            ),
            256,
        ),
    )


def deduplicate_quarantine_records(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["quarantine_record_hash"])


def exclude_existing_records(spark: SparkSession, df: DataFrame, table_name: str, key_column: str) -> DataFrame:
    if not spark.catalog.tableExists(table_name):
        return df
    if key_column not in spark.table(table_name).columns:
        return df
    existing = spark.table(table_name).select(key_column).distinct()
    return df.join(existing, on=key_column, how="left_anti")

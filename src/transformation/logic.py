"""Silver and Gold transformation logic."""

from __future__ import annotations

from itertools import chain

from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql.column import Column
from pyspark.sql import functions as F

from src.common.config import TransformationConfig


def _map_expr(value_map: dict[str, tuple[float, float]]) -> Column:
    if not value_map:
        return F.create_map(F.lit("__none__"), F.array(F.lit(1.0), F.lit(0.0)))

    return F.create_map(
        *list(
            chain.from_iterable(
                [F.lit(key), F.array(F.lit(values[0]), F.lit(values[1]))]
                for key, values in value_map.items()
            )
        )
    )


def _range_map_expr(value_map: dict[str, tuple[float, float]]) -> Column:
    return F.create_map(
        *list(
            chain.from_iterable(
                [F.lit(key), F.array(F.lit(values[0]), F.lit(values[1]))]
                for key, values in value_map.items()
            )
        )
    )


def build_silver_df(bronze_df: DataFrame, config: TransformationConfig) -> DataFrame:
    deduped = bronze_df.dropDuplicates(["record_hash"])

    # Drop rows with missing critical dimensions.
    cleaned = deduped.dropna(subset=["sensor_id", "reading_type", "event_timestamp"])

    # Missing value strategy is explicit to keep behavior easy to reason about.
    if config.missing_value_strategy == "drop":
        cleaned = cleaned.dropna(subset=["value"]).withColumn("value_filled", F.col("value"))
    else:
        sensor_reading_window = Window.partitionBy("sensor_id", "reading_type")
        cleaned = cleaned.withColumn(
            "value_filled",
            F.coalesce(
                F.col("value"),
                F.avg(F.col("value")).over(sensor_reading_window),
            ),
        )
        cleaned = cleaned.dropna(subset=["value_filled"])

    # Outlier correction: z-score above threshold is corrected to local mean.
    stats_window = Window.partitionBy("sensor_id", "reading_type")
    cleaned = (
        cleaned.withColumn("value_mean", F.avg(F.col("value_filled")).over(stats_window))
        .withColumn("value_std", F.stddev(F.col("value_filled")).over(stats_window))
        .withColumn(
            "z_score",
            F.when(
                (F.col("value_std").isNull()) | (F.col("value_std") == 0),
                F.lit(0.0),
            ).otherwise((F.col("value_filled") - F.col("value_mean")) / F.col("value_std")),
        )
        .withColumn(
            "processed_value",
            F.when(F.abs(F.col("z_score")) > F.lit(config.outlier_zscore_threshold), F.col("value_mean")).otherwise(
                F.col("value_filled")
            ),
        )
    )

    calibration_map = _map_expr(config.calibration_params)
    range_map = _range_map_expr(config.expected_ranges)

    transformed = (
        cleaned.withColumn("calibration_pair", F.element_at(calibration_map, F.col("reading_type")))
        .withColumn("calibration_multiplier", F.coalesce(F.col("calibration_pair")[0], F.lit(1.0)))
        .withColumn("calibration_offset", F.coalesce(F.col("calibration_pair")[1], F.lit(0.0)))
        .withColumn(
            "normalized_value",
            F.col("processed_value") * F.col("calibration_multiplier") + F.col("calibration_offset"),
        )
        .withColumn("event_timestamp_local", F.from_utc_timestamp(F.col("event_timestamp"), config.target_timezone))
        .withColumn(
            "event_timestamp_iso8601",
            F.date_format(F.col("event_timestamp_local"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
        )
        .withColumn("event_date", F.to_date(F.col("event_timestamp_local")))
        .withColumn("expected_range", F.element_at(range_map, F.col("reading_type")))
        .withColumn("range_min", F.col("expected_range")[0])
        .withColumn("range_max", F.col("expected_range")[1])
        .withColumn(
            "anomalous_reading",
            F.when(
                F.col("expected_range").isNull(),
                F.lit(False),
            ).otherwise(
                (F.col("normalized_value") < F.col("range_min")) | (F.col("normalized_value") > F.col("range_max"))
            ),
        )
    )

    return transformed.drop("calibration_pair")


def build_gold_summary_df(silver_df: DataFrame) -> DataFrame:
    daily = (
        silver_df.groupBy("sensor_id", "reading_type", "event_date")
        .agg(
            F.avg("normalized_value").alias("daily_avg_value"),
            F.avg(F.col("anomalous_reading").cast("double")).alias("daily_anomalous_ratio"),
            F.count(F.lit(1)).alias("daily_record_count"),
        )
        .withColumn("daily_anomalous_pct", F.round(F.col("daily_anomalous_ratio") * F.lit(100.0), 2))
    )

    rolling_window = Window.partitionBy("sensor_id", "reading_type").orderBy("event_date").rowsBetween(-6, 0)
    return daily.withColumn("rolling_7d_avg", F.avg("daily_avg_value").over(rolling_window))


def build_gold_detail_df(silver_df: DataFrame) -> DataFrame:
    return silver_df.select(
        "sensor_id",
        "reading_type",
        "event_timestamp_local",
        "event_timestamp_iso8601",
        "event_date",
        "normalized_value",
        "anomalous_reading",
        "record_hash",
    )

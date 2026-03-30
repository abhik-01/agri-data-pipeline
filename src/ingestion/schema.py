"""Schema contracts, normalization, and Iceberg schema evolution utilities."""

from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import SchemaEvolutionConfig

EXPECTED_COLUMNS: dict[str, str] = {
    "sensor_id": "string",
    "timestamp": "string",
    "reading_type": "string",
    "value": "double",
    "battery_level": "double",
}

BRONZE_COLUMNS: tuple[str, ...] = (
    "sensor_id",
    "raw_timestamp",
    "event_timestamp",
    "reading_type",
    "value",
    "battery_level",
    "record_hash",
    "source_file",
    "source_file_date",
    "run_id",
    "ingest_ts",
    "ingest_date",
)

QUARANTINE_COLUMNS: tuple[str, ...] = BRONZE_COLUMNS + ("error_reason", "quarantine_record_hash")


@dataclass
class SchemaEvolutionResult:
    added_columns: list[str] = field(default_factory=list)
    promoted_columns: list[str] = field(default_factory=list)
    incompatible_columns: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "added_columns": self.added_columns,
            "promoted_columns": self.promoted_columns,
            "incompatible_columns": self.incompatible_columns,
        }


def _normalize_type_name(raw_type: str) -> str:
    lowered = raw_type.lower()
    mapping = {
        "integer": "int",
        "long": "bigint",
        "short": "smallint",
        "byte": "tinyint",
    }
    return mapping.get(lowered, lowered)


def _schema_dict_from_df(df: DataFrame) -> dict[str, str]:
    return {field.name: _normalize_type_name(field.dataType.simpleString()) for field in df.schema.fields}


def _schema_dict_from_table(spark: SparkSession, table_name: str) -> dict[str, str]:
    table_df = spark.table(table_name)
    return {field.name: _normalize_type_name(field.dataType.simpleString()) for field in table_df.schema.fields}


def _quote_identifier(name: str) -> str:
    return f"`{name.replace('`', '``')}`"


def _is_allowed_promotion(existing_type: str, incoming_type: str) -> bool:
    allowed = {
        ("tinyint", "smallint"),
        ("tinyint", "int"),
        ("tinyint", "bigint"),
        ("tinyint", "float"),
        ("tinyint", "double"),
        ("smallint", "int"),
        ("smallint", "bigint"),
        ("smallint", "float"),
        ("smallint", "double"),
        ("int", "bigint"),
        ("int", "float"),
        ("int", "double"),
        ("bigint", "double"),
        ("float", "double"),
        ("date", "timestamp"),
    }
    return (existing_type, incoming_type) in allowed


def normalize_schema(df: DataFrame) -> DataFrame:
    for column_name, spark_type in EXPECTED_COLUMNS.items():
        if column_name not in df.columns:
            df = df.withColumn(column_name, F.lit(None).cast(spark_type))

    return (
        df.withColumn("sensor_id", F.trim(F.col("sensor_id")).cast("string"))
        .withColumn("timestamp", F.trim(F.col("timestamp")).cast("string"))
        .withColumn("reading_type", F.lower(F.trim(F.col("reading_type"))).cast("string"))
        .withColumn("value", F.col("value").cast("double"))
        .withColumn("battery_level", F.col("battery_level").cast("double"))
    )


def add_audit_columns(df: DataFrame, run_id: str) -> DataFrame:
    source_file = F.input_file_name()
    source_file_date = F.regexp_extract(source_file, r"(\d{4}-\d{2}-\d{2})", 1)
    timestamp_text = F.trim(F.col("timestamp").cast("string"))
    timestamp_numeric = timestamp_text.cast("decimal(20,0)")

    # Support epoch values in nanos/micros/millis/seconds plus regular timestamp strings.
    event_timestamp = (
        F.when(
            timestamp_text.rlike(r"^-?\d{19,20}$"),
            F.timestamp_micros((timestamp_numeric / F.lit(1_000)).cast("long")),
        )
        .when(
            timestamp_text.rlike(r"^-?\d{16,18}$"),
            F.timestamp_micros(timestamp_numeric.cast("long")),
        )
        .when(
            timestamp_text.rlike(r"^-?\d{13,15}$"),
            F.timestamp_micros((timestamp_numeric * F.lit(1_000)).cast("long")),
        )
        .when(
            timestamp_text.rlike(r"^-?\d{10,12}$"),
            F.timestamp_micros((timestamp_numeric * F.lit(1_000_000)).cast("long")),
        )
        .otherwise(F.to_timestamp(timestamp_text))
    )

    hash_parts = [
        F.coalesce(F.col("sensor_id"), F.lit("")),
        F.coalesce(F.col("timestamp"), F.lit("")),
        F.coalesce(F.col("reading_type"), F.lit("")),
        F.coalesce(F.col("value").cast("string"), F.lit("")),
        F.coalesce(F.col("battery_level").cast("string"), F.lit("")),
    ]

    return (
        df.withColumn("raw_timestamp", F.col("timestamp"))
        .withColumn("event_timestamp", event_timestamp)
        .withColumn("run_id", F.lit(run_id))
        .withColumn("source_file", source_file)
        .withColumn("source_file_date", F.nullif(source_file_date, F.lit("")))
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("ingest_date", F.to_date(F.col("ingest_ts")))
        .withColumn("record_hash", F.sha2(F.concat_ws("||", *hash_parts), 256))
    )


def evolve_table_schema(
    spark: SparkSession,
    table_name: str,
    incoming_df: DataFrame,
    policy: SchemaEvolutionConfig,
) -> SchemaEvolutionResult:
    result = SchemaEvolutionResult()

    if not policy.enabled or not spark.catalog.tableExists(table_name):
        return result

    incoming_schema = _schema_dict_from_df(incoming_df)
    current_schema = _schema_dict_from_table(spark, table_name)

    add_candidates: dict[str, str] = {}
    promote_candidates: dict[str, str] = {}

    for column_name, incoming_type in incoming_schema.items():
        if column_name not in current_schema:
            if policy.allow_add_columns:
                add_candidates[column_name] = incoming_type
            else:
                result.incompatible_columns.append(f"{column_name}:missing_in_table")
            continue

        existing_type = current_schema[column_name]
        if existing_type == incoming_type:
            continue

        if _is_allowed_promotion(existing_type, incoming_type):
            if policy.allow_type_promotion:
                promote_candidates[column_name] = incoming_type
            else:
                result.incompatible_columns.append(
                    f"{column_name}:{existing_type}->{incoming_type}:promotion_not_allowed"
                )
            continue

        if _is_allowed_promotion(incoming_type, existing_type):
            continue

        result.incompatible_columns.append(f"{column_name}:{existing_type}!={incoming_type}")

    if result.incompatible_columns and policy.fail_on_incompatible:
        raise ValueError("Incompatible schema changes: " + "; ".join(result.incompatible_columns))

    if add_candidates:
        columns_sql = ", ".join(
            f"{_quote_identifier(column_name)} {column_type}"
            for column_name, column_type in add_candidates.items()
        )
        spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS ({columns_sql})")
        result.added_columns.extend(
            f"{column_name}:{column_type}" for column_name, column_type in add_candidates.items()
        )

    for column_name, column_type in promote_candidates.items():
        spark.sql(
            f"ALTER TABLE {table_name} ALTER COLUMN {_quote_identifier(column_name)} TYPE {column_type}"
        )
        previous = current_schema[column_name]
        result.promoted_columns.append(f"{column_name}:{previous}->{column_type}")

    return result


def align_dataframe_to_table_schema(spark: SparkSession, table_name: str, df: DataFrame) -> DataFrame:
    if not spark.catalog.tableExists(table_name):
        return df

    target_schema = _schema_dict_from_table(spark, table_name)
    aligned_df = df

    for column_name, column_type in target_schema.items():
        if column_name in aligned_df.columns:
            aligned_df = aligned_df.withColumn(column_name, F.col(column_name).cast(column_type))
        else:
            aligned_df = aligned_df.withColumn(column_name, F.lit(None).cast(column_type))

    return aligned_df.select(*target_schema.keys())


def evolve_and_align(
    spark: SparkSession,
    table_name: str,
    df: DataFrame,
    policy: SchemaEvolutionConfig,
) -> tuple[DataFrame, SchemaEvolutionResult]:
    result = evolve_table_schema(
        spark=spark,
        table_name=table_name,
        incoming_df=df,
        policy=policy,
    )
    return align_dataframe_to_table_schema(spark=spark, table_name=table_name, df=df), result

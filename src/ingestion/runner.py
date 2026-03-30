"""End-to-end ingestion runner for the Bronze layer."""

from __future__ import annotations

import logging
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.ingestion.io import CheckpointStore, build_file_descriptors, discover_files
from src.ingestion.io import write_metrics, write_to_iceberg
from src.ingestion.models import IngestionStats, utc_now_iso
from src.ingestion.quality import add_quarantine_record_hash, deduplicate_quarantine_records
from src.ingestion.quality import deduplicate_records, exclude_existing_records, split_valid_invalid
from src.ingestion.schema import BRONZE_COLUMNS, EXPECTED_COLUMNS, QUARANTINE_COLUMNS
from src.ingestion.schema import add_audit_columns, evolve_and_align, normalize_schema

logger = logging.getLogger(__name__)


INTERNAL_RESERVED_COLUMNS = set(BRONZE_COLUMNS) | {"error_reason", "quarantine_record_hash"}


class IngestionRunner:
    """Coordinates ingestion workflow from file discovery to Iceberg writes."""

    def __init__(self, spark: SparkSession, config: PipelineConfig) -> None:
        self.spark = spark
        self.config = config
        self.checkpoint = CheckpointStore(config.paths.checkpoint_file)

    def run(self) -> dict:
        run_id = str(uuid.uuid4())
        stats = IngestionStats(run_id=run_id, started_at=utc_now_iso())
        logger.info("Starting ingestion run_id=%s", run_id)

        discovered_paths = discover_files(
            raw_dir=self.config.paths.raw_dir,
            pattern=self.config.ingestion.file_pattern,
        )
        descriptors = build_file_descriptors(discovered_paths)
        stats.files_discovered = len(descriptors)

        selected_files = []
        duplicate_file_events: list[dict] = []
        for descriptor in descriptors:
            if self.checkpoint.has_successful_file(
                path=descriptor.path,
                fingerprint=descriptor.fingerprint,
            ):
                continue

            if self.checkpoint.has_successful_fingerprint(descriptor.fingerprint):
                is_new_duplicate = self.checkpoint.mark_duplicate(
                    descriptor=descriptor,
                    run_id=run_id,
                    reason="duplicate_file_fingerprint",
                )
                if is_new_duplicate:
                    duplicate_file_events.append(
                        {
                            "source_file": descriptor.path,
                            "source_file_date": _date_from_filename(descriptor.name) or "",
                            "error_reason": "duplicate_file_fingerprint",
                        }
                    )
                    stats.duplicate_files += 1
                continue

            selected_files.append(descriptor)

        stats.files_selected = len(selected_files)

        for descriptor in selected_files:
            logger.info("Processing file=%s", descriptor.path)
            self.checkpoint.mark_started(descriptor=descriptor, run_id=run_id)
            try:
                raw_df = self.spark.read.parquet(descriptor.path)
                stats.files_read += 1
                raw_row_count = raw_df.count()
                stats.records_input += raw_row_count
                logger.info(
                    "Read file=%s rows=%s columns=%s",
                    descriptor.path,
                    raw_row_count,
                    raw_df.columns,
                )
                if raw_row_count == 0:
                    logger.warning("Input parquet has zero rows file=%s", descriptor.path)

                source_extra_columns = [
                    column_name
                    for column_name in raw_df.columns
                    if column_name not in EXPECTED_COLUMNS and column_name not in INTERNAL_RESERVED_COLUMNS
                ]

                normalized_df = normalize_schema(raw_df)
                enriched_df = add_audit_columns(normalized_df, run_id=run_id)

                valid_df, invalid_df = split_valid_invalid(
                    enriched_df,
                    battery_min=self.config.validation.battery_min,
                    battery_max=self.config.validation.battery_max,
                )

                valid_count = valid_df.count()
                invalid_count = invalid_df.count()
                logger.info(
                    "Validation split file=%s valid=%s invalid=%s",
                    descriptor.path,
                    valid_count,
                    invalid_count,
                )
                stats.records_valid += valid_count
                stats.records_invalid += invalid_count

                invalid_pct = (invalid_count / max(valid_count + invalid_count, 1)) * 100.0
                if invalid_pct > self.config.ingestion.max_invalid_pct:
                    raise ValueError(
                        f"Invalid record percentage {invalid_pct:.2f} exceeds allowed "
                        f"{self.config.ingestion.max_invalid_pct:.2f}"
                    )

                deduped_df = deduplicate_records(valid_df)
                deduped_count = deduped_df.count()
                stats.records_deduped += max(valid_count - deduped_count, 0)

                new_records_df = exclude_existing_records(
                    spark=self.spark,
                    df=deduped_df,
                    table_name=self.config.tables.bronze_table,
                    key_column="record_hash",
                )
                bronze_write_count = new_records_df.count()
                stats.records_written_bronze += bronze_write_count

                bronze_output_columns = list(BRONZE_COLUMNS) + source_extra_columns
                quarantine_base_columns = [
                    column_name
                    for column_name in list(QUARANTINE_COLUMNS) + source_extra_columns
                    if column_name != "quarantine_record_hash"
                ]

                bronze_output_df = new_records_df.select(*bronze_output_columns)
                bronze_output_df, bronze_evolution = evolve_and_align(
                    spark=self.spark,
                    table_name=self.config.tables.bronze_table,
                    df=bronze_output_df,
                    policy=self.config.schema_evolution,
                )

                quarantine_output_df = invalid_df.select(*quarantine_base_columns)
                quarantine_output_df = add_quarantine_record_hash(quarantine_output_df)
                quarantine_output_df = deduplicate_quarantine_records(quarantine_output_df)
                quarantine_output_df = exclude_existing_records(
                    spark=self.spark,
                    df=quarantine_output_df,
                    table_name=self.config.tables.quarantine_table,
                    key_column="quarantine_record_hash",
                )
                quarantine_output_df, quarantine_evolution = evolve_and_align(
                    spark=self.spark,
                    table_name=self.config.tables.quarantine_table,
                    df=quarantine_output_df,
                    policy=self.config.schema_evolution,
                )

                write_to_iceberg(
                    bronze_output_df,
                    table_name=self.config.tables.bronze_table,
                    mode=self.config.ingestion.bronze_write_mode,
                    merge_keys=["record_hash"],
                )
                write_to_iceberg(
                    quarantine_output_df,
                    table_name=self.config.tables.quarantine_table,
                )

                self.checkpoint.mark_success(
                    descriptor=descriptor,
                    run_id=run_id,
                    metrics={
                        "valid_records": valid_count,
                        "invalid_records": invalid_count,
                        "bronze_records_written": bronze_write_count,
                        "schema_evolution": {
                            "bronze": bronze_evolution.to_dict(),
                            "quarantine": quarantine_evolution.to_dict(),
                        },
                    },
                )
            except Exception as exc:  # noqa: BLE001
                stats.files_failed += 1
                logger.exception("Failed ingestion for file=%s", descriptor.path)
                self.checkpoint.mark_failed(descriptor=descriptor, run_id=run_id, error=str(exc))

        if duplicate_file_events:
            duplicate_df = self.spark.createDataFrame(duplicate_file_events)
            duplicate_df = (
                duplicate_df.withColumn("sensor_id", F.lit(None).cast("string"))
                .withColumn("raw_timestamp", F.lit(None).cast("string"))
                .withColumn("event_timestamp", F.lit(None).cast("timestamp"))
                .withColumn("reading_type", F.lit(None).cast("string"))
                .withColumn("value", F.lit(None).cast("double"))
                .withColumn("battery_level", F.lit(None).cast("double"))
                .withColumn("record_hash", F.lit(None).cast("string"))
                .withColumn("run_id", F.lit(run_id))
                .withColumn("ingest_ts", F.current_timestamp())
                .withColumn("ingest_date", F.to_date(F.col("ingest_ts")))
                .withColumn(
                    "quarantine_record_hash",
                    F.sha2(
                        F.concat_ws(
                            "||",
                            F.lit(""),
                            F.col("error_reason"),
                            F.col("source_file"),
                        ),
                        256,
                    ),
                )
            )
            duplicate_df, _ = evolve_and_align(
                spark=self.spark,
                table_name=self.config.tables.quarantine_table,
                df=duplicate_df.select(*QUARANTINE_COLUMNS),
                policy=self.config.schema_evolution,
            )
            write_to_iceberg(
                duplicate_df,
                table_name=self.config.tables.quarantine_table,
            )

        summary = stats.to_dict()
        metrics_path = write_metrics(
            metrics_dir=self.config.paths.metrics_dir,
            run_id=run_id,
            payload=summary,
        )
        summary["metrics_file"] = metrics_path

        logger.info("Ingestion completed run_id=%s summary=%s", run_id, summary)
        return summary


def _date_from_filename(filename: str) -> str | None:
    stem = filename.replace(".parquet", "")
    parts = stem.split("-")
    if len(parts) == 3 and all(part.isdigit() for part in parts):
        return stem
    return None

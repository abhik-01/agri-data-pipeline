"""Silver and Gold stage runners."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from src.common.config import PipelineConfig
from src.ingestion.io import write_to_iceberg
from src.ingestion.schema import evolve_and_align
from src.transformation.logic import build_gold_detail_df, build_gold_summary_df, build_silver_df
from src.validation.reporting import build_data_quality_report, write_quality_report_csv

logger = logging.getLogger(__name__)


class SilverRunner:
    """Builds Silver layer and persists data-quality/validation report."""

    def __init__(self, spark: SparkSession, config: PipelineConfig) -> None:
        self.spark = spark
        self.config = config

    def run(self) -> dict:
        if not self.spark.catalog.tableExists(self.config.tables.bronze_table):
            summary = {
                "status": "skipped",
                "reason": f"Bronze table not found: {self.config.tables.bronze_table}",
                "silver_rows": 0,
            }
            logger.warning("Silver stage skipped summary=%s", summary)
            return summary

        bronze_df = self.spark.table(self.config.tables.bronze_table)
        silver_df = build_silver_df(bronze_df=bronze_df, config=self.config.transformation)

        silver_output_df, silver_evolution = evolve_and_align(
            spark=self.spark,
            table_name=self.config.tables.silver_table,
            df=silver_df,
            policy=self.config.schema_evolution,
        )
        write_to_iceberg(
            silver_output_df,
            table_name=self.config.tables.silver_table,
            mode="merge",
            merge_keys=["record_hash"],
            partition_columns=["event_date", "sensor_id"],
            compression_codec="snappy",
        )

        report_df = build_data_quality_report(silver_df=silver_df)
        report_path = write_quality_report_csv(report_df=report_df, report_path=self.config.paths.quality_report_path)

        summary = {
            "silver_rows": silver_df.count(),
            "quality_report_path": report_path,
            "schema_evolution": {
                "silver": silver_evolution.to_dict(),
            },
        }
        logger.info("Silver stage completed summary=%s", summary)
        return summary


class GoldRunner:
    """Builds analyst-facing Gold summary and detail datasets from Silver."""

    def __init__(self, spark: SparkSession, config: PipelineConfig) -> None:
        self.spark = spark
        self.config = config

    def run(self) -> dict:
        if not self.spark.catalog.tableExists(self.config.tables.silver_table):
            summary = {
                "status": "skipped",
                "reason": f"Silver table not found: {self.config.tables.silver_table}",
                "gold_summary_rows": 0,
                "gold_detail_rows": 0,
            }
            logger.warning("Gold stage skipped summary=%s", summary)
            return summary

        silver_df = self.spark.table(self.config.tables.silver_table)

        gold_summary_df = build_gold_summary_df(silver_df)
        gold_summary_output_df, summary_evolution = evolve_and_align(
            spark=self.spark,
            table_name=self.config.tables.gold_summary_table,
            df=gold_summary_df,
            policy=self.config.schema_evolution,
        )
        write_to_iceberg(
            gold_summary_output_df,
            table_name=self.config.tables.gold_summary_table,
            mode="merge",
            merge_keys=["sensor_id", "reading_type", "event_date"],
            partition_columns=["event_date", "sensor_id"],
            compression_codec="snappy",
        )

        gold_detail_df = build_gold_detail_df(silver_df)
        gold_detail_output_df, detail_evolution = evolve_and_align(
            spark=self.spark,
            table_name=self.config.tables.gold_detail_table,
            df=gold_detail_df,
            policy=self.config.schema_evolution,
        )
        write_to_iceberg(
            gold_detail_output_df,
            table_name=self.config.tables.gold_detail_table,
            mode="merge",
            merge_keys=["record_hash"],
            partition_columns=["event_date", "sensor_id"],
            compression_codec="snappy",
        )

        summary = {
            "gold_summary_rows": gold_summary_df.count(),
            "gold_detail_rows": gold_detail_df.count(),
            "schema_evolution": {
                "gold_summary": summary_evolution.to_dict(),
                "gold_detail": detail_evolution.to_dict(),
            },
        }
        logger.info("Gold stage completed summary=%s", summary)
        return summary

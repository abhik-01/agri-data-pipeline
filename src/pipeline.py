"""Pipeline entrypoint."""

from __future__ import annotations

import argparse
import json

from src.common.config import load_config
from src.common.logging_utils import setup_logging
from src.common.spark import build_spark_session
from src.ingestion.runner import IngestionRunner
from src.transformation.runner import GoldRunner, SilverRunner


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Agri data pipeline")
    parser.add_argument("--config", default="conf/pipeline.conf", help="Path to pipeline .conf file")
    parser.add_argument(
        "--stage",
        default="all",
        choices=["ingestion", "silver", "gold", "all"],
        help="Pipeline stage to run",
    )
    parser.add_argument("--log-level", default="INFO", help="Logging level")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    setup_logging(args.log_level)

    config = load_config(args.config)
    spark = build_spark_session(config.spark)
    try:
        summary: dict[str, dict] = {}
        if args.stage == "ingestion":
            summary["ingestion"] = IngestionRunner(spark=spark, config=config).run()
        elif args.stage == "silver":
            summary["silver"] = SilverRunner(spark=spark, config=config).run()
        elif args.stage == "gold":
            summary["gold"] = GoldRunner(spark=spark, config=config).run()
        else:
            summary["ingestion"] = IngestionRunner(spark=spark, config=config).run()
            summary["silver"] = SilverRunner(spark=spark, config=config).run()
            summary["gold"] = GoldRunner(spark=spark, config=config).run()

        print(json.dumps(summary, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

# AGENTS.md

## Scope
This file defines how coding agents should work in this repository.
It is focused on safe, reproducible changes to the agri data pipeline.

## Project Purpose
This project is a medallion-style data pipeline for agricultural sensor data:
1. Ingestion from raw parquet into Bronze and Quarantine.
2. Transformation from Bronze to Silver.
3. Aggregation from Silver to Gold summary and Gold detail.

## Repository Layout
Key paths:
1. `src/` pipeline logic.
2. `conf/pipeline.conf` runtime config.
3. `data/raw` input files.
4. `data/processed` Iceberg warehouse output.
5. `data/checkpoints/ingestion_ledger.json` idempotency ledger.
6. `data/metrics` run summaries.
7. `tests/` unit and integration tests.

## Canonical Run Commands
Run full pipeline:
1. `docker compose up --abort-on-container-exit`

Rebuild image:
1. `docker compose build`

Run a specific stage:
1. `docker compose run --rm spark-pipeline --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.2 --conf spark.sql.legacy.parquet.nanosAsLong=true --conf spark.sql.parquet.datetimeRebaseModeInRead=CORRECTED src/pipeline.py --config conf/pipeline.conf --stage ingestion`
2. Replace `ingestion` with `silver`, `gold`, or `all` as needed.

Run tests:
1. `pytest -q`

## Data Contracts and Expectations
Expected core input columns:
1. `sensor_id`
2. `timestamp`
3. `reading_type`
4. `value`
5. `battery_level`

Expected table names from config:
1. `local.agri.bronze_sensor_readings`
2. `local.agri.quarantine_sensor_readings`
3. `local.agri.silver_sensor_readings`
4. `local.agri.gold_sensor_metrics_summary`
5. `local.agri.gold_sensor_metrics_detail`

## Agent Change Rules
1. Keep changes minimal and scoped to the task.
2. Do not modify sample raw input files unless explicitly asked.
3. Do not delete checkpoints, metrics, or processed data unless explicitly asked.
4. Preserve idempotency behavior and schema evolution behavior.
5. Keep Spark/Iceberg compatibility settings intact unless replacing with an equivalent tested approach.
6. If updating parsing/validation logic, verify downstream impact on Bronze, Silver, and Gold.

## Required Validation Before Completion
For pipeline-impacting changes, validate all of the following:
1. Pipeline command runs without crash.
2. Ingestion summary reports expected `files_read`, `records_valid`, and `records_invalid`.
3. `data/processed/agri` contains expected layer folders.
4. Stage skip behavior remains correct when prerequisite table is missing.
5. Relevant tests pass or failures are clearly explained.

## Known Pitfalls
1. Parquet nanosecond timestamps can fail in Spark without compatibility settings.
2. Over-escaped regex in timestamp parsing can classify all rows as `invalid_timestamp`.
3. Corrupted checkpoint JSON can cause ingestion startup failure.
4. Running stage-specific commands can make it appear that downstream layers are missing.

## Troubleshooting Quick Guide
If data only appears in Quarantine:
1. Check ingestion metrics for `records_valid` and `records_invalid`.
2. Check timestamp parsing and validation rules.

If Silver/Gold are missing:
1. Confirm stage was `all` or run Silver/Gold explicitly.
2. Confirm Bronze table exists.

If local notebook Spark on Windows fails with Hadoop home errors:
1. Prefer running notebook inside a Dev Container (Linux environment).

## Definition of Done
A change is done when:
1. Code is updated and consistent with existing style.
2. Pipeline behavior is verified for the affected path.
3. Outputs and logs support the intended result.
4. Any remaining risk or manual step is explicitly documented.

# Agricultural Sensor Data Pipeline

## Overview

A production-grade, medallion-architecture ETL pipeline that ingests raw agricultural sensor readings and transforms them into analysis-ready datasets. Built for scalability, idempotency, and data quality assurance.

**Key Capabilities:**
- **Fault-tolerant ingestion** with file-level fingerprinting and duplicate detection
- **Multi-stage validation** with quality routing (valid → Bronze, invalid → Quarantine)
- **Incremental processing** via checkpoint ledger preventing duplicate work
- **Schema evolution** supporting new sensor types and reading types
- **Data quality metrics** for anomaly detection and data health monitoring
- **Iceberg tables** for ACID properties, time travel, and schema management

## Architecture

### High-Level Pipeline Flow

```
                        ┌─────────────────────────┐
                        │     Raw Sensor Data     │
                        │  data/raw/*.parquet     │
                        └────────────┬────────────┘
                                     │
                        ┌────────────▼────────────┐
                        │  File Discovery         │
                        │  Glob + fingerprinting  │
                        └────────────┬────────────┘
                                     │
                        ┌────────────▼────────────┐
                        │  Checkpoint Validation  │
                        │  Skip if already        │
                        │  processed              │
                        └────────────┬────────────┘
                                     │
                        ┌────────────▼────────────┐
                        │  Parse Normalize        │
                        │  Schema + Timestamp     │
                        └────────────┬────────────┘
                                     │
                        ┌────────────▼────────────┐
                        │  Add Audit Columns      │
                        │  run_id, record_hash    │
                        └────────────┬────────────┘
                                     │
                    ┌────────────────▼─────────────────────┐
                    │            Data Quality              │
                    │             Validation               │
                    └──┬────────────────────────────────┬──┘
                       │                                │
               ┌───────▼──────┐               ┌─────────▼──────────┐
               │    VALID     │               │      INVALID       │
               └───────┬──────┘               └─────────────┬──────┘
                       │                                    │
               ┌───────▼──────┐                             │
               │ Deduplication│                             │
               └──────┬───────┘                             │
                      │                                     │
           ┌──────────▼──────────┐                          │
           │                     │                          │
           │   BRONZE LAYER      │                          │
           │                     │                          │
           └─────────┬───────────┘                          │
                     │                                      │
                     │                         ┌────────────▼─────────────┐
        ┌────────────▼────────────┐            │  Quarantine Processing   │
        │ Silver Transforms       │            │  (hash, deduplicate)     │
        │ Clean, impute, enrich   │            └─────────────┬────────────┘
        └────────────┬────────────┘                          │           
                     │                          ┌────────────▼────────────┐
                     │                          │    QUARANTINE LAYER     │
        ┌────────────▼────────────┐             └────────────┬────────────┘
        │      SILVER LAYER       │                          │
        └────────────┬────────────┘                          │
                     │                          ┌────────────▼────────────┐
                     │                          │     Checkpoint Store    │
        ┌────────────▼────────────┐             │  Update ledger.json     │
        │    Gold Aggregations    │             │  Mark status=success    │
        │     Summary & Detail    │             └─────────────────────────┘
        └───┬─────────────────┬───┘                            
            │                 │           
  ┌─────────▼───────┐  ┌──────▼────────┐                        
  │   Gold Summary  │  │  Gold Detail  │            
  │ Daily by sensor │  │ 7-day rolling │                         
  └─────────────────┘  │    metrics    │            
                       └───────────────┘
```

### Ingestion Layer (Detailed Process)

```
         ┌──────────────────────────┐
         │  Raw Parquet Files       │
         │  data/raw/YYYY-MM-DD.par │
         └────────────┬─────────────┘
                      │
         ┌────────────▼─────────────┐
         │  File Discovery          │
         │  Glob & fingerprinting   │
         └────────────┬─────────────┘
                      │
         ┌────────────▼─────────────┐
         │  Checkpoint Lookup       │
         │  Check ledger for hash   │
         └──┬────────────────────┬──┘
            │                    │
       ┌────▼──────┐   ┌─────────▼────────┐
       │ Already   │   │    New File      │
       │ Processed │   └─────────┬────────┘
       │ (Skip)    │             │
       └──┬────────┘             │
          │                      │
          │               ┌──────▼────────────┐
          │               │   Read Parquet    │
          │               │  Load DataFrame   │
          │               └─────────┬─────────┘
          │                         │
          │               ┌─────────▼──────────┐
          │               │  Schema Validation │
          │               │   Normalize types  │
          │               └─────────┬──────────┘
          │                         │
          │                ┌────────▼──────────┐
          │                │     Timestamp     │
          │                │     Normalize     │
          │                │ 4 formats→ISO8601 │
          │                └────────┬──────────┘
          │                         │
          │                ┌────────▼──────────┐
          │                │  Audit Columns    │
          │                │  run_id, hash     │
          │                └────────┬──────────┘
          │                         │
          │                ┌────────▼───────────────────┐
          │                │  5 Quality Rules Checks    │
          │                │   sensor_id not null       │
          │                │   reading_type not null    │
          │                │   timestamp valid          │
          │                │   value not null           │
          │                │   battery in range         │
          │                └────────────────┬───────────┘
          │                                 │
          │                    ┌────────────▼───────────┐
          │                    │      All Pass?         │
          │                    └──┬──────────────────┬──┘
     ┌────▼──────┐                │                  │
     │ Skip File │            ┌───▼─────┐     ┌──────▼────────┐
     │   Mark    │            │  Valid  │     │    Invalid    │
     │ Duplicate │            └───┬─────┘     │ (error_reason)│
     └───────────┘                │           │               │
                           ┌──────▼────────┐  └────────┬──────┘
                           │ Deduplication │  ┌────────▼───────────┐
                           │    Drop by    │  │  Quarantine Hash   │
                           │  record_hash  │  │      SHA256        │
                           └───────┬───────┘  └──────────┬─────────┘
                                   │                     │
                        ┌──────────▼─────────┐  ┌────────▼──────────┐
                        │ Check Bronze Table │  │    Deduplicate    │
                        │  Skip if exist     │  │    Quarantine     │
                        └────────┬───────────┘  └────────┬──────────┘
                                 │                       │
                        ┌────────▼───────────┐  ┌────────▼──────────────┐
                        │  Write to Iceberg  │  │  Append to Iceberg    │
                        │    Bronze Table    │  │   Quarantine Table    │
                        └────────┬───────────┘  └────────┬──────────────┘
                                 │                       │
                              ┌──▼───────────────────────▼──┐
                              │      Mark in Checkpoint     │
                              │      status = success       │
                              │      Store metrics          │
                              └─────────────┬───────────────┘
                                            │
                                ┌───────────▼────────────┐
                                │  Write Metrics JSON    │
                                │  ingestion_metrics_    │
                                │    <run_id>.json       │
                                └────────────────────────┘
```

### Transformation Layers (Silver & Gold)

```
           ┌──────────────────────────┐
           │      Bronze Layer        │
           │   Raw validated data     │
           └────────────┬─────────────┘
                        │
           ┌────────────▼─────────────┐
           │      Deduplication       │
           │   Drop by record_hash    │
           └────────────┬─────────────┘
                        │
           ┌────────────▼─────────────┐
           │      Data Cleaning       │
           │   Drop null dimensions   │
           └────────────┬─────────────┘
                        │
           ┌────────────▼─────────────┐
           │      Missing Value       │
           │       Imputation         │
           │  (forward fill / avg)    │
           └────────────┬─────────────┘
                        │
           ┌────────────▼─────────────┐
           │  Outlier Detection       │
           │  Z-score threshold 3.0   │
           └────────────┬─────────────┘
                        │
           ┌────────────▼─────────────┐
           │  Calibration Adjustment  │
           │   Apply sensor offsets   │
           │      from config         │
           └────────────┬─────────────┘
                        │
           ┌────────────▼─────────────┐
           │      Normalization       │
           │     Min-max scaling      │
           │     per sensor_type      │
           └────────────┬─────────────┘
                        │
           ┌────────────▼─────────────┐
           │       Silver Layer       │
           │  Enriched & validated    │
           └───┬──────────────────┬───┘
               │                  │
       ┌───────▼─────┐    ┌───────▼──────────┐
       │   Gold      │    │   Gold Detail    │
       │  Summary    │    │    Preserve      │
       │ Window ops  │    │  full records    │
       └─────┬───────┘    └────────┬─────────┘
             │                     │
     ┌───────▼─────────┐    ┌──────▼──────────┐
     │  Group by       │    │  Add rolling    │
     │  sensor_id,     │    │    metrics      │
     │  reading_type,  │    │   7-day avg     │
     │  event_date     │    └──────┬──────────┘
     └───────┬─────────┘           │
             │               ┌─────▼──────────────┐
     ┌───────▼───────────┐   │   Mark anomalies   │
     │  Calculate        │   │    Anomalous_      │
     │  daily_avg,       │   │   reading flag     │
     │  daily_min,       │   └─────────┬──────────┘
     │  daily_max,       │             │
     │  daily_count      │      ┌──────▼─────────────┐
     └───────┬───────────┘      │   Gold Detail      │
             │                  │  19-column table   │
     ┌───────▼──────────────┐   │  gold_sensor_      │
     │     Gold Summary     │   │  metrics_detail    │
     │    Daily by sensor   │   └────────────────────┘
     └──────────────────────┘
```

## Technology Stack

**Data Processing:** PySpark 3.5.x (distributed compute), Apache Iceberg 1.4.x (ACID tables + schema evolution)

**Storage:** Hadoop-compatible file system (local via Docker), Parquet format with Snappy compression

**Orchestration:** Docker + Docker Compose (containerized reproducibility across environments)

**Testing:** Pytest with integration tests for idempotency and data contracts

**Languages:** Python 3.8+

## Data Architecture & Design Decisions

### Medallion Architecture Justification

The three-layer structure (Bronze → Silver → Gold) provides separation of concerns:

1. **Bronze Layer** - Immutable raw data with full audit trail
   - Preserves all original values and errors for debugging
   - Audit columns (source_file, record_hash, ingest_ts) enable traceability
   - Deduplication at this layer allows downstream confidence in data lineage

2. **Silver Layer** - Conformed, clean data suitable for analytics
   - Normalizes values (outlier correction, calibration adjustments, scaling)
   - Enriches with computed features (anomaly flags, imputed values)
   - Only processed when Bronze exists (prevents empty pipelines)

3. **Gold Layer** - Purpose-built tables for consumption
   - **Summary table**: Daily aggregations by sensor (analytics-ready)
   - **Detail table**: Full-resolution 7-day rolling metrics (supports drill-down queries)
   - Decouples compute from storage (both tables pre-calculated)

### Ingestion Idempotency

File-level fingerprinting (SHA256) ensures:
- **No duplicate processing**: Same file content = skipped regardless of path/name
- **Failure resilience**: Restart doesn't re-process successful files
- **Checkpoint ledger** (JSON) stores per-file state: {path, fingerprint, status, metrics}

**Trade-off**: Requires stateful ledger instead of pure stateless design, but enables exactly-once semantics critical for sensor data.

### Schema Evolution Strategy

Incoming parquet files may have:
- New sensor types (new columns)
- Type changes (string → int)
- Missing columns from older devices

**Approach**: Add-and-cast
- Missing columns auto-added with NULL
- Type promotions (int → double) allowed
- Explicit reject on incompatible types (prevents silent data corruption)
- Evolution events logged in checkpoint metrics

### Data Quality Gates

Five validation rules enforce data contracts before Bronze persistence:

| Rule | Rationale | Action |
|------|-----------|--------|
| Sensor ID required | Dimension key for all analytics | Route to Quarantine + error_reason |
| Reading type required | Distinguishes sensor measurements | Route to Quarantine |
| Timestamp valid | Essential for time-series analysis | Must parse as epoch or ISO8601 |
| Value not null | Metric column | Reject if NULL |
| Battery within range | Device health indicator [0-100%] | Configurable range enforced |

Invalid records flow to **Quarantine table** with `error_reason` field for operational debugging.

### Timestamp Handling

Sensors submit timestamps in 4 different epoch formats (nanos, micros, millis, seconds) plus ISO8601. 

**Normalization**:
1. Detect epoch format via digit count (19-20 = nanos, 16-18 = micros, etc.)
2. Convert to ISO8601 string (sensor_event_timestamp)
3. Parse to timestamp for time-series operations
4. Preserve both formats for lineage

**Note**: Spark parquet nanosecond timestamps require special handling (`spark.sql.legacy.parquet.nanosAsLong=true`)

## Data Contracts

**Input Schema** (from raw parquet):
```
sensor_id (string) - Unique sensor identifier
timestamp (epoch|string) - Device-submitted time
reading_type (string) - Measurement type (e.g., "temperature", "humidity")
value (double) - Sensor reading
battery_level (double) - Device battery percentage
```

**Bronze Output Schema** (12 columns):
All input columns + audit: `raw_timestamp, event_timestamp, run_id, source_file, record_hash, ingest_ts`

**Quarantine Schema** (14 columns):
Input columns + audit + error_reason (comma-separated failure codes)

**Silver Schema** (adds to Bronze):
`value_filled, anomalous_reading, event_timestamp_local, normalized_value, rolling_7d_avg`

**Gold Summary Schema** (7 columns):
`sensor_id, reading_type, event_date, daily_avg, daily_min, daily_max, daily_reading_count`

**Gold Detail Schema** (19 columns):
All Silver columns + aggregation metadata for analytics layer

## Testing Strategy

**Unit Tests** (src/ingestion, src/transformation):
- Config loading and parsing
- Schema normalization and evolution rules
- Timestamp epochs (4 formats) parse correctly
- Quality split logic with all 5 rules

**Integration Tests** (`tests/integration/`):
- End-to-end ingestion: raw file → Bronze → Silver → Gold
- Idempotency: re-running same file doesn't create duplicates
- File-level state machine: started → success → marked complete
- Duplicate fingerprints: second identical file skipped

**Coverage**: Validation rules, deduplication, schema evolution, stage skip guards, checkpoint state transitions

Run: `pytest -q`

## Running the Pipeline

### Quick Start (Full Pipeline)

```bash
docker compose build
docker compose up --abort-on-container-exit
docker compose down
```

This executes all three stages sequentially: ingestion → silver → gold

## Configuration Reference

Main config file: `conf/pipeline.conf` with 7 sections:

| Section | Key Purpose |
|---------|-------------|
| paths | raw_dir, processed_dir, checkpoint_file |
| spark | cores, memory, parallelism settings |
| tables | Iceberg table names (catalog.schema.table) |
| ingestion | file_pattern, bronze_write_mode (merge/append), max_invalid_pct tolerance |
| validation | battery_min/max, missing_value_strategy (drop/impute) |
| transformation | outlier_z_threshold, calibration_offsets per sensor type, range_limits |
| schema_evolution | add_columns (allow/ignore), cast_types (promote/reject) policies |

All values are type-checked on load; config parse failures fail-fast with detailed error messages.

## Design Patterns & Architectural Decisions

### Incremental Processing Without Dependency on Orchestration

**Challenge**: ETL pipelines often depend on external schedulers (Airflow, Cron) for idempotency. 

**Solution**: Checkpoint-driven, self-contained batches
- Each ingestion run discovers files and checks checkpoint before processing
- No external state or scheduling system required
- Supports both scheduled runs (Airflow) and ad-hoc reruns

### Quality Routing vs. Error Handling

**Why we route invalid data to Quarantine instead of rejecting**:
1. **Observability**: Invalid records are persisted + queryable for debugging
2. **Operational**: Can analyze why devices send invalid data (e.g., low battery trend, timestamp drift)
3. **Historical**: Maintains audit trail of all ingestion attempts
4. **Flexibility**: Downstream can re-validate or apply corrective rules

**Trade-off**: Requires quarantine table maintenance; full invalid dataset stored.

### Deduplication at Multiple Stages

- **Bronze**: Drop-duplicates by record_hash (after normalization)
- **Quarantine**: Drop-duplicates by quarantine_hash (hash of record_hash + error + source_file)
- **Rationale**: Prevents duplicate corrections or error re-reporting in analytics

### Schema Evolution as First-Class Behavior

Rather than rejecting new sensor types, we:
1. Detect missing columns and add with NULL
2. Attempt type promotions (int → double)
3. Log evolution events per-file in checkpoint metrics

**Benefit**: Pipeline scales to new devices without code changes. **Cost**: Must monitor evolution logs for unexpected schema drift.

### Iceberg Write Modes

- **Bronze**: Merge mode (upsert by record_hash) - Prevents duplicate records even if same file reprocessed
- **Silver/Gold**: Append mode (fresh write each run) - Allows complete refreshes of aggregations
- **Quarantine**: Append mode (preserves all error history)

## Scalability Considerations

### Distributed Processing
- DataFrame operations distributed across Spark executors (configurable parallelism)
- Shuffle on sensor_id during Silver aggregations (window functions)
- Iceberg Parquet storage supports efficient filtering by partition pruning (not currently partitioned; could be by date)

### Checkpoint Scaling
- Checkpoint ledger is JSON file (single-threaded writes)
- Works for thousands of files per run, but at scale (millions)

### Storage
- Snappy compression reduces raw → processed by ~60%
- Iceberg maintains manifest files for efficient metadata queries

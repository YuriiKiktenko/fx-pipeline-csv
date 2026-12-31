-- BigQuery datasets and base tables required by the pipeline.
--
-- Names contain no project ID: the target project must be passed explicitly.
-- Run through scripts/setup_bq_schema.sh, not directly.
--
-- Safe to rerun: existing objects are kept. IF NOT EXISTS does not update an
-- existing object whose definition differs; the script reports such objects.
--
-- scripts/lib/compare_bq_schema.py also reads this file as the expected
-- schema. Keep it to CREATE SCHEMA and CREATE TABLE statements.
--
-- Not listed here because they are created at run time:
--   fx_raw_snapshots.*, fx_raw.*, fx_stage.*  by the Airflow DAG
--   fx_dbt.*                                  by dbt

-- Datasets

CREATE SCHEMA IF NOT EXISTS fx_raw_snapshots OPTIONS (location = 'europe-west1', max_time_travel_hours = 168);
CREATE SCHEMA IF NOT EXISTS fx_raw OPTIONS (location = 'europe-west1', max_time_travel_hours = 168);
CREATE SCHEMA IF NOT EXISTS fx_stage OPTIONS (location = 'europe-west1');
CREATE SCHEMA IF NOT EXISTS fx_core OPTIONS (location = 'europe-west1');
CREATE SCHEMA IF NOT EXISTS fx_meta OPTIONS (location = 'europe-west1');
CREATE SCHEMA IF NOT EXISTS fx_dbt OPTIONS (location = 'europe-west1');

-- One row per ingested ZIP snapshot. The CSV columns stay NULL until the
-- extract step fills them.
CREATE TABLE IF NOT EXISTS fx_meta.fx_ingestion_log (
  hash_id STRING,
  gcs_zip_uri STRING,
  zip_size INT64,
  ingested_at TIMESTAMP,
  gcs_csv_uri STRING,
  csv_size INT64,
  unpacked_at TIMESTAMP
);

-- One row per loaded rate_date, used by the data quality checks.
CREATE TABLE IF NOT EXISTS fx_meta.fx_core_meta (
  rate_date DATE NOT NULL,
  run_type STRING NOT NULL,
  hash_id STRING NOT NULL,
  row_count INT64 NOT NULL,
  currency_count INT64 NOT NULL,
  rates ARRAY<STRUCT<currency STRING, rate NUMERIC>>,
  required_curr ARRAY<STRING>,
  inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

-- Differences between stage and core. One side is NULL when the row is
-- missing there: core for late_insert, stage for core_extra.
CREATE TABLE IF NOT EXISTS fx_meta.fx_late_data_diff (
  check_date DATE NOT NULL,
  lookback_date DATE NOT NULL,
  rate_date DATE NOT NULL,
  currency STRING NOT NULL,
  stage_hash_id STRING,
  core_hash_id STRING,
  stage_rate NUMERIC,
  core_rate NUMERIC,
  diff_type STRING NOT NULL,
  detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE_TRUNC(check_date, MONTH)
CLUSTER BY rate_date, currency;

-- Core fact table: one row per rate_date and currency.
-- Every query must filter by rate_date.
CREATE TABLE IF NOT EXISTS fx_core.fx_core_daily (
  rate_date DATE NOT NULL,
  currency STRING NOT NULL,
  rate NUMERIC NOT NULL,
  hash_id STRING NOT NULL,
  loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE_TRUNC(rate_date, MONTH)
CLUSTER BY currency
OPTIONS (require_partition_filter = TRUE);

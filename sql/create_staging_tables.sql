-- =============================================================================
-- create_staging_tables.sql
-- Note: Staging models are materialised as VIEWs by dbt, so this script only
-- creates the supplementary tables that sit alongside the dbt-managed views.
-- =============================================================================

USE DATABASE financial_pipeline;
USE SCHEMA STAGING;

-- The stg_transactions, stg_merchants, and stg_customers views are created
-- and managed entirely by dbt (dbt run --select staging).
-- Run `dbt run --select staging` to create them.

-- ---------------------------------------------------------------------------
-- Checkpoint table: tracks which source files have been fully processed
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS STAGING.file_load_log (
    log_id              NUMBER AUTOINCREMENT PRIMARY KEY,
    source_file         VARCHAR(255)        NOT NULL    COMMENT 'Original filename from the landing zone',
    file_type           VARCHAR(50)         NOT NULL    COMMENT 'transactions | merchants | customers',
    rows_loaded         INTEGER             NOT NULL    DEFAULT 0,
    rows_rejected       INTEGER             NOT NULL    DEFAULT 0,
    load_status         VARCHAR(20)         NOT NULL    COMMENT 'success | partial | failed',
    loaded_at           TIMESTAMP_NTZ       DEFAULT CURRENT_TIMESTAMP(),
    execution_date      DATE                            COMMENT 'Airflow logical execution date'
)
COMMENT = 'Audit log of all batch file loads into the RAW layer';

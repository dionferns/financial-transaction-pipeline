-- =============================================================================
-- create_quality_tables.sql
-- DDL for data quality result persistence and alerting metadata.
-- =============================================================================

USE DATABASE financial_pipeline;
USE SCHEMA ANALYTICS;

-- ---------------------------------------------------------------------------
-- data_quality_results: persisted outcome of every check run
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ANALYTICS.data_quality_results (
    result_id           NUMBER AUTOINCREMENT PRIMARY KEY,
    check_name          VARCHAR(100)        NOT NULL    COMMENT 'Unique identifier of the check',
    table_name          VARCHAR(200)        NOT NULL    COMMENT 'Fully-qualified table that was checked',
    measured_value      FLOAT                           COMMENT 'Scalar value returned by the check SQL',
    passed              BOOLEAN             NOT NULL    COMMENT 'TRUE if the check passed its threshold',
    severity            VARCHAR(20)         NOT NULL    COMMENT 'critical | warning',
    description         VARCHAR(500)        NOT NULL    COMMENT 'Human-readable description of the check',
    executed_at         TIMESTAMP_NTZ       DEFAULT CURRENT_TIMESTAMP(),
    execution_date      DATE                NOT NULL    COMMENT 'Business date the check applies to',
    error_message       VARCHAR(1000)                   COMMENT 'Set if the check SQL raised an exception',
    correlation_id      VARCHAR(64)                     COMMENT 'Run-level tracing ID'
)
COMMENT = 'Persisted results of all data quality checks across every pipeline run'
CLUSTER BY (execution_date, passed);

-- ---------------------------------------------------------------------------
-- pipeline_run_log: high-level summary of each end-to-end pipeline execution
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ANALYTICS.pipeline_run_log (
    run_id              NUMBER AUTOINCREMENT PRIMARY KEY,
    dag_id              VARCHAR(100)        NOT NULL,
    dag_run_id          VARCHAR(200)        NOT NULL    COMMENT 'Airflow dag_run_id for cross-system correlation',
    execution_date      DATE                NOT NULL,
    status              VARCHAR(20)         NOT NULL    COMMENT 'running | success | failed',
    rows_ingested       INTEGER             DEFAULT 0,
    checks_passed       INTEGER             DEFAULT 0,
    checks_failed       INTEGER             DEFAULT 0,
    started_at          TIMESTAMP_NTZ,
    completed_at        TIMESTAMP_NTZ,
    correlation_id      VARCHAR(64)
)
COMMENT = 'One row per end-to-end pipeline run for operational monitoring';

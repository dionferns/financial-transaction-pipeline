-- =============================================================================
-- create_schemas.sql
-- Sets up the three-layer schema architecture in Snowflake.
-- Run this once during environment provisioning.
-- =============================================================================

-- Warehouse
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
    WITH WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND = 120
    AUTO_RESUME = TRUE
    COMMENT = 'Default warehouse for the financial transaction pipeline';

-- Database
CREATE DATABASE IF NOT EXISTS financial_pipeline
    COMMENT = 'Financial transaction data pipeline — all layers';

USE DATABASE financial_pipeline;

-- Landing layer: raw, unvalidated data from ingestion
CREATE SCHEMA IF NOT EXISTS RAW
    COMMENT = 'Raw data as landed from the FastAPI ingestion service and batch files. No transformations applied.';

-- Cleaned / typed data produced by dbt staging models
CREATE SCHEMA IF NOT EXISTS STAGING
    COMMENT = 'Cleaned and type-cast views produced by dbt staging models. One-to-one with RAW tables.';

-- Analytics-ready mart tables produced by dbt mart models
CREATE SCHEMA IF NOT EXISTS ANALYTICS
    COMMENT = 'Aggregated and enriched mart tables ready for BI tooling and reporting.';

-- Role
CREATE ROLE IF NOT EXISTS TRANSFORM_ROLE;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE TRANSFORM_ROLE;
GRANT USAGE ON DATABASE financial_pipeline TO ROLE TRANSFORM_ROLE;
GRANT ALL PRIVILEGES ON SCHEMA RAW       TO ROLE TRANSFORM_ROLE;
GRANT ALL PRIVILEGES ON SCHEMA STAGING   TO ROLE TRANSFORM_ROLE;
GRANT ALL PRIVILEGES ON SCHEMA ANALYTICS TO ROLE TRANSFORM_ROLE;

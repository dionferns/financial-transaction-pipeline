-- =============================================================================
-- create_raw_tables.sql
-- DDL for all tables in the RAW schema (landing layer).
-- Tables here are append-only; no transformations are applied.
-- =============================================================================

USE DATABASE financial_pipeline;
USE SCHEMA RAW;

-- ---------------------------------------------------------------------------
-- raw_transactions: one row per transaction event from any ingestion source
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS RAW.raw_transactions (
    transaction_id      VARCHAR(36)         NOT NULL    COMMENT 'UUID4 from the payment processor',
    customer_id         VARCHAR(64)         NOT NULL    COMMENT 'Reference to the customer account',
    merchant_id         VARCHAR(64)                     COMMENT 'Null for peer-to-peer transactions',
    transaction_type    VARCHAR(20)         NOT NULL    COMMENT 'purchase | refund | transfer | withdrawal | deposit',
    amount              VARCHAR(30)         NOT NULL    COMMENT 'Raw string to preserve precision across sources',
    currency            VARCHAR(3)          NOT NULL    COMMENT 'ISO 4217 currency code',
    status              VARCHAR(20)         NOT NULL    COMMENT 'pending | authorised | settled | declined | reversed',
    timestamp           VARCHAR(50)         NOT NULL    COMMENT 'UTC ISO-8601 timestamp from the processor',
    description         VARCHAR(500)                    COMMENT 'Free-text description from the processor',
    card_last_four      VARCHAR(4)                      COMMENT 'Last four digits of the card used',
    ip_address          VARCHAR(45)                     COMMENT 'Client IP at time of authorisation',
    device_fingerprint  VARCHAR(128)                    COMMENT 'Hashed device identifier',
    is_flagged          BOOLEAN             DEFAULT FALSE COMMENT 'Set to TRUE by the processor for pre-flagged events',
    metadata            VARCHAR(2000)                   COMMENT 'JSON key-value pairs from the processor',
    correlation_id      VARCHAR(64)                     COMMENT 'End-to-end tracing ID',
    _loaded_at          TIMESTAMP_NTZ       DEFAULT CURRENT_TIMESTAMP() COMMENT 'Pipeline ingestion timestamp',
    _source_file        VARCHAR(255)                    COMMENT 'Source filename (null for real-time events)'
)
COMMENT = 'Raw financial transaction events — all sources, append-only';

-- ---------------------------------------------------------------------------
-- raw_merchants: merchant reference data from onboarding / batch uploads
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS RAW.raw_merchants (
    merchant_id         VARCHAR(64)         NOT NULL    COMMENT 'Unique merchant identifier',
    merchant_name       VARCHAR(255)        NOT NULL    COMMENT 'Registered merchant trading name',
    category_code       VARCHAR(10)                     COMMENT 'ISO 18245 Merchant Category Code',
    country_code        VARCHAR(2)                      COMMENT 'ISO 3166-1 alpha-2 country code',
    onboarded_at        VARCHAR(50)                     COMMENT 'Onboarding date from the CRM',
    _loaded_at          TIMESTAMP_NTZ       DEFAULT CURRENT_TIMESTAMP(),
    _source_file        VARCHAR(255)
)
COMMENT = 'Raw merchant reference data';

-- ---------------------------------------------------------------------------
-- raw_customers: customer reference data from the CRM system
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS RAW.raw_customers (
    customer_id         VARCHAR(64)         NOT NULL    COMMENT 'Unique customer identifier',
    first_name          VARCHAR(100),
    last_name           VARCHAR(100),
    email               VARCHAR(320)        NOT NULL    COMMENT 'Primary contact email',
    country_code        VARCHAR(2)                      COMMENT 'ISO 3166-1 alpha-2 country of registration',
    created_at          VARCHAR(50)                     COMMENT 'Account creation timestamp from the CRM',
    _loaded_at          TIMESTAMP_NTZ       DEFAULT CURRENT_TIMESTAMP(),
    _source_file        VARCHAR(255)
)
COMMENT = 'Raw customer reference data';

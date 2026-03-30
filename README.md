# Financial Transaction Data Pipeline

A production-grade data engineering pipeline that ingests real-time and batch financial transaction data from multiple sources, transforms and enriches it with dbt, runs automated data quality checks, and loads analytics-ready tables into Snowflake. Orchestrated end-to-end with Apache Airflow.

---

## Architecture

```mermaid
flowchart TD
    subgraph Ingestion
        A1[Payment Processor\nReal-Time Events] -->|POST /transactions| B1[FastAPI\nIngestion API]
        A2[Merchant Settlement\nCSV / Parquet Files] -->|POST /batch-upload\nor file drop| B1
        B1 -->|Append rows| C1[(Snowflake\nRAW Layer)]
        B1 -->|Write files| C2[Landing Zone\nlocal / S3]
    end

    subgraph Orchestration - Apache Airflow
        D1[DAG: daily_batch_ingestion\n06:00 UTC] -->|Reads landing zone| C2
        D1 -->|Loads raw tables| C1
        D2[DAG: transformation_pipeline\n08:00 UTC] -->|Waits for D1| D1
        D2 -->|dbt run| E1
        D3[DAG: data_quality_checks\n10:00 UTC] -->|Waits for D2| D2
        D3 -->|SQL checks| C3
    end

    subgraph Transformation - dbt
        E1[Staging Models\nstg_transactions\nstg_merchants\nstg_customers] --> E2
        E2[Intermediate Models\nint_enriched_transactions\nint_flagged_transactions] --> E3
        E3[Mart Models\nfct_transactions\ndim_merchants\ndim_customers\nagg_daily_merchant_volume\nagg_customer_spending]
    end

    subgraph Snowflake
        C1[(RAW Schema\nraw_transactions\nraw_merchants\nraw_customers)]
        C3[(ANALYTICS Schema\nfct_transactions\nagg_ tables\ndata_quality_results)]
    end

    E3 --> C3
    D3 --> C3
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion API | FastAPI, Pydantic v2, Uvicorn |
| Batch Ingestion | pandas, PyArrow |
| Object Storage | AWS S3 (local filesystem fallback for dev) |
| Orchestration | Apache Airflow 2.9 (TaskFlow API) |
| Transformation | dbt-core 1.8, dbt-snowflake |
| Data Warehouse | Snowflake (RAW → STAGING → ANALYTICS) |
| Connectivity | snowflake-connector-python, SQLAlchemy, tenacity |
| Data Quality | SQL-based custom checks, results persisted to Snowflake |
| Alerting | Slack webhook, structured JSON logging |
| Containerisation | Docker, Docker Compose |
| Testing | pytest, pytest-asyncio |

---

## Project Structure

```
financial-transaction-pipeline/
├── src/
│   ├── ingestion/          # FastAPI service, batch loader, Pydantic schemas
│   ├── connectors/         # Snowflake + S3 connectors with retry logic
│   ├── quality/            # SQL check definitions and runner
│   └── utils/              # Structured JSON logging setup
├── dbt/
│   ├── models/
│   │   ├── staging/        # Typed views over RAW tables
│   │   ├── intermediate/   # Enrichment + fraud flag logic (ephemeral)
│   │   └── marts/          # Fact + dimension + aggregate tables
│   ├── tests/              # Singular dbt tests
│   ├── macros/             # Schema name override
│   └── seeds/              # merchant_categories, country_codes
├── airflow/
│   ├── dags/               # daily_batch_ingestion, transformation_pipeline, data_quality_checks
│   └── plugins/            # Slack / SLA alert callbacks
├── sql/                    # DDL scripts for Snowflake provisioning
├── data/sample/            # Realistic sample CSV data
├── tests/                  # pytest unit tests
├── docker-compose.yml
├── Dockerfile.api
└── Dockerfile.airflow
```

---

## Quick Start

### Prerequisites

- Docker and Docker Compose
- A Snowflake account (for full runs; the API and tests work without one)

### 1. Configure environment

```bash
cp .env.example .env
# Fill in SNOWFLAKE_* variables and generate AIRFLOW__CORE__FERNET_KEY:
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 2. Start all services

```bash
docker-compose up -d
```

Services started:
- **Airflow Webserver** → http://localhost:8080 (admin / admin)
- **FastAPI Ingestion API** → http://localhost:8000/docs

### 3. Provision Snowflake (first run only)

```bash
# Run DDL scripts against your Snowflake account
snowsql -a $SNOWFLAKE_ACCOUNT -u $SNOWFLAKE_USER -f sql/create_schemas.sql
snowsql -a $SNOWFLAKE_ACCOUNT -u $SNOWFLAKE_USER -f sql/create_raw_tables.sql
snowsql -a $SNOWFLAKE_ACCOUNT -u $SNOWFLAKE_USER -f sql/create_quality_tables.sql
```

### 4. Seed dbt reference data

```bash
cd dbt && dbt seed --target prod
```

---

## Sending a Transaction Event

```bash
curl -X POST http://localhost:8000/transactions \
  -H "Content-Type: application/json" \
  -H "X-Correlation-ID: my-trace-id-001" \
  -d '{
    "customer_id": "CUST-0001",
    "merchant_id": "MER-0001",
    "transaction_type": "purchase",
    "amount": "47.82",
    "currency": "GBP",
    "description": "Weekly grocery shop"
  }'
```

Expected response:
```json
{
  "transaction_id": "...",
  "status": "pending",
  "correlation_id": "my-trace-id-001",
  "message": "Transaction accepted and queued for processing."
}
```

---

## Uploading a Batch Settlement File

```bash
curl -X POST http://localhost:8000/batch-upload \
  -F "file=@data/sample/transactions_2025_01.csv"
```

Files are written to `./data/landing/<YYYY-MM-DD>/` and picked up by the `daily_batch_ingestion` DAG on its next run.

---

## Triggering a Manual DAG Run

```bash
# Via Airflow CLI inside the container
docker exec -it <airflow-scheduler-container> \
  airflow dags trigger daily_batch_ingestion --conf '{"execution_date": "2025-01-03"}'
```

Or navigate to http://localhost:8080, open the DAG, and click **Trigger DAG**.

---

## dbt Model Lineage

```
RAW.raw_transactions          RAW.raw_merchants      RAW.raw_customers
        │                            │                       │
        ▼                            ▼                       ▼
stg_transactions            stg_merchants            stg_customers
        │                            │                       │
        └──────────────┬─────────────┘───────────────────────┘
                       ▼
             int_enriched_transactions
                       │
                       ▼
             int_flagged_transactions
                       │
          ┌────────────┼───────────────┐
          ▼            ▼               ▼
  fct_transactions  dim_merchants  dim_customers
          │
   ┌──────┴──────┐
   ▼             ▼
agg_daily_     agg_customer_
merchant_      spending
volume
```

---

## Data Quality Checks

Checks are defined in [src/quality/checks.py](src/quality/checks.py) and run by the `data_quality_checks` Airflow DAG after every transformation run.

| Check | Layer | Severity | Description |
|---|---|---|---|
| `raw_transactions_row_count` | RAW | Critical | Minimum row count for the processing date |
| `raw_transactions_no_null_transaction_id` | RAW | Critical | Zero null transaction IDs |
| `raw_transactions_no_negative_amounts` | RAW | Critical | All amounts must be positive |
| `raw_transactions_amount_upper_bound` | RAW | Warning | Unflagged amounts above £1M |
| `stg_transactions_unique_ids` | Staging | Critical | Zero duplicate transaction IDs |
| `stg_transactions_null_customer_id` | Staging | Critical | Null customer_id below 1% |
| `stg_transactions_currency_accepted_values` | Staging | Critical | Only approved ISO 4217 codes |
| `stg_transactions_referential_integrity_merchants` | Staging | Warning | All merchant_ids resolve |
| `fct_transactions_no_future_timestamps` | Analytics | Critical | No future-dated transactions |
| `agg_daily_merchant_volume_freshness` | Analytics | Critical | Aggregate populated for processing date |

Results are persisted to `ANALYTICS.data_quality_results` for historical trending.

---

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `SNOWFLAKE_ACCOUNT` | Yes | Snowflake account identifier |
| `SNOWFLAKE_USER` | Yes | Snowflake username |
| `SNOWFLAKE_PASSWORD` | Yes | Snowflake password |
| `SNOWFLAKE_DATABASE` | Yes | Target database (e.g. `financial_pipeline`) |
| `SNOWFLAKE_WAREHOUSE` | Yes | Virtual warehouse (e.g. `COMPUTE_WH`) |
| `SNOWFLAKE_ROLE` | Yes | Snowflake role (e.g. `TRANSFORM_ROLE`) |
| `AIRFLOW__CORE__FERNET_KEY` | Yes | Airflow encryption key |
| `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` | Yes | Airflow metadata DB connection string |
| `API_SECRET_KEY` | Yes | FastAPI secret key |
| `LANDING_ZONE_PATH` | No | Landing zone directory (default: `./data/landing`) |
| `PROCESSED_ZONE_PATH` | No | Processed file archive (default: `./data/processed`) |
| `SLACK_WEBHOOK_URL` | No | Slack incoming webhook for alerts |
| `ALERT_EMAIL` | No | Email address for Airflow failure alerts |
| `LOG_LEVEL` | No | Logging level (default: `INFO`) |
| `USE_S3` | No | Set `true` to use S3 instead of local filesystem |
| `S3_BUCKET_NAME` | No | S3 bucket name (required if `USE_S3=true`) |

---

## Running Tests

```bash
pip install pytest pytest-asyncio faker
pytest tests/ -v --tb=short
```

---

## Health Check

```bash
curl http://localhost:8000/health
# {"status": "ok"}
```

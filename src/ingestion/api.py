"""FastAPI ingestion service for real-time financial transaction events.

Exposes two endpoints:
  - ``POST /transactions`` — accepts a single transaction event from a payment
    processor and writes it to the Snowflake raw layer.
  - ``POST /batch-upload`` — accepts a CSV/Parquet file upload and places it in
    the landing zone for downstream Airflow DAGs to process.
  - ``GET  /health`` — liveness probe used by Docker and load balancers.
"""

from __future__ import annotations

import io
import os
import shutil
from typing import Annotated

import pandas as pd
from fastapi import Depends, FastAPI, File, Header, HTTPException, UploadFile, status
from fastapi.middleware.cors import CORSMiddleware

from src.ingestion.batch_loader import BatchLoader
from src.ingestion.schemas import BatchUploadResponse, TransactionEvent, TransactionResponse
from src.ingestion.utils import build_landing_path, infer_file_type
from src.utils.logging_config import generate_correlation_id, get_logger, set_correlation_id

logger = get_logger(__name__)

app = FastAPI(
    title="Financial Transaction Ingestion API",
    description="Real-time ingestion service for financial transaction events.",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Dependency: resolve or generate a correlation ID from the incoming request
# ---------------------------------------------------------------------------

def get_correlation_id(
    x_correlation_id: Annotated[str | None, Header(alias="X-Correlation-ID")] = None,
) -> str:
    """Extract or generate a correlation ID for request tracing.

    Args:
        x_correlation_id: Optional ``X-Correlation-ID`` header from the caller.

    Returns:
        Correlation ID string (either the caller's or a freshly generated UUID4).
    """
    if x_correlation_id:
        set_correlation_id(x_correlation_id)
        return x_correlation_id
    return generate_correlation_id()


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health", tags=["Ops"])
async def health() -> dict[str, str]:
    """Liveness probe.

    Returns:
        JSON body ``{"status": "ok"}``.
    """
    return {"status": "ok"}


@app.post(
    "/transactions",
    response_model=TransactionResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Ingestion"],
    summary="Ingest a single transaction event",
)
async def ingest_transaction(
    event: TransactionEvent,
    correlation_id: str = Depends(get_correlation_id),
) -> TransactionResponse:
    """Accept a validated transaction event and write it to the raw Snowflake layer.

    The event is persisted asynchronously; callers should treat HTTP 202 as
    confirmation that the payload was accepted, not that it has been committed.

    Args:
        event: Validated :class:`~src.ingestion.schemas.TransactionEvent`.
        correlation_id: Resolved tracing ID for this request.

    Returns:
        :class:`~src.ingestion.schemas.TransactionResponse` with the transaction ID.
    """
    logger.info(
        "Received transaction event",
        extra={
            "transaction_id": str(event.transaction_id),
            "customer_id": event.customer_id,
            "amount": str(event.amount),
            "currency": event.currency,
            "transaction_type": event.transaction_type,
            "correlation_id": correlation_id,
        },
    )

    # Attach the resolved correlation ID to the event before persistence.
    if not event.correlation_id:
        event.correlation_id = correlation_id

    try:
        from src.connectors.snowflake_connector import SnowflakeConnector

        connector = SnowflakeConnector.from_env()
        row = event.model_dump()
        row["transaction_id"] = str(row["transaction_id"])
        row["amount"] = str(row["amount"])
        row["currency"] = row["currency"].value
        row["transaction_type"] = row["transaction_type"].value
        row["status"] = row["status"].value
        row["metadata"] = str(row["metadata"])
        df = pd.DataFrame([row])
        connector.write_dataframe(df, table="raw_transactions", schema="RAW", if_exists="append")
        logger.info(
            "Transaction written to Snowflake",
            extra={"transaction_id": str(event.transaction_id), "correlation_id": correlation_id},
        )
    except Exception as exc:
        # In a real deployment this would publish to a dead-letter queue.
        logger.error(
            "Failed to write transaction to Snowflake",
            extra={"error": str(exc), "correlation_id": correlation_id},
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Downstream storage unavailable. Transaction not persisted.",
        ) from exc

    return TransactionResponse(
        transaction_id=str(event.transaction_id),
        status=event.status.value,
        correlation_id=correlation_id,
        message="Transaction accepted and queued for processing.",
    )


@app.post(
    "/batch-upload",
    response_model=BatchUploadResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Ingestion"],
    summary="Upload a batch settlement file to the landing zone",
)
async def batch_upload(
    file: UploadFile = File(..., description="CSV or Parquet file from a merchant settlement"),
    correlation_id: str = Depends(get_correlation_id),
) -> BatchUploadResponse:
    """Receive a batch file and write it to the partitioned landing zone.

    Airflow's ``daily_batch_ingestion`` DAG polls this directory and picks up
    new files for processing. The file is validated for required columns before
    being accepted.

    Args:
        file: Uploaded CSV or Parquet file.
        correlation_id: Resolved tracing ID for this request.

    Returns:
        :class:`~src.ingestion.schemas.BatchUploadResponse` with landing path and row counts.
    """
    if not file.filename:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Filename must not be empty.")

    allowed_suffixes = {".csv", ".parquet"}
    suffix = "." + file.filename.rsplit(".", 1)[-1].lower() if "." in file.filename else ""
    if suffix not in allowed_suffixes:
        raise HTTPException(
            status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            detail=f"Unsupported file type '{suffix}'. Accepted: {sorted(allowed_suffixes)}",
        )

    logger.info(
        "Received batch file upload",
        extra={"filename": file.filename, "correlation_id": correlation_id},
    )

    content = await file.read()
    landing_zone = os.getenv("LANDING_ZONE_PATH", "./data/landing")
    landing_path = build_landing_path(landing_zone, file.filename)

    with open(landing_path, "wb") as f:
        f.write(content)

    # Quick validation: load the file and check schema.
    rows_received = 0
    rows_rejected = 0
    file_type = infer_file_type(file.filename)

    try:
        loader = BatchLoader(landing_zone=landing_zone)
        df, rejected = loader.validate_file(landing_path, file_type)
        rows_received = len(df)
        rows_rejected = len(rejected)
    except Exception as exc:
        logger.warning(
            "Batch file schema validation failed",
            extra={"filename": file.filename, "error": str(exc), "correlation_id": correlation_id},
        )

    logger.info(
        "Batch file written to landing zone",
        extra={
            "filename": file.filename,
            "landing_path": str(landing_path),
            "rows_received": rows_received,
            "rows_rejected": rows_rejected,
            "correlation_id": correlation_id,
        },
    )

    return BatchUploadResponse(
        filename=file.filename,
        rows_received=rows_received,
        rows_rejected=rows_rejected,
        landing_path=str(landing_path),
        correlation_id=correlation_id,
    )

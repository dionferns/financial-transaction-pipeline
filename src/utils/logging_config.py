"""Structured JSON logging configuration for the financial transaction pipeline.

Provides a consistent logging setup across all pipeline components, emitting
log records as JSON with correlation IDs for end-to-end request tracing.
"""

import logging
import os
import sys
import uuid
from contextvars import ContextVar
from typing import Any

from pythonjsonlogger import jsonlogger

# Context variable that propagates a correlation ID through async call stacks.
correlation_id_var: ContextVar[str] = ContextVar("correlation_id", default="")


class PipelineJsonFormatter(jsonlogger.JsonFormatter):
    """Custom JSON formatter that injects pipeline-wide metadata into every record."""

    def add_fields(
        self,
        log_record: dict[str, Any],
        record: logging.LogRecord,
        message_dict: dict[str, Any],
    ) -> None:
        super().add_fields(log_record, record, message_dict)
        log_record["service"] = "financial-transaction-pipeline"
        log_record["level"] = record.levelname
        log_record["logger"] = record.name
        correlation_id = correlation_id_var.get("")
        if correlation_id:
            log_record["correlation_id"] = correlation_id


def get_logger(name: str) -> logging.Logger:
    """Return a named logger pre-configured with the pipeline JSON formatter.

    Args:
        name: Logger name — typically ``__name__`` of the calling module.

    Returns:
        A :class:`logging.Logger` instance writing structured JSON to stdout.
    """
    logger = logging.getLogger(name)

    if logger.handlers:
        return logger

    log_level = os.getenv("LOG_LEVEL", "INFO").upper()
    logger.setLevel(getattr(logging, log_level, logging.INFO))

    handler = logging.StreamHandler(sys.stdout)
    formatter = PipelineJsonFormatter(
        fmt="%(asctime)s %(name)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    logger.propagate = False

    return logger


def generate_correlation_id() -> str:
    """Generate a new UUID4 correlation ID and store it in the current context.

    Returns:
        The newly generated correlation ID string.
    """
    cid = str(uuid.uuid4())
    correlation_id_var.set(cid)
    return cid


def set_correlation_id(correlation_id: str) -> None:
    """Set an existing correlation ID on the current context (e.g. from an HTTP header).

    Args:
        correlation_id: A pre-existing correlation ID to propagate.
    """
    correlation_id_var.set(correlation_id)

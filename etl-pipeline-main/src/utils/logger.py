"""Structured logging module for the ETL pipeline."""
import logging
import sys
import json
from datetime import datetime
from typing import Any, Dict


class JSONFormatter(logging.Formatter):
    """Custom JSON formatter for structured logging."""

    def format(self, record: logging.LogRecord) -> str:
        """Format log record as JSON."""
        log_data: Dict[str, Any] = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno,
        }

        # Add exception info if present
        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)

        # Add extra fields
        if hasattr(record, "pipeline"):
            log_data["pipeline"] = record.pipeline
        if hasattr(record, "records_processed"):
            log_data["records_processed"] = record.records_processed
        if hasattr(record, "duration_ms"):
            log_data["duration_ms"] = record.duration_ms

        return json.dumps(log_data)


def setup_logger(name: str, level: str = "INFO", log_format: str = "json") -> logging.Logger:
    """Set up a logger with the specified configuration.

    Args:
        name: Logger name
        level: Log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        log_format: Output format ('json' or 'text')

    Returns:
        Configured logger instance
    """
    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper()))

    # Remove existing handlers
    logger.handlers = []

    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(getattr(logging, level.upper()))

    if log_format.lower() == "json":
        formatter = JSONFormatter()
    else:
        formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )

    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    return logger


class PipelineLogger:
    """Context-aware logger for pipeline operations."""

    def __init__(self, pipeline_name: str, level: str = "INFO"):
        self.pipeline_name = pipeline_name
        self.logger = setup_logger(f"pipeline.{pipeline_name}", level)
        self._start_time = None

    def start_extraction(self, source: str, **kwargs):
        """Log extraction start."""
        self._start_time = datetime.utcnow()
        self.logger.info(
            f"Starting extraction from {source}",
            extra={"pipeline": self.pipeline_name, "phase": "extract", **kwargs}
        )

    def start_transformation(self, record_count: int, **kwargs):
        """Log transformation start."""
        self.logger.info(
            f"Transforming {record_count} records",
            extra={"pipeline": self.pipeline_name, "phase": "transform", "record_count": record_count, **kwargs}
        )

    def start_loading(self, destination: str, **kwargs):
        """Log loading start."""
        self.logger.info(
            f"Loading data to {destination}",
            extra={"pipeline": self.pipeline_name, "phase": "load", **kwargs}
        )

    def complete(self, records_processed: int, **kwargs):
        """Log pipeline completion."""
        duration_ms = 0
        if self._start_time:
            duration_ms = int((datetime.utcnow() - self._start_time).total_seconds() * 1000)

        self.logger.info(
            "Pipeline completed successfully",
            extra={
                "pipeline": self.pipeline_name,
                "records_processed": records_processed,
                "duration_ms": duration_ms,
                **kwargs
            }
        )

    def error(self, message: str, exception: Exception = None, **kwargs):
        """Log pipeline error."""
        self.logger.error(
            message,
            exc_info=exception,
            extra={"pipeline": self.pipeline_name, **kwargs}
        )

    def warning(self, message: str, **kwargs):
        """Log pipeline warning."""
        self.logger.warning(
            message,
            extra={"pipeline": self.pipeline_name, **kwargs}
        )

    def info(self, message: str, **kwargs):
        """Log info message."""
        self.logger.info(
            message,
            extra={"pipeline": self.pipeline_name, **kwargs}
        )

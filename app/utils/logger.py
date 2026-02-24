"""Centralized structured logging configuration.

Provides a configured logger with console and rotating file handlers.
All services should import and use `get_logger()` to ensure consistent
structured logs across the system.
"""
from __future__ import annotations

import logging
import logging.handlers
from logging import LoggerAdapter
from typing import Optional, Any, Dict
from pathlib import Path
from app.config import get_settings


class _StructuredFormatter(logging.Formatter):
    """Custom formatter that properly merges and displays extra fields.
    
    Ensures correlation_id and other extra fields are extracted from the 
    LogRecord and displayed in the output.
    """

    def format(self, record: logging.LogRecord) -> str:
        # Extract correlation_id from record (may have been added by extra dict)
        correlation_id = getattr(record, 'correlation_id', None)
        service = getattr(record, 'service', 'unknown')

        # Build the base timestamp + level + logger name + service + correlation_id
        timestamp = self.formatTime(record, '%Y-%m-%d %H:%M:%S')
        level_name = record.levelname
        logger_name = record.name

        # Format correlation_id field (None should be displayed as such)
        corr_str = f"correlation_id={correlation_id}"

        # Build the base log line
        base_msg = f"{timestamp} {level_name} {logger_name} service={service} {corr_str} {record.getMessage()}"

        # Append any additional extra fields (excluding standard ones)
        standard_attrs = {'message', 'asctime', 'created', 'filename', 'funcName', 
                         'levelname', 'levelno', 'lineno', 'module', 'msecs', 'msg',
                         'name', 'pathname', 'process', 'processName', 'relativeCreated',
                         'thread', 'threadName', 'exc_info', 'exc_text', 'stack_info',
                         'service', 'correlation_id', 'heartbeat', 'error', 'raw'}
        extra_fields = {k: v for k, v in record.__dict__.items() if k not in standard_attrs}
        
        # Add extra fields as structured key=value pairs (but skip very long values)
        for key, val in extra_fields.items():
            if isinstance(val, dict):
                # For dict objects, show a summary (not the full dict to avoid massive logs)
                val_str = f"dict({len(val)} items)"
            elif isinstance(val, (str, int, float, bool, type(None))):
                val_str = str(val)
            else:
                val_str = str(type(val).__name__)
            
            if len(val_str) < 500:  # Only include if reasonable length
                base_msg += f" {key}={val_str}"

        return base_msg


def _make_formatter() -> logging.Formatter:
    """Return the custom structured formatter."""
    return _StructuredFormatter()


class _StructuredLoggerAdapter(LoggerAdapter):
    """Custom LoggerAdapter that properly merges extra fields.
    
    Ensures that extra fields passed to logging calls override the default extra.
    """

    def process(self, msg: str, kwargs: Dict[str, Any]) -> tuple:
        """Merge extra dict properly so passed values override defaults."""
        # Get the extra dict from kwargs (if provided)
        extra = kwargs.pop('extra', {})
        
        # Merge: start with defaults, then override with passed extra
        merged_extra = dict(self.extra)
        merged_extra.update(extra)
        
        # Put merged extra back into kwargs
        kwargs['extra'] = merged_extra
        
        return msg, kwargs


def get_logger(name: str, logfile: Optional[str] = None) -> _StructuredLoggerAdapter:
    """Return a LoggerAdapter with structured fields `service` and `correlation_id`.

    The adapter allows callers to pass `extra` with `correlation_id` and other
    structured fields; `service` is populated from settings automatically.
    """
    settings = get_settings()
    level = getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO)

    logger = logging.getLogger(name)
    logger.setLevel(level)
    if not logger.handlers:
        formatter = _make_formatter()

        # Console handler
        ch = logging.StreamHandler()
        ch.setFormatter(formatter)
        logger.addHandler(ch)

        # Rotating file handler — use project-relative absolute path so mounts
        # and working directories don't affect where logs are created.
        project_root = Path(__file__).resolve().parents[2]
        logs_dir = project_root / "logs"
        logs_dir.mkdir(parents=True, exist_ok=True)
        logfile_path = logfile or logs_dir / f"{name}.log"
        fh = logging.handlers.RotatingFileHandler(
            str(logfile_path), maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8"
        )
        fh.setFormatter(formatter)
        logger.addHandler(fh)

        logger.propagate = False

    # Provide default extra fields
    extra: Dict[str, Any] = {"service": settings.SERVICE_NAME, "correlation_id": None}
    return _StructuredLoggerAdapter(logger, extra)

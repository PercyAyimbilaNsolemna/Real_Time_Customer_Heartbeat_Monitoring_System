"""Data cleaning and quality checks for heartbeat records.

Provides robust, defensive cleaning functions that enforce types,
normalize timestamps, validate UUIDs, and ensure heart_rate is numeric
and reasonable before messages are emitted to Kafka or inserted to DB.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Dict

from app.utils.logger import get_logger

logger = get_logger("cleaning")


class DataQualityError(ValueError):
    pass


def _ensure_uuid(val: Any, field: str, correlation_id: str = None) -> str:
    """Validate and normalize a UUID field."""
    try:
        u = uuid.UUID(str(val))
        logger.info(f"UUID validation passed for {field}", extra={"field": field, "value": str(u), "correlation_id": correlation_id})
        return str(u)
    except Exception as e:
        logger.error(f"UUID validation failed for {field}", extra={"field": field, "value": str(val), "error": str(e), "correlation_id": correlation_id})
        raise DataQualityError(f"{field} is not a valid UUID: {val}")


def _ensure_timestamp_iso(val: Any, field: str, correlation_id: str = None) -> str:
    """Parse and normalize timestamp to ISO format in UTC."""
    logger.info(f"Parsing timestamp for {field}", extra={"field": field, "raw_value": str(val)[:100], "correlation_id": correlation_id})
    if isinstance(val, datetime):
        dt = val
    else:
        try:
            # accept strings, attempt to parse
            dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
            logger.info(f"Parsed ISO timestamp for {field}", extra={"field": field, "parsed": dt.isoformat(), "correlation_id": correlation_id})
        except Exception as e:
            logger.error(f"Timestamp parsing failed for {field}", extra={"field": field, "value": str(val)[:100], "error": str(e), "correlation_id": correlation_id})
            raise DataQualityError(f"{field} is not a valid ISO timestamp: {val}")

    # normalize to UTC ISO format
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt = dt.astimezone(timezone.utc)
    logger.info(f"Normalized timestamp to UTC", extra={"field": field, "normalized": dt.isoformat(), "correlation_id": correlation_id})
    return dt.isoformat()


def _ensure_int(val: Any, field: str, min_value: int = 0, max_value: int = 300, correlation_id: str = None) -> int:
    """Parse integer and validate bounds."""
    try:
        iv = int(val)
        logger.info(f"Parsed integer for {field}", extra={"field": field, "value": iv, "correlation_id": correlation_id})
    except Exception as e:
        logger.error(f"Integer parsing failed for {field}", extra={"field": field, "raw_value": str(val), "error": str(e), "correlation_id": correlation_id})
        raise DataQualityError(f"{field} is not an integer: {val}")

    if iv < min_value or iv > max_value:
        logger.info(f"Integer out of bounds for {field}", extra={"field": field, "value": iv, "min": min_value, "max": max_value, "correlation_id": correlation_id})
        raise DataQualityError(f"{field} out of bounds ({min_value}-{max_value}): {iv}")
    logger.info(f"Integer bounds check passed for {field}", extra={"field": field, "value": iv, "min": min_value, "max": max_value, "correlation_id": correlation_id})
    return iv


def clean_heartbeat(raw: Dict[str, Any]) -> Dict[str, Any]:
    """Clean and validate a heartbeat record.

    Returns a new dict with normalized types suitable for DB insertion and
    Kafka transport. Raises DataQualityError on fatal validation failures.
    """
    # Extract or generate correlation_id for logging throughout the function
    correlation_id = str(raw.get("correlation_id") or uuid.uuid4())
    
    logger.info("Starting heartbeat cleaning", extra={"correlation_id": correlation_id, "raw_keys": list(raw.keys())})
    out: Dict[str, Any] = {}

    # id
    logger.info("Validating id field", extra={"correlation_id": correlation_id})
    out["id"] = _ensure_uuid(raw.get("id") or raw.get("uuid"), "id", correlation_id)

    # customer_id
    logger.info("Validating customer_id field", extra={"correlation_id": correlation_id})
    out["customer_id"] = _ensure_uuid(raw.get("customer_id"), "customer_id", correlation_id)

    # heart_rate
    logger.info("Validating heart_rate field", extra={"correlation_id": correlation_id})
    out["heart_rate"] = _ensure_int(raw.get("heart_rate"), "heart_rate", min_value=0, max_value=300, correlation_id=correlation_id)

    # recorded_at
    logger.info("Validating recorded_at field", extra={"correlation_id": correlation_id})
    out["recorded_at"] = _ensure_timestamp_iso(raw.get("recorded_at"), "recorded_at", correlation_id)

    # optional correlation id
    logger.info("Processing correlation_id", extra={"correlation_id": correlation_id})
    corr = raw.get("correlation_id")
    if corr:
        try:
            out["correlation_id"] = str(uuid.UUID(str(corr)))
            logger.info("correlation_id is valid", extra={"correlation_id": out["correlation_id"]})
        except Exception as e:
            # non-fatal: generate a new correlation id but log warning
            new_corr = str(uuid.uuid4())
            logger.warning("correlation_id invalid, generating new one", extra={"old_correlation_id": str(corr), "new_correlation_id": new_corr, "error": str(e)})
            out["correlation_id"] = new_corr
    else:
        out["correlation_id"] = correlation_id
        logger.info("Using correlation_id from function tracking", extra={"correlation_id": out["correlation_id"]})

    logger.info("Heartbeat cleaning completed successfully", extra={"correlation_id": out["correlation_id"], "cleaned_fields": list(out.keys())})
    return out

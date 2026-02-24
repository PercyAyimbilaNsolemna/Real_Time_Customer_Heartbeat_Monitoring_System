"""Kafka consumer implementation.

Consumes heartbeat messages, validates, detects anomalies, inserts into PostgreSQL,
and routes invalid messages to a dead-letter topic.
"""
from __future__ import annotations

import json
import signal
import sys
import time
import uuid
from typing import Any, Dict

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

from app.utils.logger import get_logger
from app.config import get_settings, parse_bootstrap_servers
from app.database.db import insert_heartbeat, init_pool
from app.utils.cleaning import clean_heartbeat, DataQualityError

logger = get_logger("consumer")
settings = get_settings()


def _is_valid_message(msg: Dict[str, Any]) -> (bool, str):
    # Validate JSON structure and types
    required = ["id", "customer_id", "heart_rate", "recorded_at"]
    for f in required:
        if f not in msg:
            return False, f"missing_field:{f}"

    try:
        uuid.UUID(msg["id"])
        uuid.UUID(msg["customer_id"])
    except Exception:
        return False, "invalid_uuid"

    try:
        hr = int(msg["heart_rate"])
    except Exception:
        return False, "invalid_heart_rate"

    # recorded_at basic validation
    try:
        # allow ISO formatted timestamps
        from datetime import datetime

        datetime.fromisoformat(msg["recorded_at"].replace("Z", "+00:00"))
    except Exception:
        return False, "invalid_timestamp"

    return True, "ok"


def run() -> None:
    """Main consumer loop."""
    bootstrap = parse_bootstrap_servers(settings)
    group_id = settings.CONSUMER_GROUP
    topic = settings.KAFKA_TOPIC
    dlq_topic = settings.KAFKA_DLQ_TOPIC

    init_pool()

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=1000,
    )

    producer = KafkaProducer(bootstrap_servers=bootstrap, value_serializer=lambda v: json.dumps(v).encode("utf-8"))

    stop = False


    def _shutdown(signum, frame):
        nonlocal stop
        logger.info("Shutdown requested, exiting consumer loop")
        stop = True

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    logger.info("Starting consumer", extra={"topic": topic, "group_id": group_id})

    try:
        while not stop:
            try:
                for msg in consumer:
                    try:
                        value = msg.value
                    except Exception:
                        # Deserialization failed; persist bad record and then commit
                        raw_payload = msg.value.decode("utf-8", errors="replace") if isinstance(msg.value, (bytes, bytearray)) else str(msg.value)
                        correlation_id = None
                        try:
                            try:
                                parsed = json.loads(raw_payload)
                                correlation_id = parsed.get("correlation_id")
                            except Exception:
                                pass

                            from app.database.db import persist_bad_record_with_fallback

                            persist_bad_record_with_fallback(raw_payload, "deserialization_error", source_topic=getattr(msg, "topic", None), partition=getattr(msg, "partition", None), offset=getattr(msg, "offset", None), correlation_id=correlation_id)
                            logger.info("Persisted deserialization-failed message to bad_heartbeats", extra={"topic": getattr(msg, "topic", None), "partition": getattr(msg, "partition", None), "offset": getattr(msg, "offset", None)})
                        except Exception:
                            logger.exception("Failed handling deserialization error")
                        # publish to DLQ as secondary mechanism
                        try:
                            producer.send(dlq_topic, value={"error": "deserialization_error", "raw": raw_payload})
                        except Exception:
                            logger.exception("Failed to send to DLQ")
                        # commit offset only after persistence
                        consumer.commit()
                        continue

                    # Clean and normalize message before processing
                    try:
                        cleaned = clean_heartbeat(value)
                    except DataQualityError as dq:
                        correlation_id = value.get("correlation_id") if isinstance(value, dict) else None
                        logger.info("Data quality failure detected; persisting bad record", extra={"correlation_id": correlation_id})
                        try:
                            from app.database.db import persist_bad_record_with_fallback

                            persist_bad_record_with_fallback(value, "data_quality_failed", source_topic=getattr(msg, "topic", None), partition=getattr(msg, "partition", None), offset=getattr(msg, "offset", None), correlation_id=correlation_id)
                            logger.info("Persisted data-quality-failed message to bad_heartbeats", extra={"correlation_id": correlation_id})
                        except Exception:
                            logger.exception("Failed to persist data-quality-failed record")
                        # publish to DLQ as secondary mechanism
                        try:
                            producer.send(dlq_topic, value={"error": "data_quality_failed", "reason": str(dq), "message": value})
                        except Exception:
                            logger.exception("Failed to send data-quality-failed message to DLQ")
                        # commit offset only after persistence
                        consumer.commit()
                        continue

                    correlation_id = cleaned.get("correlation_id")

                    # anomaly detection
                    hr = int(cleaned["heart_rate"])
                    if hr < 40 or hr > 160:
                        logger.warning("Anomalous heart rate detected", extra={"heart_rate": hr, "correlation_id": correlation_id})

                    # Upsert into DB with retries (handled by insert_heartbeat)
                    try:
                        insert_heartbeat({
                            "id": cleaned["id"],
                            "customer_id": cleaned["customer_id"],
                            "heart_rate": hr,
                            "recorded_at": cleaned["recorded_at"],
                        })
                        # commit offset only after successful insert
                        consumer.commit()
                    except Exception:
                        logger.info("DB upsert failed; persisting bad record before committing offset", extra={"correlation_id": cleaned.get("correlation_id")})
                        try:
                            from app.database.db import persist_bad_record_with_fallback

                            persist_bad_record_with_fallback(value, "db_upsert_failed", source_topic=getattr(msg, "topic", None), partition=getattr(msg, "partition", None), offset=getattr(msg, "offset", None), correlation_id=cleaned.get("correlation_id"))
                            logger.info("Persisted DB-failure message to bad_heartbeats", extra={"correlation_id": cleaned.get("correlation_id")})
                        except Exception:
                            logger.exception("Failed to persist DB-failure record")
                        # publish to DLQ as secondary mechanism
                        try:
                            producer.send(dlq_topic, value={"error": "db_upsert_failed", "message": value})
                        except Exception:
                            logger.exception("Failed to send DB-failure message to DLQ")
                        # commit offset only after persistence
                        consumer.commit()

            except Exception:
                logger.exception("Consumer loop unexpected error; sleeping briefly before retrying")
                time.sleep(5)

    finally:
        logger.info("Consumer shutting down: flushing producer and closing consumer")
        try:
            producer.flush()
        except Exception:
            logger.exception("Failed to flush producer")
        try:
            consumer.close()
        except Exception:
            logger.exception("Failed to close consumer")
        logger.info("Consumer exited")

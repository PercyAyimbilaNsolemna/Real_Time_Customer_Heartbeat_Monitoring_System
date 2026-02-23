"""Kafka producer wrapper for heartbeat messages.

Handles connection retries, JSON serialization, delivery callbacks and
graceful shutdown flushing.
"""
from __future__ import annotations

import json
import signal
import threading
from typing import Any, Dict, Optional
from kafka import KafkaProducer
from kafka.errors import KafkaError
from tenacity import retry, wait_exponential, stop_after_delay, RetryError
from app.config import get_settings, parse_bootstrap_servers
from app.utils.logger import get_logger

logger = get_logger("producer")
settings = get_settings()


class KafkaHeartbeatProducer:
    """Encapsulates a KafkaProducer with retries and structured logging."""

    def __init__(self, bootstrap_servers: Optional[list[str]] = None, topic: Optional[str] = None):
        self.topic = topic or settings.KAFKA_TOPIC
        self.bootstrap_servers = bootstrap_servers or parse_bootstrap_servers(settings)
        self._producer: Optional[KafkaProducer] = None
        self._lock = threading.Lock()
        self._closed = False
        self._connect()

    @retry(wait=wait_exponential(multiplier=1, min=1, max=10), stop=stop_after_delay(30))
    def _connect(self) -> None:
        """Attempt to create KafkaProducer with exponential backoff."""
        logger.info("Attempting to connect to Kafka", extra={"bootstrap_servers": self.bootstrap_servers})
        try:
            self._producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=5,
                linger_ms=10,
                request_timeout_ms=20000,
            )
            logger.info("Connected to Kafka", extra={"bootstrap_servers": self.bootstrap_servers})
        except Exception as exc:  # pragma: no cover - connection errors handled by retry
            logger.error("Kafka connection failed", exc_info=True)
            raise

    def _delivery_report(self, err: Optional[KafkaError], msg) -> None:
        if err is not None:
            logger.error("Message delivery failed", extra={"error": str(err)})
        else:
            logger.debug("Message delivered", extra={"topic": msg.topic, "partition": msg.partition, "offset": msg.offset})

    def send(self, key: Optional[bytes], value: Dict[str, Any]) -> None:
        """Send a message asynchronously with callbacks."""
        if self._closed:
            raise RuntimeError("Producer is closed")

        if self._producer is None:
            raise RuntimeError("Producer is not connected")

        try:
            future = self._producer.send(self.topic, key=key, value=value)
            future.add_callback(lambda record_metadata: logger.debug("send success", extra={"topic": record_metadata.topic, "partition": record_metadata.partition, "offset": record_metadata.offset}))
            future.add_errback(lambda exc: logger.error("send failed", exc_info=exc))
        except Exception:
            logger.exception("Exception while sending message")

    def flush(self, timeout: float = 10.0) -> None:
        """Flush pending messages to Kafka before shutdown."""
        if self._producer:
            try:
                logger.info("Flushing producer")
                self._producer.flush(timeout=timeout)
            except Exception:
                logger.exception("Error flushing producer")

    def close(self, timeout: float = 10.0) -> None:
        """Close producer, flush pending messages and release resources."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                self.flush(timeout=timeout)
            finally:
                if self._producer:
                    try:
                        self._producer.close(timeout=timeout)
                    except Exception:
                        logger.exception("Error closing producer")

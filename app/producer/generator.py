"""Synthetic heartbeat data generator and producer runner.

Generates realistic heart rate samples for multiple customers and
sends them to Kafka using `KafkaHeartbeatProducer`.
"""
from __future__ import annotations

import random
import signal
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import List


from app.producer.producer import KafkaHeartbeatProducer
from app.config import get_settings, parse_bootstrap_servers
from app.utils.logger import get_logger
from app.utils.cleaning import clean_heartbeat, DataQualityError

settings = get_settings()
logger = get_logger("generator")


def _generate_heart_rate() -> int:
    # 90% chance normal 60-100; 5% low (<40); 5% high (>160)
    r = random.random()
    if r < 0.90:
        return random.randint(60, 100)
    if r < 0.95:
        return random.randint(20, 39)
    return random.randint(161, 200)


def run() -> None:
    """Run the generator until interrupted."""
    bootstrap = parse_bootstrap_servers(settings)
    producer = KafkaHeartbeatProducer(bootstrap_servers=bootstrap, topic=settings.KAFKA_TOPIC)

    freq_ms = int(settings.GENERATOR_FREQUENCY_MS)
    interval = max(1, freq_ms) / 1000.0

    # Create a small pool of fake customers
    customers: List[uuid.UUID] = [uuid.uuid4() for _ in range(10)]

    stop_event = threading.Event()


    def _shutdown(signum, frame):
        logger.info("Shutdown signal received, closing generator")
        stop_event.set()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    logger.info("Starting generator", extra={"freq_ms": freq_ms, "bootstrap": bootstrap})
    try:
        while not stop_event.is_set():
            customer = random.choice(customers)
            correlation_id = str(uuid.uuid4())
            hb = {
                "id": str(uuid.uuid4()),
                "customer_id": str(customer),
                "heart_rate": _generate_heart_rate(),
                "recorded_at": datetime.now(timezone.utc).isoformat(),
                "correlation_id": correlation_id,
                "service": "producer",
            }
            logger.info("Generated heartbeat", extra={"heartbeat": hb, "correlation_id": correlation_id})
            try:
                # Clean data before sending to Kafka — enforce quality checks
                cleaned = clean_heartbeat(hb)
            except DataQualityError as dq:
                logger.warning("Generated heartbeat failed quality checks, skipping", extra={"error": str(dq), "raw": hb})
                continue

            try:
                # use customer_id as message key to allow partitioning by customer
                key = str(customer).encode("utf-8")
                producer.send(key=key, value=cleaned)
                logger.info("Produced heartbeat", extra={"heartbeat": cleaned, "correlation_id": cleaned.get('correlation_id')})
            except Exception:
                logger.exception("Failed to produce heartbeat", extra={"correlation_id": cleaned.get('correlation_id')})

            time.sleep(interval)

    finally:
        logger.info("Generator stopping, flushing producer")
        producer.close()
        logger.info("Generator exited")

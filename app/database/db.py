"""Database helpers: connection pooling and insert logic with retries."""
from __future__ import annotations

import logging
from typing import Optional, Dict, Any
from contextlib import contextmanager
import psycopg2
from psycopg2 import sql
from psycopg2.pool import ThreadedConnectionPool
from tenacity import retry, wait_exponential, stop_after_attempt
from app.config import get_settings
from app.utils.logger import get_logger
from pathlib import Path
import json

logger = get_logger("database")
settings = get_settings()


_pool: Optional[ThreadedConnectionPool] = None


def init_pool() -> None:
    global _pool
    if _pool is not None:
        return
    dsn = {
        'host': settings.POSTGRES_HOST,
        'port': settings.POSTGRES_PORT,
        'user': settings.POSTGRES_USER,
        'password': settings.POSTGRES_PASSWORD,
        'dbname': settings.POSTGRES_DB,
    }
    _pool = ThreadedConnectionPool(settings.POSTGRES_POOL_MIN, settings.POSTGRES_POOL_MAX, **dsn)
    logger.info("Postgres pool created", extra={"min": settings.POSTGRES_POOL_MIN, "max": settings.POSTGRES_POOL_MAX})


@contextmanager
def get_conn():
    global _pool
    if _pool is None:
        init_pool()
    conn = _pool.getconn()
    try:
        yield conn
    finally:
        _pool.putconn(conn)


@retry(wait=wait_exponential(multiplier=1, min=1, max=8), stop=stop_after_attempt(5))
def insert_heartbeat(record: Dict[str, Any]) -> None:
    """Insert a heartbeat record into the database with retry on transient failures."""

    # Use an upsert to avoid duplicate primary-key insertion errors and
    # make the operation idempotent. We update heart_rate and recorded_at
    # if the id already exists.
    query = (
        "INSERT INTO heartbeats (id, customer_id, heart_rate, recorded_at) VALUES (%s, %s, %s, %s) "
        "ON CONFLICT (id) DO UPDATE SET customer_id = EXCLUDED.customer_id, "
        "heart_rate = EXCLUDED.heart_rate, recorded_at = EXCLUDED.recorded_at"
    )

    params = (record['id'], record['customer_id'], int(record['heart_rate']), record['recorded_at'])

    with get_conn() as conn:
        with conn.cursor() as cur:
            try:
                cur.execute(query, params)
                conn.commit()
                logger.info("Inserted heartbeat", extra={"id": record['id'], "customer_id": record['customer_id']})
            except Exception:
                conn.rollback()
                logger.exception("DB insert failed, will retry")
                raise


        @retry(wait=wait_exponential(multiplier=1, min=1, max=8), stop=stop_after_attempt(5))
        def persist_bad_record(raw_payload: Any, error_reason: str, source_topic: str = None, partition: int = None, offset: int = None, correlation_id: str = None) -> None:
            """Persist a bad record into `bad_heartbeats` table using parameterized queries.

            Retries on transient DB errors. Raises if all retries fail.
            """
            query = (
                "INSERT INTO bad_heartbeats (raw_payload, error_reason, source_topic, partition, offset, correlation_id) "
                "VALUES (%s, %s, %s, %s, %s, %s)"
            )

            # ensure JSONB compatible object
            raw_json = json.dumps(raw_payload) if not isinstance(raw_payload, (str, bytes)) else raw_payload

            params = (raw_json, error_reason, source_topic, partition, offset, correlation_id)

            with get_conn() as conn:
                with conn.cursor() as cur:
                    try:
                        cur.execute(query, params)
                        conn.commit()
                        logger.info("Persisted bad record to bad_heartbeats", extra={"error_reason": error_reason, "source_topic": source_topic, "partition": partition, "offset": offset, "correlation_id": correlation_id})
                    except Exception:
                        conn.rollback()
                        logger.exception("Failed to persist bad record, will retry")
                        raise


        def persist_bad_record_with_fallback(raw_payload: Any, error_reason: str, source_topic: str = None, partition: int = None, offset: int = None, correlation_id: str = None) -> None:
            """Persist bad record with retry and fallback to local file to avoid silent drops.

            Logs critical error on final failure.
            """
            try:
                persist_bad_record(raw_payload, error_reason, source_topic, partition, offset, correlation_id)
            except Exception:
                # final failure: write to fallback file for manual recovery
                try:
                    project_root = Path(__file__).resolve().parents[2]
                    fallback_dir = project_root / "bad_records"
                    fallback_dir.mkdir(parents=True, exist_ok=True)
                    fallback_file = fallback_dir / "bad_heartbeats_fallback.jsonl"
                    entry = {
                        "raw_payload": raw_payload,
                        "error_reason": error_reason,
                        "source_topic": source_topic,
                        "partition": partition,
                        "offset": offset,
                        "correlation_id": correlation_id,
                        "failed_at": None,
                    }
                    with open(fallback_file, "a", encoding="utf-8") as fh:
                        fh.write(json.dumps(entry) + "\n")
                    logger.critical("Persisting bad record failed; wrote to fallback file", extra={"fallback": str(fallback_file), "correlation_id": correlation_id})
                except Exception:
                    logger.critical("Persisting bad record failed and fallback write failed", exc_info=True)

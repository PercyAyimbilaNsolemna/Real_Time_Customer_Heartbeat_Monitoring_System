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

"""PostgreSQL connection pool and batch-insert helpers."""
import logging
import time
from contextlib import contextmanager
from typing import Generator, List

import psycopg2
from psycopg2 import pool
from psycopg2.extras import execute_values

from src.config import db_config
from src.models import HeartbeatReading

logger = logging.getLogger(__name__)


class DatabaseHandler:
    """Thread-safe connection pool with retry-on-startup and batch insert support."""

    def __init__(self, max_retries: int = 10, retry_delay: float = 3.0) -> None:
        self._pool: pool.ThreadedConnectionPool = self._connect(
            max_retries, retry_delay
        )

    # ── Connection management ──────────────────────────────────

    def _connect(
        self, max_retries: int, retry_delay: float
    ) -> pool.ThreadedConnectionPool:
        for attempt in range(1, max_retries + 1):
            try:
                p = pool.ThreadedConnectionPool(
                    minconn=db_config.min_connections,
                    maxconn=db_config.max_connections,
                    host=db_config.host,
                    port=db_config.port,
                    database=db_config.database,
                    user=db_config.user,
                    password=db_config.password,
                )
                logger.info(
                    "DB pool established (%s:%s/%s)",
                    db_config.host, db_config.port, db_config.database,
                )
                return p
            except psycopg2.OperationalError as exc:
                if attempt == max_retries:
                    raise
                logger.warning(
                    "DB connection attempt %d/%d failed — retrying in %.1fs: %s",
                    attempt, max_retries, retry_delay, exc,
                )
                time.sleep(retry_delay)
        raise RuntimeError("unreachable")  # pragma: no cover

    @contextmanager
    def get_connection(self) -> Generator[psycopg2.extensions.connection, None, None]:
        conn = self._pool.getconn()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            self._pool.putconn(conn)

    def close(self) -> None:
        self._pool.closeall()
        logger.info("DB connection pool closed")

    # ── Write helpers ─────────────────────────────────────────

    def insert_reading(self, reading: HeartbeatReading) -> None:
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO heartbeat_readings
                        (reading_id, customer_id, heart_rate, status, recorded_at)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (reading_id, recorded_at) DO NOTHING
                    """,
                    (
                        reading.reading_id,
                        reading.customer_id,
                        reading.heart_rate,
                        reading.status.value,
                        reading.timestamp,
                    ),
                )

    def insert_readings_batch(self, readings: List[HeartbeatReading]) -> None:
        if not readings:
            return
        data = [
            (r.reading_id, r.customer_id, r.heart_rate, r.status.value, r.timestamp)
            for r in readings
        ]
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO heartbeat_readings
                        (reading_id, customer_id, heart_rate, status, recorded_at)
                    VALUES %s
                    ON CONFLICT (reading_id, recorded_at) DO NOTHING
                    """,
                    data,
                    page_size=500,
                )
        logger.debug("Batch-inserted %d readings", len(readings))

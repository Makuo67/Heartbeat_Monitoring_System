#!/usr/bin/env python3
"""Seed the database with customer profiles.

The schema (schema.sql) is applied automatically by PostgreSQL's
docker-entrypoint-initdb.d mechanism.  This script only seeds customers so
the producer has valid foreign-key targets to reference.
"""
import logging
import os
import random
import sys
import time
import uuid

# Allow running as `python scripts/init_db.py` from the project root.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()

from src.config import db_config, generator_config, setup_logging

setup_logging()
logger = logging.getLogger(__name__)

_ACTIVITY_LEVELS = ["sedentary", "moderate", "active", "athlete"]
_ACTIVITY_WEIGHTS = [0.30, 0.40, 0.20, 0.10]


def _wait_for_db(max_retries: int = 30, delay: float = 2.0) -> psycopg2.extensions.connection:
    for attempt in range(1, max_retries + 1):
        try:
            conn = psycopg2.connect(
                host=db_config.host,
                port=db_config.port,
                database=db_config.database,
                user=db_config.user,
                password=db_config.password,
            )
            logger.info("Connected to PostgreSQL (%s:%s/%s)", db_config.host, db_config.port, db_config.database)
            return conn
        except psycopg2.OperationalError as exc:
            logger.info("Waiting for DB (%d/%d)… %s", attempt, max_retries, exc)
            time.sleep(delay)
    raise SystemExit("Database not reachable after maximum retries")


def _seed_customers(conn: psycopg2.extensions.connection, n: int) -> list:
    try:
        from faker import Faker
        fake = Faker()
        names = [fake.name() for _ in range(n)]
    except ImportError:
        names = [f"Customer_{i:04d}" for i in range(n)]

    customers = []
    for i in range(n):
        activity = random.choices(_ACTIVITY_LEVELS, weights=_ACTIVITY_WEIGHTS, k=1)[0]
        customers.append((str(uuid.uuid4()), names[i], random.randint(18, 80), activity))

    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO customers (customer_id, name, age, activity_level)
            VALUES %s
            ON CONFLICT (customer_id) DO NOTHING
            """,
            customers,
        )
    conn.commit()
    logger.info("Seeded %d customers (duplicates silently skipped)", n)
    return customers


def _save_ids(customers: list, path: str = ".customer_ids") -> None:
    with open(path, "w") as fh:
        for cid, *_ in customers:
            fh.write(cid + "\n")
    logger.info("Customer IDs written to %s", path)


def main() -> None:
    conn = _wait_for_db()
    try:
        customers = _seed_customers(conn, generator_config.num_customers)
        _save_ids(customers)
        logger.info("Database initialisation complete")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

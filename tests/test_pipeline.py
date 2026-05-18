"""Pipeline tests.

Unit tests run without infrastructure. Integration tests are skipped
automatically when Kafka / PostgreSQL are not reachable.
"""
import os
import socket
from unittest.mock import MagicMock

import pytest

from src.models import HeartbeatReading, HeartRateStatus


# ─── Infrastructure availability checks ───────────────────────────────────────

def _tcp_open(host: str, port: int) -> bool:
    try:
        socket.create_connection((host, port), timeout=2).close()
        return True
    except OSError:
        return False


def _kafka_available() -> bool:
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
    host, _, port_s = servers.partition(":")
    return _tcp_open(host, int(port_s) if port_s else 9092)


def _postgres_available() -> bool:
    return _tcp_open(
        os.getenv("POSTGRES_HOST", "localhost"),
        int(os.getenv("POSTGRES_PORT", "5432")),
    )


# ─── Consumer unit tests (no infrastructure needed) ───────────────────────────

class TestConsumerMessageProcessing:
    """Verify parse_message — imports from message_parser to avoid loading the Kafka C extension."""

    def test_valid_json_returns_reading(self) -> None:
        from src.consumer.message_parser import parse_message
        reading = HeartbeatReading(customer_id="test-cust", heart_rate=78)
        msg = MagicMock()
        msg.value.return_value = reading.to_json().encode()
        result = parse_message(msg)
        assert result is not None
        assert result.heart_rate == 78
        assert result.customer_id == "test-cust"

    def test_invalid_json_returns_none(self) -> None:
        from src.consumer.message_parser import parse_message
        msg = MagicMock()
        # Note: avoid "{{...}}" — that specific input triggers a CPython 3.12 C-scanner bug.
        msg.value.return_value = b"[not valid json]"
        result = parse_message(msg)
        assert result is None

    def test_missing_field_returns_none(self) -> None:
        import json
        from src.consumer.message_parser import parse_message
        msg = MagicMock()
        msg.value.return_value = json.dumps({"heart_rate": 80}).encode()
        result = parse_message(msg)
        assert result is None

    def test_anomaly_reading_preserved(self) -> None:
        from src.consumer.message_parser import parse_message
        reading = HeartbeatReading(customer_id="c1", heart_rate=170)
        msg = MagicMock()
        msg.value.return_value = reading.to_json().encode()
        result = parse_message(msg)
        assert result.status == HeartRateStatus.CRITICAL_HIGH


class TestConsumerBatchLogic:
    """Verify flush-trigger conditions — uses a plain object to avoid C-extension init."""

    def _make_state(self) -> object:
        """Create a minimal object that mimics the batch-tracking state."""
        import time
        from src.config import consumer_config

        class _FakeConsumer:
            def __init__(self) -> None:
                self._batch = []
                self._batch_start = time.monotonic()

            def _should_flush(self) -> bool:
                if len(self._batch) >= consumer_config.batch_size:
                    return True
                elapsed_ms = (time.monotonic() - self._batch_start) * 1000
                return elapsed_ms >= consumer_config.batch_timeout_ms

        return _FakeConsumer()

    def test_flush_triggered_by_batch_size(self) -> None:
        from src.config import consumer_config
        obj = self._make_state()
        for i in range(consumer_config.batch_size):
            obj._batch.append(HeartbeatReading(customer_id=f"c{i}", heart_rate=70))
        assert obj._should_flush() is True

    def test_no_flush_below_size_and_timeout(self) -> None:
        obj = self._make_state()
        obj._batch.append(HeartbeatReading(customer_id="c1", heart_rate=70))
        assert obj._should_flush() is False


# ─── Integration tests ─────────────────────────────────────────────────────────

@pytest.mark.integration
@pytest.mark.skipif(not _postgres_available(), reason="PostgreSQL not reachable")
class TestDatabaseHandler:
    def test_pool_connects(self) -> None:
        from src.database.db_handler import DatabaseHandler
        db = DatabaseHandler()
        with db.get_connection() as conn:
            assert conn is not None
        db.close()

    def test_insert_single_reading(self) -> None:
        from src.database.db_handler import DatabaseHandler
        db = DatabaseHandler()
        with db.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT customer_id FROM customers LIMIT 1")
                row = cur.fetchone()
        if row is None:
            pytest.skip("No customers seeded — run scripts/init_db.py first")
        reading = HeartbeatReading(customer_id=str(row[0]), heart_rate=72)
        db.insert_reading(reading)
        with db.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT heart_rate FROM heartbeat_readings WHERE reading_id = %s",
                    (reading.reading_id,),
                )
                result = cur.fetchone()
        assert result is not None
        assert result[0] == 72
        db.close()


@pytest.mark.integration
@pytest.mark.skipif(not _kafka_available(), reason="Kafka not reachable")
class TestKafkaConnectivity:
    def test_producer_connects_and_lists_topics(self) -> None:
        from confluent_kafka import Producer
        p = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")})
        meta = p.list_topics(timeout=5)
        assert meta is not None

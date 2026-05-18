"""Kafka producer: reads from the data generator and publishes to the heartbeat topic."""
import json
import logging
import signal
from typing import Any

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from src.config import kafka_config, generator_config, setup_logging
from src.generator.data_generator import CustomerRegistry, HeartbeatDataGenerator
from src.models import HeartbeatReading

logger = logging.getLogger(__name__)


# ─── Kafka topic setup ─────────────────────────────────────────────────────────

def _ensure_topics(*topics: str) -> None:
    admin = AdminClient({"bootstrap.servers": kafka_config.bootstrap_servers})
    existing = set(admin.list_topics(timeout=10).topics.keys())
    to_create = [
        NewTopic(
            t,
            num_partitions=kafka_config.num_partitions,
            replication_factor=kafka_config.replication_factor,
        )
        for t in topics
        if t not in existing
    ]
    if not to_create:
        return
    results = admin.create_topics(to_create)
    for name, future in results.items():
        try:
            future.result()
            logger.info("Created topic '%s'", name)
        except Exception as exc:
            logger.warning("Topic '%s' creation issue: %s", name, exc)


# ─── Delivery callback ─────────────────────────────────────────────────────────

def _on_delivery(err: Any, msg: Any) -> None:
    if err:
        logger.error("Delivery failed for key=%s: %s", msg.key(), err)
    else:
        logger.debug(
            "Delivered → topic=%s partition=%d offset=%d",
            msg.topic(), msg.partition(), msg.offset(),
        )


# ─── Producer class ────────────────────────────────────────────────────────────

class HeartbeatProducer:
    def __init__(self) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": kafka_config.bootstrap_servers,
                "acks": "all",
                "retries": 5,
                "retry.backoff.ms": 1000,
                "compression.type": "lz4",
                "batch.size": 32_768,
                "linger.ms": 10,
                "queue.buffering.max.messages": 100_000,
            }
        )
        self._running = False
        _ensure_topics(kafka_config.topic, kafka_config.dlq_topic)

    def _send(self, reading: HeartbeatReading) -> None:
        try:
            self._producer.produce(
                topic=kafka_config.topic,
                key=reading.customer_id.encode(),
                value=reading.to_json().encode(),
                callback=_on_delivery,
            )
            self._producer.poll(0)
        except BufferError:
            logger.warning("Producer buffer full — flushing before retry")
            self._producer.flush(timeout=5)
            self._producer.produce(
                topic=kafka_config.topic,
                key=reading.customer_id.encode(),
                value=reading.to_json().encode(),
                callback=_on_delivery,
            )
        except Exception as exc:
            logger.error("Failed to produce message: %s", exc)
            self._send_to_dlq(reading, str(exc))

    def _send_to_dlq(self, reading: HeartbeatReading, reason: str) -> None:
        payload = {**reading.to_dict(), "dlq_reason": reason}
        try:
            self._producer.produce(
                topic=kafka_config.dlq_topic,
                key=reading.customer_id.encode(),
                value=json.dumps(payload).encode(),
            )
        except Exception as exc:
            logger.critical("DLQ send failed: %s", exc)

    def run(self) -> None:
        self._running = True

        def _stop(sig: int, _frame: object) -> None:
            logger.info("Producer shutting down (signal %d)…", sig)
            self._running = False

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)

        registry = CustomerRegistry(source="db")
        generator = HeartbeatDataGenerator(
            registry,
            anomaly_probability=generator_config.anomaly_probability,
        )

        sent = 0
        logger.info(
            "Producer started — topic='%s', customers=%d, interval=%.1fs",
            kafka_config.topic, len(registry.get_all()), generator_config.interval_seconds,
        )

        try:
            for reading in generator.generate_continuous():
                if not self._running:
                    break
                self._send(reading)
                sent += 1
                if sent % 500 == 0:
                    logger.info("Produced %d messages total", sent)
        finally:
            remaining = self._producer.flush(timeout=15)
            if remaining:
                logger.warning("%d messages were not delivered before shutdown", remaining)
            logger.info("Producer stopped. Total messages produced: %d", sent)


if __name__ == "__main__":
    setup_logging()
    HeartbeatProducer().run()

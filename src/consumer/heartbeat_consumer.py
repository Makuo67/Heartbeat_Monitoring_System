"""Kafka consumer: reads heartbeat messages, detects anomalies, batch-writes to PostgreSQL."""
import logging
import signal
import time
from typing import List, Optional

from confluent_kafka import Consumer, KafkaError, KafkaException, Message

from src.config import consumer_config, kafka_config, setup_logging
from src.consumer.message_parser import parse_message  # noqa: F401 — re-exported for convenience
from src.database.db_handler import DatabaseHandler
from src.models import HeartRateStatus, HeartbeatReading

logger = logging.getLogger(__name__)


class HeartbeatConsumer:
    def __init__(self) -> None:
        self._consumer = Consumer(
            {
                "bootstrap.servers": kafka_config.bootstrap_servers,
                "group.id": kafka_config.consumer_group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,  # manual commit after successful DB write
                "max.poll.interval.ms": consumer_config.max_poll_interval_ms,
                "session.timeout.ms": 30_000,
                "heartbeat.interval.ms": 10_000,
                "fetch.min.bytes": 1,
                "fetch.wait.max.ms": 500,
            }
        )
        self._db = DatabaseHandler()
        self._running = False
        self._batch: List[HeartbeatReading] = []
        self._batch_start: float = time.monotonic()

    # ── Signal handling ────────────────────────────────────────

    def _setup_signals(self) -> None:
        def _stop(sig: int, _frame: object) -> None:
            logger.info("Consumer received stop signal (%d) — draining…", sig)
            self._running = False

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)

    # ── Message processing ────────────────────────────────────

    def _process_message(self, msg: Message) -> Optional[HeartbeatReading]:
        return parse_message(msg)

    # ── Batch management ──────────────────────────────────────

    def _should_flush(self) -> bool:
        if len(self._batch) >= consumer_config.batch_size:
            return True
        elapsed_ms = (time.monotonic() - self._batch_start) * 1000
        return elapsed_ms >= consumer_config.batch_timeout_ms

    def _flush(self) -> None:
        if not self._batch:
            return
        anomalies = [r for r in self._batch if r.status != HeartRateStatus.NORMAL]
        try:
            self._db.insert_readings_batch(self._batch)
            self._consumer.commit(asynchronous=False)
            if anomalies:
                logger.warning(
                    "ANOMALIES detected in batch: %d/%d readings — %s",
                    len(anomalies), len(self._batch),
                    [f"{r.customer_id[:8]}:{r.heart_rate}bpm({r.status.value})" for r in anomalies[:5]],
                )
            logger.info(
                "Flushed %d readings (%d anomalies)", len(self._batch), len(anomalies)
            )
        except Exception as exc:
            logger.error("Batch flush failed: %s — messages remain uncommitted", exc)
        finally:
            self._batch.clear()
            self._batch_start = time.monotonic()

    # ── Main loop ─────────────────────────────────────────────

    def run(self) -> None:
        self._setup_signals()
        self._consumer.subscribe([kafka_config.topic])
        self._running = True
        total_processed = 0

        logger.info(
            "Consumer started — topic='%s', group='%s', batch=%d",
            kafka_config.topic, kafka_config.consumer_group, consumer_config.batch_size,
        )

        try:
            while self._running:
                msg = self._consumer.poll(timeout=1.0)

                if msg is None:
                    if self._should_flush():
                        self._flush()
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug("Partition EOF: %s [%d]", msg.topic(), msg.partition())
                    else:
                        logger.error("Consumer error: %s", msg.error())
                    continue

                reading = self._process_message(msg)
                if reading is None:
                    logger.error(
                        "Skipping unparseable message offset=%d partition=%d",
                        msg.offset(), msg.partition(),
                    )
                    continue
                self._batch.append(reading)
                total_processed += 1

                if self._should_flush():
                    self._flush()

        except KafkaException as exc:
            logger.critical("Unrecoverable Kafka error: %s", exc)
        finally:
            self._flush()
            self._consumer.close()
            self._db.close()
            logger.info("Consumer stopped. Total records processed: %d", total_processed)


if __name__ == "__main__":
    setup_logging()
    HeartbeatConsumer().run()

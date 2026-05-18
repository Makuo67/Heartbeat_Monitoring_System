"""Centralised configuration — all settings read from environment variables."""
import os
import logging
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


def _int(key: str, default: int) -> int:
    return int(os.getenv(key, default))


def _float(key: str, default: float) -> float:
    return float(os.getenv(key, default))


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
    topic: str = os.getenv("KAFKA_TOPIC", "heartbeat_readings")
    dlq_topic: str = os.getenv("KAFKA_DLQ_TOPIC", "heartbeat_dlq")
    consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "heartbeat_consumers")
    num_partitions: int = _int("KAFKA_NUM_PARTITIONS", 3)
    replication_factor: int = _int("KAFKA_REPLICATION_FACTOR", 1)


@dataclass(frozen=True)
class DatabaseConfig:
    host: str = os.getenv("POSTGRES_HOST", "localhost")
    port: int = _int("POSTGRES_PORT", 5432)
    database: str = os.getenv("POSTGRES_DB", "heartbeat_db")
    user: str = os.getenv("POSTGRES_USER", "heartbeat_user")
    password: str = os.getenv("POSTGRES_PASSWORD", "heartbeat_pass")
    min_connections: int = _int("DB_MIN_CONNECTIONS", 2)
    max_connections: int = _int("DB_MAX_CONNECTIONS", 10)

    @property
    def dsn(self) -> str:
        return (
            f"postgresql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )


@dataclass(frozen=True)
class GeneratorConfig:
    num_customers: int = _int("NUM_CUSTOMERS", 50)
    interval_seconds: float = _float("GENERATOR_INTERVAL", 1.0)
    anomaly_probability: float = _float("ANOMALY_PROBABILITY", 0.05)


@dataclass(frozen=True)
class ConsumerConfig:
    batch_size: int = _int("CONSUMER_BATCH_SIZE", 100)
    batch_timeout_ms: int = _int("CONSUMER_BATCH_TIMEOUT_MS", 5000)
    max_poll_interval_ms: int = _int("CONSUMER_MAX_POLL_INTERVAL_MS", 300_000)


def setup_logging() -> None:
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    level = getattr(logging, level_name, logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s:%(lineno)d | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


kafka_config = KafkaConfig()
db_config = DatabaseConfig()
generator_config = GeneratorConfig()
consumer_config = ConsumerConfig()

"""Synthetic heart-rate data generator with physiologically realistic simulation.

Each customer's heart rate follows a mean-reverting random walk anchored to an
age/activity-adjusted baseline. Occasional injected anomalies simulate clinical events.
"""
import random
import signal
import time
import uuid
import logging
from datetime import datetime, timezone
from typing import Iterator, List, Optional

from src.config import db_config, generator_config
from src.models import CustomerProfile, HeartbeatReading

logger = logging.getLogger(__name__)

_ACTIVITY_LEVELS = ["sedentary", "moderate", "active", "athlete"]
_ACTIVITY_WEIGHTS = [0.30, 0.40, 0.20, 0.10]


class CustomerRegistry:
    """Holds the set of synthetic customer profiles used by the generator."""

    def __init__(self, source: str = "db", num_customers: Optional[int] = None) -> None:
        self._customers: List[CustomerProfile] = []
        n = num_customers or generator_config.num_customers
        if source == "db":
            self._load_from_db()
            if not self._customers:
                logger.warning("No customers found in DB — generating %d locally", n)
                self._generate_customers(n)
        else:
            self._generate_customers(n)

    # ── Private helpers ────────────────────────────────────────

    def _generate_customers(self, n: int) -> None:
        try:
            from faker import Faker
            fake = Faker()
            names = [fake.name() for _ in range(n)]
        except ImportError:
            names = [f"Customer_{i:04d}" for i in range(n)]

        for i in range(n):
            activity = random.choices(_ACTIVITY_LEVELS, weights=_ACTIVITY_WEIGHTS, k=1)[0]
            self._customers.append(
                CustomerProfile(
                    customer_id=str(uuid.uuid4()),
                    name=names[i],
                    age=random.randint(18, 80),
                    activity_level=activity,
                )
            )
        logger.info("Generated %d customer profiles locally", n)

    def _load_from_db(self) -> None:
        import psycopg2

        try:
            conn = psycopg2.connect(
                host=db_config.host,
                port=db_config.port,
                database=db_config.database,
                user=db_config.user,
                password=db_config.password,
                connect_timeout=5,
            )
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT customer_id, name, age, activity_level FROM customers"
                )
                rows = cur.fetchall()
            conn.close()
            self._customers = [
                CustomerProfile(
                    customer_id=str(row[0]),
                    name=row[1],
                    age=row[2],
                    activity_level=row[3],
                )
                for row in rows
            ]
            logger.info("Loaded %d customer profiles from database", len(self._customers))
        except psycopg2.OperationalError as exc:
            logger.warning("Could not reach DB to load customers: %s", exc)

    # ── Public API ────────────────────────────────────────────

    def get_all(self) -> List[CustomerProfile]:
        return self._customers


class HeartbeatDataGenerator:
    """Produces HeartbeatReading objects via a mean-reverting random-walk per customer."""

    def __init__(
        self,
        registry: CustomerRegistry,
        anomaly_probability: float = generator_config.anomaly_probability,
    ) -> None:
        self.registry = registry
        self.anomaly_probability = anomaly_probability
        self._running = False
        self._states: dict = {}
        self._init_states()

    def _init_states(self) -> None:
        for c in self.registry.get_all():
            self._states[c.customer_id] = {"hr": float(c.base_heart_rate)}

    def _next_reading(self, customer: CustomerProfile) -> HeartbeatReading:
        state = self._states[customer.customer_id]

        if random.random() < self.anomaly_probability:
            # Inject a clinical anomaly (bradycardia or tachycardia event)
            hr = random.choice([
                random.randint(25, 45),    # critical bradycardia
                random.randint(150, 200),  # critical tachycardia
            ])
        else:
            # Mean-reverting random walk: drift toward baseline + Gaussian noise
            drift = (customer.base_heart_rate - state["hr"]) * 0.05
            noise = random.gauss(0, customer.heart_rate_std * 0.4)
            state["hr"] = max(30.0, min(220.0, state["hr"] + drift + noise))
            hr = max(30, min(220, int(state["hr"] + random.gauss(0, 1.5))))

        return HeartbeatReading(
            customer_id=customer.customer_id,
            heart_rate=hr,
            timestamp=datetime.now(timezone.utc).replace(tzinfo=None),
        )

    def generate_batch(self) -> List[HeartbeatReading]:
        """One reading per registered customer."""
        return [self._next_reading(c) for c in self.registry.get_all()]

    def generate_continuous(
        self, interval: float = generator_config.interval_seconds
    ) -> Iterator[HeartbeatReading]:
        """Yield readings indefinitely, one batch per interval second."""
        self._running = True

        def _stop(sig: int, _frame: object) -> None:
            logger.info("Generator received stop signal (%d)", sig)
            self._running = False

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)

        while self._running:
            t0 = time.monotonic()
            for reading in self.generate_batch():
                if not self._running:
                    return
                yield reading
            elapsed = time.monotonic() - t0
            sleep_for = max(0.0, interval - elapsed)
            if sleep_for > 0:
                time.sleep(sleep_for)

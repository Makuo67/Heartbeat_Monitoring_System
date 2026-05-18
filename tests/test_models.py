"""Unit tests for domain models — no external dependencies."""
import uuid
from datetime import datetime

import pytest

from src.models import (
    HeartRateStatus,
    HeartbeatReading,
    CustomerProfile,
    classify_heart_rate,
)


class TestClassifyHeartRate:
    @pytest.mark.parametrize(
        "bpm, expected",
        [
            (35,  HeartRateStatus.CRITICAL_LOW),
            (40,  HeartRateStatus.CRITICAL_LOW),
            (41,  HeartRateStatus.BRADYCARDIA),
            (59,  HeartRateStatus.BRADYCARDIA),
            (60,  HeartRateStatus.NORMAL),
            (80,  HeartRateStatus.NORMAL),
            (100, HeartRateStatus.NORMAL),
            (101, HeartRateStatus.TACHYCARDIA),
            (149, HeartRateStatus.TACHYCARDIA),
            (150, HeartRateStatus.CRITICAL_HIGH),
            (200, HeartRateStatus.CRITICAL_HIGH),
        ],
    )
    def test_boundaries(self, bpm: int, expected: HeartRateStatus) -> None:
        assert classify_heart_rate(bpm) == expected


class TestHeartbeatReading:
    def test_status_auto_assigned(self) -> None:
        r = HeartbeatReading(customer_id="c1", heart_rate=110)
        assert r.status == HeartRateStatus.TACHYCARDIA

    def test_explicit_status_preserved(self) -> None:
        # Status provided at construction should NOT be recalculated
        r = HeartbeatReading(
            customer_id="c1",
            heart_rate=75,
            status=HeartRateStatus.BRADYCARDIA,
        )
        assert r.status == HeartRateStatus.BRADYCARDIA

    def test_reading_ids_unique(self) -> None:
        ids = {HeartbeatReading(customer_id="c", heart_rate=70).reading_id for _ in range(100)}
        assert len(ids) == 100

    def test_to_dict_keys(self, normal_reading: HeartbeatReading) -> None:
        d = normal_reading.to_dict()
        assert set(d) == {"reading_id", "customer_id", "heart_rate", "timestamp", "status"}

    def test_json_round_trip(self, normal_reading: HeartbeatReading) -> None:
        recovered = HeartbeatReading.from_json(normal_reading.to_json())
        assert recovered.reading_id == normal_reading.reading_id
        assert recovered.customer_id == normal_reading.customer_id
        assert recovered.heart_rate == normal_reading.heart_rate
        assert recovered.status == normal_reading.status
        assert recovered.timestamp == normal_reading.timestamp

    def test_timestamp_isoformat(self) -> None:
        ts = datetime(2024, 3, 15, 10, 30, 0)
        r = HeartbeatReading(customer_id="c1", heart_rate=72, timestamp=ts)
        assert "2024-03-15" in r.to_dict()["timestamp"]

    def test_from_dict_preserves_status(self, critical_reading: HeartbeatReading) -> None:
        recovered = HeartbeatReading.from_dict(critical_reading.to_dict())
        assert recovered.status == HeartRateStatus.CRITICAL_HIGH


class TestCustomerProfile:
    def test_athlete_lower_baseline_than_sedentary(self) -> None:
        athlete = CustomerProfile("c1", "A", 30, "athlete")
        sedentary = CustomerProfile("c2", "B", 30, "sedentary")
        assert athlete.base_heart_rate < sedentary.base_heart_rate

    def test_older_higher_baseline(self) -> None:
        young = CustomerProfile("c1", "Y", 25, "moderate")
        old = CustomerProfile("c2", "O", 65, "moderate")
        assert old.base_heart_rate > young.base_heart_rate

    def test_std_decreases_with_fitness(self) -> None:
        athlete = CustomerProfile("c1", "A", 30, "athlete")
        sedentary = CustomerProfile("c2", "B", 30, "sedentary")
        assert athlete.heart_rate_std < sedentary.heart_rate_std

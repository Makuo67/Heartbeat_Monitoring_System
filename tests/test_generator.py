"""Unit tests for the data generator — no external dependencies."""
import pytest

from src.generator.data_generator import CustomerRegistry, HeartbeatDataGenerator
from src.models import HeartRateStatus, HeartbeatReading


class TestCustomerRegistry:
    def test_generates_requested_count(self) -> None:
        reg = CustomerRegistry(source="generate", num_customers=15)
        assert len(reg.get_all()) == 15

    def test_customer_fields_in_valid_ranges(self) -> None:
        reg = CustomerRegistry(source="generate", num_customers=20)
        valid_activities = {"sedentary", "moderate", "active", "athlete"}
        for c in reg.get_all():
            assert 18 <= c.age <= 80
            assert c.activity_level in valid_activities
            assert len(c.customer_id) == 36  # UUID format

    def test_no_duplicate_ids(self) -> None:
        reg = CustomerRegistry(source="generate", num_customers=100)
        ids = [c.customer_id for c in reg.get_all()]
        assert len(ids) == len(set(ids))


class TestHeartbeatDataGenerator:
    @pytest.fixture
    def gen_no_anomaly(self) -> HeartbeatDataGenerator:
        reg = CustomerRegistry(source="generate", num_customers=20)
        return HeartbeatDataGenerator(reg, anomaly_probability=0.0)

    @pytest.fixture
    def gen_all_anomaly(self) -> HeartbeatDataGenerator:
        reg = CustomerRegistry(source="generate", num_customers=20)
        return HeartbeatDataGenerator(reg, anomaly_probability=1.0)

    def test_batch_size_equals_customer_count(self, gen_no_anomaly: HeartbeatDataGenerator) -> None:
        batch = gen_no_anomaly.generate_batch()
        assert len(batch) == 20

    def test_all_readings_are_heartbeat_objects(self, gen_no_anomaly: HeartbeatDataGenerator) -> None:
        for reading in gen_no_anomaly.generate_batch():
            assert isinstance(reading, HeartbeatReading)

    def test_heart_rates_in_plausible_range(self, gen_no_anomaly: HeartbeatDataGenerator) -> None:
        for _ in range(10):
            for r in gen_no_anomaly.generate_batch():
                assert 30 <= r.heart_rate <= 220

    def test_full_anomaly_produces_non_normal_status(self, gen_all_anomaly: HeartbeatDataGenerator) -> None:
        anomalies = [
            r for r in gen_all_anomaly.generate_batch()
            if r.status != HeartRateStatus.NORMAL
        ]
        assert len(anomalies) > 0

    def test_zero_anomaly_prob_mean_stays_near_baseline(self) -> None:
        """With anomaly_probability=0.0, the population mean HR stays close to the expected baseline."""
        import uuid
        from src.models import CustomerProfile

        class FixedRegistry:
            def __init__(self) -> None:
                # age=40, moderate: baseline = max(55, 70) = 70 bpm
                self._customers = [
                    CustomerProfile(str(uuid.uuid4()), f"Patient_{i}", 40, "moderate")
                    for i in range(10)
                ]

            def get_all(self):
                return self._customers

        gen = HeartbeatDataGenerator(FixedRegistry(), anomaly_probability=0.0)  # type: ignore[arg-type]
        readings = []
        for _ in range(50):
            readings.extend(gen.generate_batch())

        avg_hr = sum(r.heart_rate for r in readings) / len(readings)
        assert 55 <= avg_hr <= 90, (
            f"Mean HR {avg_hr:.1f} too far from expected baseline ~70 bpm"
        )

    def test_anomaly_injection_targets_correct_range(self) -> None:
        """With anomaly_probability=1.0, every reading lands in the injected anomaly ranges."""
        import uuid
        from src.models import CustomerProfile

        class FixedRegistry:
            def __init__(self) -> None:
                self._customers = [
                    CustomerProfile(str(uuid.uuid4()), f"Patient_{i}", 40, "moderate")
                    for i in range(10)
                ]

            def get_all(self):
                return self._customers

        gen = HeartbeatDataGenerator(FixedRegistry(), anomaly_probability=1.0)  # type: ignore[arg-type]
        for _ in range(20):
            for r in gen.generate_batch():
                in_critical_low = 25 <= r.heart_rate <= 45
                in_critical_high = 150 <= r.heart_rate <= 200
                assert in_critical_low or in_critical_high, (
                    f"HR {r.heart_rate} bpm outside expected injection ranges (25–45 or 150–200)"
                )

    def test_continuous_yields_readings(self, gen_no_anomaly: HeartbeatDataGenerator) -> None:
        collected = []
        for reading in gen_no_anomaly.generate_continuous(interval=0.0):
            collected.append(reading)
            if len(collected) >= 40:
                gen_no_anomaly._running = False
                break
        assert len(collected) == 40

    def test_customer_ids_match_registry(self, gen_no_anomaly: HeartbeatDataGenerator) -> None:
        registry_ids = {c.customer_id for c in gen_no_anomaly.registry.get_all()}
        for reading in gen_no_anomaly.generate_batch():
            assert reading.customer_id in registry_ids

import uuid
from datetime import datetime
from unittest.mock import MagicMock

import pytest

from src.models import CustomerProfile, HeartRateStatus, HeartbeatReading


@pytest.fixture
def sample_customer() -> CustomerProfile:
    return CustomerProfile(
        customer_id=str(uuid.uuid4()),
        name="Alice Example",
        age=35,
        activity_level="moderate",
    )


@pytest.fixture
def normal_reading(sample_customer: CustomerProfile) -> HeartbeatReading:
    return HeartbeatReading(
        customer_id=sample_customer.customer_id,
        heart_rate=75,
        timestamp=datetime(2024, 6, 1, 12, 0, 0),
    )


@pytest.fixture
def critical_reading(sample_customer: CustomerProfile) -> HeartbeatReading:
    return HeartbeatReading(
        customer_id=sample_customer.customer_id,
        heart_rate=165,
        timestamp=datetime(2024, 6, 1, 12, 0, 5),
    )


@pytest.fixture
def mock_db() -> MagicMock:
    db = MagicMock()
    db.insert_readings_batch = MagicMock()
    db.insert_reading = MagicMock()
    return db

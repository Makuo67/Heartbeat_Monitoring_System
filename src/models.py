"""Domain models for the heartbeat monitoring pipeline."""
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Optional


class HeartRateStatus(str, Enum):
    NORMAL = "normal"
    BRADYCARDIA = "bradycardia"     # 40–59 bpm
    TACHYCARDIA = "tachycardia"     # 101–149 bpm
    CRITICAL_LOW = "critical_low"   # < 40 bpm
    CRITICAL_HIGH = "critical_high" # >= 150 bpm


def classify_heart_rate(bpm: int) -> HeartRateStatus:
    if bpm >= 150:
        return HeartRateStatus.CRITICAL_HIGH
    if bpm <= 40:
        return HeartRateStatus.CRITICAL_LOW
    if bpm > 100:
        return HeartRateStatus.TACHYCARDIA
    if bpm < 60:
        return HeartRateStatus.BRADYCARDIA
    return HeartRateStatus.NORMAL


@dataclass
class CustomerProfile:
    customer_id: str
    name: str
    age: int
    activity_level: str  # sedentary | moderate | active | athlete

    @property
    def base_heart_rate(self) -> int:
        """Age- and activity-adjusted resting heart rate baseline (minimum 55 bpm)."""
        base = 70
        if self.age > 60:
            base += 5
        elif self.age < 30:
            base -= 5
        offsets = {"sedentary": 10, "moderate": 0, "active": -10, "athlete": -20}
        return max(55, base + offsets.get(self.activity_level, 0))

    @property
    def heart_rate_std(self) -> float:
        """Standard deviation for the customer's heart rate distribution."""
        stds = {"sedentary": 12.0, "moderate": 10.0, "active": 9.0, "athlete": 7.0}
        return stds.get(self.activity_level, 10.0)


@dataclass
class HeartbeatReading:
    customer_id: str
    heart_rate: int
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc).replace(tzinfo=None))
    reading_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    status: Optional[HeartRateStatus] = field(default=None)

    def __post_init__(self) -> None:
        if self.status is None:
            self.status = classify_heart_rate(self.heart_rate)

    # ── Serialisation ──────────────────────────────────────────

    def to_dict(self) -> dict:
        return {
            "reading_id": self.reading_id,
            "customer_id": self.customer_id,
            "heart_rate": self.heart_rate,
            "timestamp": self.timestamp.isoformat(),
            "status": self.status.value,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict) -> "HeartbeatReading":
        return cls(
            reading_id=data["reading_id"],
            customer_id=data["customer_id"],
            heart_rate=int(data["heart_rate"]),
            timestamp=datetime.fromisoformat(data["timestamp"]),
            status=HeartRateStatus(data["status"]),
        )

    @classmethod
    def from_json(cls, raw: str) -> "HeartbeatReading":
        return cls.from_dict(json.loads(raw))

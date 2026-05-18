"""Message parsing helpers — isolated from the Kafka C extension for testability."""
from typing import Optional, Tuple

from src.models import HeartbeatReading


def parse_message(msg) -> Optional[HeartbeatReading]:
    """Deserialise a Kafka message value into a HeartbeatReading.

    Returns None on any parse failure; the caller is responsible for logging
    so that this function stays free of side effects and is safely testable.
    """
    try:
        return HeartbeatReading.from_json(msg.value().decode("utf-8"))
    except Exception:
        return None

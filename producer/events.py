from dataclasses import dataclass
from datetime import UTC, datetime
import json
from uuid import UUID

Readings = tuple[tuple[str, float], ...]


def utc_timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass(frozen=True, slots=True)
class Measurement:
    event_id: UUID
    device_id: str
    device_type: str
    event_time: datetime
    readings: Readings

    def publish(self, published_at: datetime) -> "Message":
        payload = {
            "schema_version": 1,
            "event_id": str(self.event_id),
            "device_id": self.device_id,
            "device_type": self.device_type,
            "event_time": utc_timestamp(self.event_time),
            "published_at": utc_timestamp(published_at),
            "readings": dict(self.readings),
        }
        encoded = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
        return Message(self.device_id, encoded)


@dataclass(frozen=True, slots=True)
class Message:
    device_id: str
    payload: bytes

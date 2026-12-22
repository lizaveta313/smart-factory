"""Python records at the Kafka boundary and after validation."""

from base64 import b64encode
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MILLISECOND = timedelta(milliseconds=1)
PAYLOAD_LIMIT = 4096


def epoch_ms(timestamp: datetime) -> int:
    return (timestamp - EPOCH) // MILLISECOND


@dataclass(frozen=True, slots=True)
class RawKafkaRecord:
    topic: str
    partition: int
    offset: int
    kafka_timestamp_ms: int
    raw_key: bytes | None
    raw_value: bytes | None


@dataclass(frozen=True, slots=True)
class ValidatedEvent:
    schema_version: int
    event_id: str
    device_id: str
    device_type: str
    event_time_ms: int
    published_at_ms: int
    readings_milli: dict[str, int]
    source: RawKafkaRecord


class Reason(StrEnum):
    ENCODING = "invalid_encoding"
    JSON = "invalid_json"
    SCHEMA = "invalid_schema"
    VERSION = "unsupported_schema_version"
    KEY = "key_mismatch"
    DEVICE = "unknown_device"
    PROFILE = "invalid_profile"
    TIMESTAMP = "invalid_timestamp"
    TOO_LATE = "too_late"


@dataclass(frozen=True, slots=True)
class RejectedEvent:
    source: RawKafkaRecord
    reason: Reason
    detail: str
    event_id: str | None = None
    device_id: str | None = None

    def as_message(self) -> dict[str, str | int | bool | None]:
        payload = self.source.raw_value
        size = len(payload) if payload is not None else 0
        return {
            "schema_version": 1,
            "topic": self.source.topic,
            "partition": self.source.partition,
            "offset": self.source.offset,
            "reason": self.reason,
            "detail": self.detail[:256],
            "event_id": self.event_id,
            "device_id": self.device_id,
            "payload_base64": b64encode(payload[:PAYLOAD_LIMIT]).decode("ascii") if payload is not None else None,
            "payload_size_bytes": size,
            "truncated": size > PAYLOAD_LIMIT,
        }

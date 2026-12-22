"""Validate raw Kafka records without a dependency on Flink or Kafka clients."""

from datetime import datetime
from decimal import Decimal, InvalidOperation
import json
import re
from uuid import UUID

from jsonschema import Draft202012Validator, FormatChecker

from producer.catalog import CONTRACTS, build_catalog, load_profiles
from processor.models import RawKafkaRecord, Reason, RejectedEvent, ValidatedEvent, epoch_ms

TIMESTAMP_FIELDS = {"event_time", "published_at"}
SKEW_MS = 2000


class InvalidJSON(ValueError):
    pass


def unique_object(items: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(items)
    if len(result) != len(items):
        raise InvalidJSON("Duplicate JSON property")
    return result


def reject_constant(_: str) -> None:
    raise InvalidJSON("Non-finite JSON number")


def uuid_v5(value: object, formats: FormatChecker) -> str | None:
    if isinstance(value, str) and formats.conforms(value, "uuid") and UUID(value).version == 5:
        return value
    return None


class EventValidator:
    def __init__(self, device_count: int) -> None:
        schema = json.loads((CONTRACTS / "sensor-event-v1.schema.json").read_text(encoding="utf-8"))
        self.formats = FormatChecker()

        @self.formats.checks("date-time", raises=ValueError)
        def calendar_datetime(value: object) -> bool:
            return not isinstance(value, str) or datetime.fromisoformat(value).utcoffset() is not None

        Draft202012Validator.check_schema(schema)
        self.schema = Draft202012Validator(schema, format_checker=self.formats)
        self.device_pattern = re.compile(schema["properties"]["device_id"]["pattern"])
        self.timestamp_pattern = re.compile(schema["$defs"]["utc_ms"]["pattern"])
        available_types = schema["properties"]["device_type"]["enum"]
        profiles = load_profiles()
        if len(available_types) != len(profiles) or set(available_types) != {profile.device_type for profile in profiles}:
            raise ValueError("Equipment types do not match Sensor Event v1")
        if any(type(profile.profile_version) is not int or profile.profile_version != 1 for profile in profiles):
            raise ValueError("Expected equipment profile version 1")
        if (len({profile.id_prefix for profile in profiles}) != len(profiles)
                or any(not self.device_pattern.fullmatch(f"{profile.id_prefix}-001") for profile in profiles)):
            raise ValueError("Equipment profiles have duplicate or invalid ID prefixes")
        self.catalog = {device.device_id: device for device in build_catalog(device_count)}
        if len(self.catalog) != device_count or any(not self.device_pattern.fullmatch(key) for key in self.catalog):
            raise ValueError("Equipment catalog has duplicate or invalid device IDs")
        self.sensor_names = {
            profile.device_type: frozenset(sensor.name for sensor in profile.sensors) for profile in profiles
        }

    def validate(self, record: RawKafkaRecord) -> ValidatedEvent | RejectedEvent:
        if record.raw_value is None:
            return RejectedEvent(record, Reason.SCHEMA, "Kafka value is null")
        try:
            text = record.raw_value.decode("utf-8")
        except UnicodeDecodeError:
            return RejectedEvent(record, Reason.ENCODING, "Kafka value is not UTF-8")
        try:
            data = json.loads(text, parse_float=Decimal, parse_constant=reject_constant, object_pairs_hook=unique_object)
        except InvalidJSON as error:
            return RejectedEvent(record, Reason.JSON, str(error))
        except (ValueError, InvalidOperation, RecursionError):
            return RejectedEvent(record, Reason.JSON, "Invalid or unsupported JSON document")
        if not isinstance(data, dict):
            return RejectedEvent(record, Reason.SCHEMA, "Expected a JSON object")

        event_id = uuid_v5(data.get("event_id"), self.formats)
        device_id = data.get("device_id")
        if not isinstance(device_id, str) or not self.device_pattern.fullmatch(device_id):
            device_id = None

        def reject(reason: Reason, detail: str) -> RejectedEvent:
            return RejectedEvent(record, reason, detail, event_id, device_id)

        version = data.get("schema_version")
        if type(version) is not int:
            return reject(Reason.SCHEMA, "schema_version must be a JSON integer")
        if version != 1:
            return reject(Reason.VERSION, "Unsupported schema_version")
        invalid_time = False
        for error in self.schema.iter_errors(data):
            if error.path and error.path[0] in TIMESTAMP_FIELDS:
                invalid_time = True
            else:
                return reject(Reason.SCHEMA, "Value does not match Sensor Event v1")
        if event_id is None or device_id is None:
            return reject(Reason.SCHEMA, "Expected UUIDv5 event_id and a valid device_id")

        readings = {name: Decimal(value) for name, value in data["readings"].items()}
        if any(value.as_tuple().exponent < -3 for value in readings.values()):
            return reject(Reason.SCHEMA, "Readings must have at most three decimal places")
        if invalid_time or any(not self.timestamp_pattern.fullmatch(data[name]) for name in TIMESTAMP_FIELDS):
            return reject(Reason.TIMESTAMP, "Expected valid UTC timestamps with milliseconds and Z")
        if record.raw_key != device_id.encode("utf-8"):
            return reject(Reason.KEY, "Kafka key must match device_id")
        device = self.catalog.get(device_id)
        if device is None:
            return reject(Reason.DEVICE, "Device is outside the configured catalog")
        if data["device_type"] != device.device_type:
            return reject(Reason.PROFILE, "device_type does not match the catalog")
        if readings.keys() != self.sensor_names[device.device_type]:
            return reject(Reason.PROFILE, "Readings do not match the profile sensor set")

        event_time = epoch_ms(datetime.fromisoformat(data["event_time"]))
        published_at = epoch_ms(datetime.fromisoformat(data["published_at"]))
        if published_at < event_time - SKEW_MS:
            return reject(Reason.TIMESTAMP, "published_at precedes event_time by more than 2000 ms")
        if published_at > record.kafka_timestamp_ms + SKEW_MS:
            return reject(Reason.TIMESTAMP, "published_at exceeds Kafka LogAppendTime by more than 2000 ms")
        return ValidatedEvent(
            version, event_id, device_id, device.device_type, event_time, published_at,
            {name: int(value * 1000) for name, value in readings.items()}, record,
        )

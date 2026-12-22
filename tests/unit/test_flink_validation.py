from base64 import b64decode
from dataclasses import replace
from datetime import datetime
import json
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from jsonschema import Draft202012Validator, FormatChecker
import pytest

from processor.config import GROUP_ID, JobConfig, OffsetRange
from processor.models import RawKafkaRecord, Reason, RejectedEvent, ValidatedEvent, epoch_ms
from processor.validation import EventValidator
from producer.catalog import CONTRACTS, build_catalog, load_profiles

TIME = "2024-01-02T03:04:05.123Z"
TIME_MS = epoch_ms(datetime.fromisoformat(TIME))
REJECTED = Draft202012Validator(
    json.loads((CONTRACTS / "rejected-event-v1.schema.json").read_text()), format_checker=FormatChecker(),
)


def event(device_index: int = 0, **changes: object) -> dict:
    device = build_catalog(20)[device_index]
    return {
        "schema_version": 1, "event_id": str(uuid5(NAMESPACE_URL, device.device_id)),
        "device_id": device.device_id, "device_type": device.device_type,
        "event_time": TIME, "published_at": TIME,
        "readings": {sensor.name: sensor.minimum for sensor in device.sensors},
    } | changes


def raw(data: dict | bytes | None, key: bytes | None = b"motor-001", append_ms: int = TIME_MS) -> RawKafkaRecord:
    payload = json.dumps(data).encode() if isinstance(data, dict) else data
    return RawKafkaRecord("sensor-events", 2, 43, append_ms, key, payload)


def fixture_readings(**values: object) -> dict:
    return event()["readings"] | values


def reading_literal(token: bytes) -> bytes:
    data = event(readings=fixture_readings(temperature_c="number-token"))
    return json.dumps(data).encode().replace(b'"number-token"', token)


@pytest.fixture(scope="module")
def validator() -> EventValidator:
    return EventValidator(20)


@pytest.mark.parametrize("count", [1, 20, 27])
def test_catalog_matches_producer(count: int) -> None:
    assert tuple(EventValidator(count).catalog.values()) == build_catalog(count)


@pytest.mark.parametrize("index", range(5))
def test_all_equipment_and_historical_replay(index: int, validator: EventValidator) -> None:
    data = event(index)
    record = raw(data, data["device_id"].encode())
    result = validator.validate(record)
    assert isinstance(result, ValidatedEvent)
    assert result.source == record and result.event_time_ms == result.published_at_ms == TIME_MS
    assert result.device_type == data["device_type"] and result.event_id == data["event_id"]
    assert result.readings_milli == {name: round(value * 1000) for name, value in data["readings"].items()}


def test_exact_thousandths_and_working_threshold(validator: EventValidator) -> None:
    record = raw(event(readings=fixture_readings(temperature_c=-0.001, vibration_mm_s=4.501, power_kw=7.013)))
    result = validator.validate(record)
    assert isinstance(result, ValidatedEvent)
    assert result.readings_milli == {"temperature_c": -1, "vibration_mm_s": 4501, "power_kw": 7013}


@pytest.mark.parametrize("low,high", [(-100, 0), (300, 100)])
def test_inclusive_absolute_bounds(low: int, high: int, validator: EventValidator) -> None:
    result = validator.validate(raw(event(readings=fixture_readings(temperature_c=low, vibration_mm_s=high))))
    assert isinstance(result, ValidatedEvent)
    assert result.readings_milli["temperature_c"] == low * 1000
    assert result.readings_milli["vibration_mm_s"] == high * 1000


@pytest.mark.parametrize(("record", "reason"), [
    (raw(None), Reason.SCHEMA), (raw(b"\xff"), Reason.ENCODING), (raw(b"{"), Reason.JSON),
    (raw(b""), Reason.JSON), (raw(b"[]"), Reason.SCHEMA), (raw(b"null"), Reason.SCHEMA),
    (raw(b'{"a":1,"a":2}'), Reason.JSON), (raw(b'{"a":{"b":1,"b":2}}'), Reason.JSON),
    (raw({k: v for k, v in event().items() if k != "published_at"}), Reason.SCHEMA),
    (raw(event(extra=True)), Reason.SCHEMA), (raw(event(schema_version=2)), Reason.VERSION),
    (raw(event(schema_version=True)), Reason.SCHEMA), (raw(event(schema_version=1.0)), Reason.SCHEMA),
    (raw(event(event_id="not-uuid")), Reason.SCHEMA),
    (raw(event(event_id="169b2721-9bd5-4109-ae52-8621a3f3818c")), Reason.SCHEMA),
    (raw(event(event_time="2024-02-31T03:04:05.123Z")), Reason.TIMESTAMP),
    (raw(event(event_time="2024-01-02T03:04:05.123+00:00")), Reason.TIMESTAMP),
    (raw(event(event_time="2024-01-02T03:04:05Z")), Reason.TIMESTAMP),
    (raw(event(event_time=TIME + "\n")), Reason.TIMESTAMP),
    (raw(event(event_time=None)), Reason.TIMESTAMP),
    (raw(event(device_id="motor-001\n")), Reason.SCHEMA),
    (raw(event(), b"\x00"), Reason.KEY), (raw(event(), None), Reason.KEY),
    (raw(event(), b""), Reason.KEY), (raw(event(), b"\xff"), Reason.KEY),
    (raw(event(device_id="motor-999"), b"motor-999"), Reason.DEVICE),
    (raw(event(device_type="compressor")), Reason.PROFILE),
    (raw(event(readings={"power_kw": 10})), Reason.PROFILE),
    (raw(event(readings=fixture_readings(pressure_bar=1))), Reason.PROFILE),
    (raw(event(readings=fixture_readings(extra_sensor=1))), Reason.SCHEMA),
    (raw(event(readings=fixture_readings(temperature_c=float("nan")))), Reason.JSON),
    (raw(event(readings=fixture_readings(temperature_c=float("inf")))), Reason.JSON),
    (raw(event(readings=fixture_readings(temperature_c=-float("inf")))), Reason.JSON),
    (raw(event(readings=fixture_readings(temperature_c=True))), Reason.SCHEMA),
    (raw(event(readings=fixture_readings(temperature_c=-100.001))), Reason.SCHEMA),
    (raw(event(readings=fixture_readings(temperature_c=300.001))), Reason.SCHEMA),
    (raw(event(readings=fixture_readings(power_kw=1.2229))), Reason.SCHEMA),
    (raw(reading_literal(b"35.0000")), Reason.SCHEMA),
    (raw(reading_literal(b"35e-1000000000")), Reason.SCHEMA),
    (raw(reading_literal(b"35e999999999999999999999")), Reason.JSON),
    (raw(b"9" * 5000), Reason.JSON), (raw(b"[" * 2000 + b"]" * 2000), Reason.JSON),
])
def test_expected_rejections(record: RawKafkaRecord, reason: Reason, validator: EventValidator) -> None:
    result = validator.validate(record)
    assert isinstance(result, RejectedEvent) and result.reason == reason
    REJECTED.validate(result.as_message())


@pytest.mark.parametrize(("event_time", "append_shift", "valid"), [
    ("2024-01-02T03:04:07.122Z", 0, True), ("2024-01-02T03:04:07.123Z", 0, True),
    ("2024-01-02T03:04:07.124Z", 0, False), (TIME, -1999, True),
    (TIME, -2000, True), (TIME, -2001, False),
])
def test_timestamp_boundaries(event_time: str, append_shift: int, valid: bool, validator: EventValidator) -> None:
    result = validator.validate(raw(event(event_time=event_time), append_ms=TIME_MS + append_shift))
    if valid:
        assert isinstance(result, ValidatedEvent)
    else:
        assert isinstance(result, RejectedEvent) and result.reason == Reason.TIMESTAMP


@pytest.mark.parametrize(("data", "reason", "event_known", "device_known"), [
    (event(schema_version=9, event_time=None, device_type="compressor"), Reason.VERSION, True, True),
    (event(event_time=None, event_id="bad"), Reason.SCHEMA, False, True),
    (event(event_time=TIME + "\n", device_id="wrong_id"), Reason.SCHEMA, True, False),
    (event(event_time=None), Reason.TIMESTAMP, True, True),
    (event(device_id="motor-999", device_type="compressor"), Reason.KEY, True, True),
])
def test_rejection_precedence_and_checked_identifiers(data: dict, reason: Reason, event_known: bool,
                                                      device_known: bool, validator: EventValidator) -> None:
    result = validator.validate(raw(data, None))
    assert isinstance(result, RejectedEvent) and result.reason == reason
    assert result.event_id == (data["event_id"] if event_known else None)
    assert result.device_id == (data["device_id"] if device_known else None)


@pytest.mark.parametrize("payload", [None, b"", b"?" * 4095, b"?" * 4096, b"?" * 4097])
def test_rejected_base64_and_length(payload: bytes | None, validator: EventValidator) -> None:
    result = validator.validate(raw(payload))
    assert isinstance(result, RejectedEvent)
    message = result.as_message()
    REJECTED.validate(message)
    assert message["payload_size_bytes"] == len(payload or b"")
    assert message["truncated"] == (len(payload or b"") > 4096)
    if payload is None:
        assert message["payload_base64"] is None
    else:
        assert b64decode(message["payload_base64"], validate=True) == payload[:4096]
    assert len(replace(result, detail="x" * 300).as_message()["detail"]) == 256


@pytest.mark.parametrize("change", ["version", "prefix", "type", "sensor", "threshold", "precision"])
def test_incompatible_catalog_is_detected(change: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    catalog = json.loads((CONTRACTS / "equipment-v1.json").read_text())
    profile = catalog["profiles"][0]
    if change == "version":
        catalog["profile_version"] = 2
    elif change == "prefix":
        profile["id_prefix"] = catalog["profiles"][1]["id_prefix"]
    elif change == "type":
        profile["device_type"] = "unexpected"
    elif change == "sensor":
        profile["sensors"]["extra_sensor"] = [0, 1]
    elif change == "threshold":
        profile["sensors"]["temperature_c"][0] = -101
    else:
        profile["sensors"]["temperature_c"][0] = 30.0001
    (tmp_path / "equipment-v1.json").write_text(json.dumps(catalog))
    (tmp_path / "sensor-event-v1.schema.json").write_bytes((CONTRACTS / "sensor-event-v1.schema.json").read_bytes())
    monkeypatch.setattr("producer.catalog.CONTRACTS", tmp_path)
    load_profiles.cache_clear()
    try:
        with pytest.raises((ValueError, KeyError)):
            EventValidator(1)
    finally:
        load_profiles.cache_clear()


def test_configuration_defaults() -> None:
    config = JobConfig.from_env({})
    assert (config.group, config.parallelism, config.max_parallelism, config.device_count) == (GROUP_ID, 2, 128, 20)
    assert (config.out_of_order_ms, config.watermark_interval_ms, config.idle_ms) == (5000, 200, 15000)
    assert JobConfig.from_env({"DEVICE_COUNT": "100001"}).device_count == 100001
    assert OffsetRange.parse("partition:0,offset:1", "partition:0,offset:2").end == {0: 2}


@pytest.mark.parametrize(("key", "value"), [
    ("FLINK_PARALLELISM", "129"), ("FLINK_MAX_PARALLELISM", "0"), ("FLINK_KAFKA_GROUP_ID", ""),
    ("FLINK_OUT_OF_ORDER_MS", "-1"), ("FLINK_WATERMARK_INTERVAL_MS", "0"), ("FLINK_IDLE_TIMEOUT_MS", "0"),
    ("FLINK_CHECKPOINT_INTERVAL_MS", "0"), ("DEVICE_COUNT", "0"), ("KAFKA_BOOTSTRAP_SERVERS", "kafka:0"),
    ("KAFKA_TOPIC", ".."), ("KAFKA_REJECTED_TOPIC", "sensor-events"),
])
def test_invalid_configuration(key: str, value: str) -> None:
    with pytest.raises(ValueError):
        JobConfig.from_env({key: value})


@pytest.mark.parametrize(("start", "end"), [
    ("", "partition:0,offset:0"), ("partition:1,offset:0", "partition:0,offset:0"),
    ("partition:0,offset:2", "partition:0,offset:1"),
    ("partition:0,offset:0;partition:0,offset:1", "partition:0,offset:5"),
])
def test_invalid_offset_bounds(start: str, end: str) -> None:
    with pytest.raises(ValueError):
        OffsetRange.parse(start, end)

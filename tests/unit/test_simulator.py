from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta
from itertools import islice
import json
import os
from uuid import uuid5

import pytest

from producer.catalog import build_catalog, load_profiles
from producer.config import Config, DEMO_START
from producer.events import Message
from producer.generator import generate
from producer.output import JsonLinesOutput
from producer.scheduler import DRAIN_NS, SECOND, VirtualClock, run

EXPECTED_SENSORS = {
    "electric_motor": {"temperature_c", "vibration_mm_s", "power_kw"},
    "hydraulic_pump": {"temperature_c", "vibration_mm_s", "pressure_bar", "power_kw"},
    "compressor": {"temperature_c", "vibration_mm_s", "pressure_bar", "power_kw"},
    "conveyor": {"temperature_c", "vibration_mm_s", "power_kw"},
    "industrial_cooling_system": {"temperature_c", "pressure_bar", "humidity_pct", "power_kw"},
}


def config(**env: str) -> Config:
    return Config.from_env(env, DEMO_START, virtual=True)


def test_catalog_balance_sensor_sets_and_prefix_stability() -> None:
    base = build_catalog(20)
    expanded = build_catalog(27)
    assert Counter(device.device_type for device in base) == dict.fromkeys(EXPECTED_SENSORS, 4)
    assert expanded[:20] == base
    assert [device.device_id for device in base[:5]] == [
        "motor-001", "pump-001", "compressor-001", "conveyor-001", "cooling-001",
    ]
    assert list(Counter(device.device_type for device in expanded).values()) == [6, 6, 5, 5, 5]
    assert len({device.device_id for device in expanded}) == 27
    assert build_catalog(1) == base[:1]
    for device in base:
        assert {sensor.name for sensor in device.sensors} == EXPECTED_SENSORS[device.device_type]
        assert device.profile_version == 1
        assert device.display_name


@pytest.mark.parametrize(("name", "raw"), [
    ("DEVICE_COUNT", "0"), ("DEVICE_COUNT", "-1"), ("DEVICE_COUNT", "2.5"), ("DEVICE_COUNT", ""),
    ("EVENTS_PER_SECOND", "0"), ("EVENTS_PER_SECOND", "-2"), ("EVENTS_PER_SECOND", "inf"),
    ("EVENTS_PER_SECOND", "nan"), ("EVENTS_PER_SECOND", "1e-9999"), ("EVENTS_PER_SECOND", "fast"),
    ("ANOMALY_PROBABILITY", "-0.01"), ("ANOMALY_PROBABILITY", "1.01"),
    ("LATE_EVENT_PROBABILITY", "nan"), ("LATE_EVENT_PROBABILITY", "1.1"),
    ("RANDOM_SEED", "abc"), ("RUN_ID", "bad"), ("START_TIME_UTC", "2026-02-29T00:00:00Z"),
    ("START_TIME_UTC", "2026-12-09T00:00:00"), ("START_TIME_UTC", "2026-12-09T00:00:00+03:00"),
    ("LATE_DELAY_MIN_MS", "-1"), ("LATE_DELAY_MAX_MS", "999"), ("LATE_DELAY_MAX_MS", "1.2"),
    ("LATE_QUEUE_CAPACITY", "0"), ("LATE_QUEUE_CAPACITY", "100001"),
])
def test_config_errors(name: str, raw: str) -> None:
    with pytest.raises(ValueError, match=name):
        config(**{name: raw})


def test_config_boundaries_and_new_live_runs() -> None:
    settings = config(
        DEVICE_COUNT="1", EVENTS_PER_SECOND="0.125", ANOMALY_PROBABILITY="0",
        LATE_EVENT_PROBABILITY="1", LATE_DELAY_MIN_MS="0", LATE_DELAY_MAX_MS="0",
        LATE_QUEUE_CAPACITY="100000", START_TIME_UTC="2026-12-09T09:00:00+00:00",
    )
    assert settings.device_count == 1 and settings.rate == 0.125
    assert settings.start_time == DEMO_START
    assert settings.late_min_ms == settings.late_max_ms == 0
    assert settings.queue_capacity == 100_000
    first = Config.from_env({}, DEMO_START)
    second = Config.from_env({"RUN_ID": "", "RANDOM_SEED": "", "START_TIME_UTC": ""}, DEMO_START)
    assert first.run_id != second.run_id
    assert first.start_time == second.start_time == DEMO_START
    assert first.seed is second.seed is None


def test_reproducibility_ids_and_scheduled_times() -> None:
    settings = config(EVENTS_PER_SECOND="3", RANDOM_SEED="19")
    first = list(islice(generate(settings), 300))
    assert first == list(islice(generate(settings), 300))
    changed = list(islice(generate(replace(settings, seed=20)), 300))
    counters: Counter[str] = Counter()
    ids = set()
    for i, (plan, other) in enumerate(zip(first, changed, strict=True)):
        event = plan.measurement
        counters[event.device_id] += 1
        assert event.event_id == uuid5(settings.run_id, f"{event.device_id}:{counters[event.device_id]}")
        assert event.event_id.version == 5
        assert event.event_time == DEMO_START + timedelta(microseconds=i * 1_000_000 // 3)
        assert event.event_id == other.measurement.event_id
        assert event.event_time == other.measurement.event_time
        ids.add(event.event_id)
    assert len(ids) == len(first)
    assert any(a.measurement.readings != b.measurement.readings for a, b in zip(first, changed, strict=True))
    assert [plan.delay_ms for plan in first] != [plan.delay_ms for plan in changed]


def test_anomaly_probability_endpoints_and_smooth_baseline() -> None:
    devices = {device.device_id: device for device in build_catalog(20)}
    normal = generate(config(ANOMALY_PROBABILITY="0"))
    anomalous = generate(config(ANOMALY_PROBABILITY="1"))
    prior: dict[str, dict[str, float]] = {}
    seen = set()
    for _ in range(600):
        baseline, excursion = next(normal), next(anomalous)
        assert not baseline.anomalous and excursion.anomalous
        device = devices[baseline.measurement.device_id]
        assert baseline.measurement.event_id == excursion.measurement.event_id
        assert baseline.delay_ms == excursion.delay_ms
        standard = dict(baseline.measurement.readings)
        changed = dict(excursion.measurement.readings)
        assert standard.keys() == changed.keys()
        differences = []
        for sensor in device.sensors:
            name = sensor.name
            assert sensor.minimum <= standard[name] <= sensor.maximum
            if device.device_id in prior:
                assert abs(standard[name] - prior[device.device_id][name]) < 0.1 * (sensor.maximum - sensor.minimum)
            if standard[name] != changed[name]:
                differences.append(name)
                assert not sensor.minimum <= changed[name] <= sensor.maximum
                assert any(lo <= round(changed[name] * 1000) <= hi for lo, hi in sensor.anomaly_ranges)
                seen.add((device.device_type, name))
        assert len(differences) == 1
        prior[device.device_id] = standard
    assert seen == {(profile.device_type, sensor.name) for profile in load_profiles() for sensor in profile.sensors}


class Capture:
    def __init__(self, clock: VirtualClock) -> None:
        self.clock = clock
        self.records: list[tuple[int, Message]] = []

    def send(self, message: Message, timeout_seconds: float) -> None:
        assert 0 < timeout_seconds <= 1
        self.records.append((self.clock.now_ns(), message))


def test_delay_overtaking_and_publication_clock() -> None:
    settings = config(LATE_EVENT_PROBABILITY="0", EVENTS_PER_SECOND="10")
    plans = list(islice(generate(settings), 4))
    plans[0] = replace(plans[0], delay_ms=1000)
    clock = VirtualClock(DEMO_START)
    capture = Capture(clock)
    metrics = run(settings, iter(plans), clock, capture, lambda: False, lambda *_: None, limit=4)
    assert [ns for ns, _ in capture.records] == [100_000_000, 200_000_000, 300_000_000, SECOND]
    assert [msg.device_id for _, msg in capture.records] == ["pump-001", "compressor-001", "conveyor-001", "motor-001"]
    last = capture.records[-1][1]
    event = json.loads(last.payload)
    assert event["event_time"] == "2026-12-09T09:00:00.000Z"
    assert event["published_at"] == "2026-12-09T09:00:01.000Z"
    assert last == plans[0].measurement.publish(DEMO_START + timedelta(seconds=1))
    assert metrics.delayed == metrics.queue_peak == 1
    assert metrics.emitted == 4 and metrics.unpublished == 0


def test_backpressure_and_fifo_for_equal_deadlines() -> None:
    settings = config(LATE_QUEUE_CAPACITY="2", EVENTS_PER_SECOND="10")
    plans = list(islice(generate(settings), 4))
    delays = (1000, 900, None, None)
    plans = [replace(plan, delay_ms=delay) for plan, delay in zip(plans, delays, strict=True)]
    clock = VirtualClock(DEMO_START)
    capture = Capture(clock)
    metrics = run(settings, iter(plans), clock, capture, lambda: False, lambda *_: None, limit=4)
    assert [ns for ns, _ in capture.records] == [SECOND, SECOND, SECOND, SECOND + 100_000_000]
    assert [msg.device_id for _, msg in capture.records] == [plan.measurement.device_id for plan in plans]
    assert metrics.queue_peak == 2
    assert metrics.backpressure_count == 1
    assert metrics.unpublished == 0


def test_timing_uses_fixed_origin_and_skips_catchup() -> None:
    settings = config(EVENTS_PER_SECOND="3", LATE_EVENT_PROBABILITY="0")
    clock = VirtualClock(DEMO_START)
    capture = Capture(clock)
    run(settings, generate(settings), clock, capture, lambda: False, lambda *_: None, limit=301)
    assert [ns for ns, _ in capture.records] == [i * SECOND // 3 for i in range(301)]

    class StallingOutput(Capture):
        def send(self, message: Message, timeout_seconds: float) -> None:
            super().send(message, timeout_seconds)
            if len(self.records) == 1:
                clock.wait_ns(10 * SECOND)

    clock = VirtualClock(DEMO_START)
    stalled = StallingOutput(clock)
    run(settings, generate(settings), clock, stalled, lambda: False, lambda *_: None, limit=4)
    assert [ns for ns, _ in stalled.records] == [0, 10 * SECOND, 10 * SECOND + SECOND // 3, 10 * SECOND + 2 * SECOND // 3]


def test_stop_drains_ready_events_and_accounts_for_expired_tail() -> None:
    settings = config(EVENTS_PER_SECOND="2", LATE_EVENT_PROBABILITY="0")
    plans = list(islice(generate(settings), 2))
    plans[0] = replace(plans[0], delay_ms=1500)
    plans[1] = replace(plans[1], delay_ms=60000)
    clock = VirtualClock(DEMO_START)
    capture = Capture(clock)
    reports = []
    metrics = run(
        settings, iter(plans), clock, capture, lambda: clock.now_ns() >= SECOND,
        lambda kind, stats: reports.append((kind, stats)),
    )
    assert clock.now_ns() == SECOND + DRAIN_NS
    assert [ns for ns, _ in capture.records] == [1_500_000_000]
    assert (metrics.generated, metrics.offered, metrics.emitted, metrics.unpublished) == (2, 1, 1, 1)
    assert metrics.queue_size == 0
    assert reports[-1][0] == "finished"
    assert reports[-1][1]["drain_seconds"] == 12
    assert any(kind == "progress" and stats["queue_size"] == 1 for kind, stats in reports)


def test_output_failure_counts_failed_and_pending() -> None:
    settings = config(LATE_EVENT_PROBABILITY="0")
    plans = list(islice(generate(settings), 2))
    plans[0] = replace(plans[0], delay_ms=1000)
    clock = VirtualClock(DEMO_START)
    final = []

    class BrokenOutput:
        def send(self, message: Message, timeout_seconds: float) -> None:
            raise BrokenPipeError

    with pytest.raises(BrokenPipeError):
        run(settings, iter(plans), clock, BrokenOutput(), lambda: False, lambda _, stats: final.append(stats))
    assert (final[-1]["generated"], final[-1]["offered"], final[-1]["emitted"], final[-1]["unpublished"]) == (2, 1, 0, 2)


def test_full_pipe_obeys_output_timeout() -> None:
    read_fd, write_fd = os.pipe()
    try:
        output = JsonLinesOutput(write_fd)
        try:
            while True:
                try:
                    os.write(write_fd, b"x" * 512)
                except BlockingIOError:
                    break
            with pytest.raises(TimeoutError, match="blocked"):
                output.send(Message("motor-001", b"x" * 511), 0.01)
        finally:
            output.restore()
        assert os.get_blocking(write_fd)
    finally:
        os.close(write_fd)
        os.close(read_fd)

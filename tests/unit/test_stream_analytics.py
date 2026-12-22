"""Verify Stage 5B arithmetic and business rules without Flink dependencies."""

import pytest

from processor.analytics import (
    MAX_LONG, Accumulator, Outcome, SensorAccumulator, accumulate, average_milli, base_start, classify,
    closing_timers, find_anomalies, merge, working_thresholds,
)
from processor.config import JobConfig, TEST_GROUP


@pytest.mark.parametrize(("timestamp", "start"), [
    (-10001, -20000), (-10000, -10000), (-1, -10000), (0, 0), (9999, 0), (10000, 10000),
    (1704164650000, 1704164650000), (1704164659999, 1704164650000), (1704164660000, 1704164660000),
])
def test_epoch_aligned_bases(timestamp: int, start: int) -> None:
    assert base_start(timestamp) == start


def test_timer_schedule_and_last_use() -> None:
    start = 10_000
    timers = closing_timers(start)
    assert list(timers) == [19999, 29999, 39999, 49999, 59999, 69999]
    for timer in timers:
        end = timer + 1
        assert end - 60_000 <= start and start + 10_000 <= end
    assert timers[-1] + 1 - 60_000 == start
    assert timers[-1] + 1 + 10_000 - 60_000 > start
    assert set(timers) & set(closing_timers(20_000)) == set(timers[1:])


def test_accumulate_and_merge_with_gaps_and_unequal_counts() -> None:
    first = accumulate(None, {"temperature_c": -5001})
    for reading in (2002, 2002):
        first = accumulate(first, {"temperature_c": reading})
    assert first == Accumulator(3, {"temperature_c": SensorAccumulator(3, -997, -5001, 2002)})
    third = accumulate(None, {"temperature_c": 6000, "power_kw": 18000})
    last = accumulate(None, {"temperature_c": 1001})
    total = merge([first, None, third, None, None, last])
    assert total == Accumulator(5, {
        "temperature_c": SensorAccumulator(5, 6004, -5001, 6000),
        "power_kw": SensorAccumulator(1, 18000, 18000, 18000),
    })
    assert average_milli(total.sensors["temperature_c"].sum_milli, 5) == 1201
    assert merge([None] * 6) == Accumulator(0, {})


@pytest.mark.parametrize(("total", "count", "expected"), [
    (1, 2, 0), (3, 2, 2), (5, 2, 2), (-1, 2, 0), (-3, 2, -2), (-5, 2, -2),
    (11, 3, 4), (-11, 3, -4), (13, 3, 4), (-13, 3, -4),
    (MAX_LONG * 999 + 500, MAX_LONG, 999),
])
def test_exact_half_even(total: int, count: int, expected: int) -> None:
    assert average_milli(total, count) == expected


def test_serialization_bounds_and_wide_merge_sum() -> None:
    large_sum = Accumulator(2, {"power_kw": SensorAccumulator(2, MAX_LONG, 0, MAX_LONG)})
    assert merge([large_sum, large_sum]).sensors["power_kw"].sum_milli == MAX_LONG * 2
    with pytest.raises(OverflowError, match="interval sum"):
        accumulate(large_sum, {"power_kw": 1})
    large_count = Accumulator(MAX_LONG, {"power_kw": SensorAccumulator(MAX_LONG, 0, 0, 0)})
    with pytest.raises(OverflowError, match="event count"):
        accumulate(large_count, {"power_kw": 0})


@pytest.mark.parametrize(("seen", "timestamp", "expected"), [
    (False, 999, Outcome.TOO_LATE), (False, 1000, Outcome.TOO_LATE), (False, 1001, Outcome.ACCEPTED),
    (True, 999, Outcome.DUPLICATE), (True, 1000, Outcome.DUPLICATE), (True, 1001, Outcome.DUPLICATE),
])
def test_duplicate_precedes_inclusive_cutoff(seen: bool, timestamp: int, expected: Outcome) -> None:
    assert classify(seen, timestamp, 1000) == expected


@pytest.mark.parametrize("device_type", working_thresholds())
def test_profile_boundaries_and_anomalies_in_aggregates(device_type: str) -> None:
    profile = working_thresholds()[device_type]
    _, thresholds = profile
    for boundary in (0, 1):
        assert find_anomalies({name: limits[boundary] for name, limits in thresholds.items()}, profile) == []
    readings = {name: low - 1 if i % 2 == 0 else high + 1
                for i, (name, (low, high)) in enumerate(thresholds.items())}
    anomalies = find_anomalies(readings, profile)
    assert len(anomalies) == len(thresholds)
    bucket = accumulate(None, readings)
    for i, anomaly in enumerate(anomalies):
        boundary = i % 2
        assert anomaly.value_milli == readings[anomaly.sensor]
        assert anomaly.threshold_milli == thresholds[anomaly.sensor][boundary]
        assert anomaly.direction == ("below", "above")[boundary]
        assert anomaly.profile_version == 1
        assert bucket.sensors[anomaly.sensor] == SensorAccumulator(1, *([anomaly.value_milli] * 3))


def test_dedup_ttl_configuration() -> None:
    assert JobConfig.from_env({}).dedup_ttl_ms == 120000
    assert JobConfig.from_env({"FLINK_DEDUP_TTL_MS": "2000"}).dedup_ttl_ms == 2000
    for invalid in ("", "0", "-1", "1.5", "2147483648"):
        with pytest.raises(ValueError, match="FLINK_DEDUP_TTL_MS"):
            JobConfig.from_env({"FLINK_DEDUP_TTL_MS": invalid})
    for stage in ("stage5a", "stage5b"):
        assert TEST_GROUP.fullmatch(f"{stage}-test-{'1' * 32}")
    assert not TEST_GROUP.fullmatch(JobConfig.from_env({}).group)

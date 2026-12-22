"""Pure event classification, profile checks, and window arithmetic."""

from collections.abc import Iterable, Mapping
from enum import StrEnum
from typing import NamedTuple

from producer.catalog import load_profiles

TUMBLING_MS = 10_000
SLIDING_MS = 60_000
MAX_LONG = 2**63 - 1
MIN_LONG = -2**63
STAT_FIELDS = ["count", "avg", "min", "max"]


class Outcome(StrEnum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    TOO_LATE = "too_late"


def classify(seen: bool, event_time_ms: int, watermark_ms: int) -> Outcome:
    if seen:
        return Outcome.DUPLICATE
    if event_time_ms <= watermark_ms:
        return Outcome.TOO_LATE
    return Outcome.ACCEPTED


class SensorAccumulator(NamedTuple):
    count: int
    sum_milli: int
    min_milli: int
    max_milli: int


class Accumulator(NamedTuple):
    event_count: int
    sensors: Mapping[str, SensorAccumulator]


def base_start(event_time_ms: int) -> int:
    return event_time_ms // TUMBLING_MS * TUMBLING_MS


def closing_timers(start: int) -> range:
    return range(start + TUMBLING_MS - 1, start + SLIDING_MS, TUMBLING_MS)


def merge_sensor(left: SensorAccumulator, right: SensorAccumulator) -> SensorAccumulator:
    return SensorAccumulator(
        left.count + right.count, left.sum_milli + right.sum_milli,
        min(left.min_milli, right.min_milli), max(left.max_milli, right.max_milli),
    )


def merge(buckets: Iterable[Accumulator | None]) -> Accumulator:
    event_count = 0
    sensors: dict[str, SensorAccumulator] = {}
    for bucket in buckets:
        if bucket is None:
            continue
        event_count += bucket.event_count
        for name, stats in bucket.sensors.items():
            sensors[name] = merge_sensor(sensors[name], stats) if name in sensors else stats
    if event_count > MAX_LONG:
        raise OverflowError("Window event count exceeds signed LONG")
    return Accumulator(event_count, sensors)


def accumulate(previous: Accumulator | None, readings: Mapping[str, int]) -> Accumulator:
    event = Accumulator(1, {name: SensorAccumulator(1, value, value, value) for name, value in readings.items()})
    result = merge((previous, event))
    if any(not MIN_LONG <= stats.sum_milli <= MAX_LONG for stats in result.sensors.values()):
        raise OverflowError("Base interval sum exceeds signed LONG")
    return result


def average_milli(total: int, count: int) -> int:
    # Round the exact rational to an integer millivalue using ROUND_HALF_EVEN.
    whole, remainder = divmod(total, count)
    if 2 * remainder > count or (2 * remainder == count and whole % 2):
        return whole + 1
    return whole


class Anomaly(NamedTuple):
    sensor: str
    value_milli: int
    threshold_milli: int
    direction: str
    profile_version: int


ProfileThresholds = tuple[int, dict[str, tuple[int, int]]]


def working_thresholds() -> dict[str, ProfileThresholds]:
    return {
        profile.device_type: (
            profile.profile_version,
            {sensor.name: (round(sensor.minimum * 1000), round(sensor.maximum * 1000)) for sensor in profile.sensors},
        )
        for profile in load_profiles()
    }


def find_anomalies(
    readings: Mapping[str, int], profile: ProfileThresholds,
) -> list[Anomaly]:
    version, thresholds = profile
    results = []
    for sensor, (low, high) in thresholds.items():
        value = readings[sensor]
        if value < low:
            results.append(Anomaly(sensor, value, low, "below", version))
        elif value > high:
            results.append(Anomaly(sensor, value, high, "above", version))
    return results

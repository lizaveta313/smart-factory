from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import timedelta
from random import Random
from uuid import uuid5

from .catalog import Device, build_catalog, load_profiles
from .config import Config
from .events import Measurement


@dataclass(frozen=True, slots=True)
class PlannedEvent:
    measurement: Measurement
    anomalous: bool
    delay_ms: int | None


@dataclass(slots=True)
class DeviceState:
    device: Device
    load: float
    sequence: int = 0
    levels: dict[str, float] = field(default_factory=dict)


def clamp(value: float, lower: float, upper: float) -> float:
    return max(lower, min(upper, value))


def generate(config: Config) -> Iterator[PlannedEvent]:
    readings_rng = Random(config.seed)
    anomaly_rng = Random(readings_rng.getrandbits(128))
    delay_rng = Random(readings_rng.getrandbits(128))
    devices = build_catalog(config.device_count)
    states = [DeviceState(device, readings_rng.uniform(0.35, 0.65)) for device in devices]
    anomaly_sensors = {
        profile.device_type: tuple(sensor for sensor in profile.sensors if sensor.anomaly_ranges)
        for profile in load_profiles()
    }
    interval_numerator = 1_000_000 * config.rate.denominator
    index = 0
    while True:
        state = states[index % len(states)]
        device = state.device
        state.sequence += 1
        state.load = clamp(state.load + 0.03 * (0.5 - state.load) + readings_rng.uniform(-0.035, 0.035), 0.15, 0.85)
        readings = {}
        for sensor in device.sensors:
            load = state.load if sensor.name != "humidity_pct" else 0.5
            target = load + readings_rng.uniform(-0.035, 0.035)
            previous = state.levels.get(sensor.name, load)
            response = 0.18 if sensor.name == "temperature_c" else 0.35
            level = previous + response * (target - previous)
            state.levels[sensor.name] = level
            readings[sensor.name] = round(sensor.minimum + (sensor.maximum - sensor.minimum) * level, 3)

        anomalous = anomaly_rng.random() < config.anomaly_probability
        if anomalous:
            sensor = anomaly_rng.choice(anomaly_sensors[device.device_type])
            lower, upper = anomaly_rng.choice(sensor.anomaly_ranges)
            readings[sensor.name] = anomaly_rng.randint(lower, upper) / 1000

        delay = None
        if delay_rng.random() < config.late_probability:
            delay = delay_rng.randint(config.late_min_ms, config.late_max_ms)

        # Floor the elapsed offset from the run origin, without summing rounded periods.
        elapsed_us = index * interval_numerator // config.rate.numerator
        measurement = Measurement(
            uuid5(config.run_id, f"{device.device_id}:{state.sequence}"),
            device.device_id, device.device_type,
            config.start_time + timedelta(microseconds=elapsed_us), tuple(readings.items()),
        )
        yield PlannedEvent(measurement, anomalous, delay)
        index += 1

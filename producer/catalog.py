from dataclasses import dataclass
from decimal import Decimal
from functools import cache
import json
from pathlib import Path

CONTRACTS = Path(__file__).resolve().parents[1] / "contracts"


@dataclass(frozen=True, slots=True)
class Sensor:
    name: str
    minimum: float
    maximum: float
    anomaly_ranges: tuple[tuple[int, int], ...]


@dataclass(frozen=True, slots=True)
class Profile:
    device_type: str
    id_prefix: str
    display_name: str
    profile_version: int
    sensors: tuple[Sensor, ...]


@dataclass(frozen=True, slots=True)
class Device:
    device_id: str
    display_name: str
    profile: Profile

    @property
    def device_type(self) -> str:
        return self.profile.device_type

    @property
    def profile_version(self) -> int:
        return self.profile.profile_version

    @property
    def sensors(self) -> tuple[Sensor, ...]:
        return self.profile.sensors


@cache
def load_profiles() -> tuple[Profile, ...]:
    catalog = json.loads((CONTRACTS / "equipment-v1.json").read_text(encoding="utf-8"), parse_float=Decimal)
    schema = json.loads((CONTRACTS / "sensor-event-v1.schema.json").read_text(encoding="utf-8"))
    bounds = schema["properties"]["readings"]["properties"]
    profiles = []
    for profile in catalog["profiles"]:
        sensors = []
        for name, (low, high) in profile["sensors"].items():
            if any(type(value) not in (int, Decimal) or not Decimal(value).is_finite()
                   or Decimal(value).as_tuple().exponent < -3 for value in (low, high)):
                raise ValueError(f"Invalid threshold precision for {profile['device_type']}.{name}")
            absolute = bounds.get(name)
            if absolute is None:
                raise ValueError(f"Unknown sensor {profile['device_type']}.{name}")
            if not absolute["minimum"] <= low < high <= absolute["maximum"]:
                raise ValueError(f"Invalid range for {profile['device_type']}.{name}")
            lower, upper = int(low * 1000), int(high * 1000)
            absolute_min = round(absolute["minimum"] * 1000)
            absolute_max = round(absolute["maximum"] * 1000)
            excursion = max(1, (upper - lower) // 4)
            candidates = (
                (max(absolute_min, lower - excursion), lower - 1),
                (upper + 1, min(absolute_max, upper + excursion)),
            )
            anomaly_ranges = tuple((start, end) for start, end in candidates if start <= end)
            minimum = float(low) if isinstance(low, Decimal) else low
            maximum = float(high) if isinstance(high, Decimal) else high
            sensors.append(Sensor(name, minimum, maximum, anomaly_ranges))
        if not any(sensor.anomaly_ranges for sensor in sensors):
            raise ValueError(f"No anomaly range for {profile['device_type']}")
        profiles.append(Profile(
            profile["device_type"], profile["id_prefix"], profile["display_name"],
            catalog["profile_version"], tuple(sensors),
        ))
    return tuple(profiles)


def build_catalog(count: int) -> tuple[Device, ...]:
    if count <= 0:
        raise ValueError("Device count must be positive")
    profiles = load_profiles()
    devices = []
    for index in range(count):
        number, type_index = divmod(index, len(profiles))
        profile = profiles[type_index]
        suffix = f"{number + 1:03d}"
        devices.append(Device(f"{profile.id_prefix}-{suffix}", f"{profile.display_name} {suffix}", profile))
    return tuple(devices)

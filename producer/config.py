from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from fractions import Fraction
from math import isfinite
import re
from typing import TypeVar
from uuid import UUID, uuid4

T = TypeVar("T")
DEMO_RUN_ID = UUID("169b2721-9bd5-4109-ae52-8621a3f3818c")
DEMO_START = datetime(2026, 12, 9, 9, tzinfo=UTC)
UTC_INPUT = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)")


@dataclass(frozen=True, slots=True)
class Config:
    device_count: int
    rate: Fraction
    anomaly_probability: float
    seed: int | None
    run_id: UUID
    start_time: datetime
    late_probability: float
    late_min_ms: int
    late_max_ms: int
    queue_capacity: int

    @classmethod
    def from_env(cls, env: Mapping[str, str], now: datetime, virtual: bool = False) -> "Config":
        def read(name: str, parse: Callable[[str], T], default: T, expected: str) -> T:
            raw = env.get(name)
            if raw is None:
                return default
            try:
                return parse(raw)
            except ValueError as error:
                raise ValueError(f"{name}: expected {expected}") from error

        def optional(name: str, parse: Callable[[str], T], default: T, expected: str) -> T:
            if env.get(name) == "":
                return default
            return read(name, parse, default, expected)

        devices = read("DEVICE_COUNT", int, 20, "a positive integer")
        if devices <= 0:
            raise ValueError("DEVICE_COUNT: expected a positive integer")

        def rate(raw: str) -> Fraction:
            value = float(raw)
            if not isfinite(value) or value <= 0:
                raise ValueError
            return Fraction(str(value))

        def probability(name: str, default: float) -> float:
            value = read(name, float, default, "a number in [0, 1]")
            if not 0 <= value <= 1:
                raise ValueError(f"{name}: expected a number in [0, 1]")
            return value

        def timestamp(raw: str) -> datetime:
            if not UTC_INPUT.fullmatch(raw):
                raise ValueError
            return datetime.fromisoformat(raw).astimezone(UTC)

        late_min = read("LATE_DELAY_MIN_MS", int, 1000, "an integer in milliseconds")
        late_max = read("LATE_DELAY_MAX_MS", int, 12000, "an integer in milliseconds")
        if not 0 <= late_min <= late_max:
            raise ValueError("LATE_DELAY_MIN_MS and LATE_DELAY_MAX_MS: expected 0 <= min <= max")
        capacity = read("LATE_QUEUE_CAPACITY", int, 4096, "an integer in [1, 100000]")
        if not 1 <= capacity <= 100_000:
            raise ValueError("LATE_QUEUE_CAPACITY: expected an integer in [1, 100000]")

        return cls(
            device_count=devices,
            rate=read("EVENTS_PER_SECOND", rate, Fraction(100), "a positive finite number"),
            anomaly_probability=probability("ANOMALY_PROBABILITY", 0.01),
            seed=optional("RANDOM_SEED", int, 42 if virtual else None, "an integer"),
            run_id=optional("RUN_ID", UUID, DEMO_RUN_ID if virtual else uuid4(), "a UUID"),
            start_time=optional("START_TIME_UTC", timestamp, DEMO_START if virtual else now, "an ISO 8601 UTC timestamp"),
            late_probability=probability("LATE_EVENT_PROBABILITY", 0.02),
            late_min_ms=late_min,
            late_max_ms=late_max,
            queue_capacity=capacity,
        )

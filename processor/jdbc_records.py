"""Convert typed analytics rows to pgJDBC scalar parameters."""

from collections.abc import Iterable
import json
from typing import Any
from uuid import UUID

from processor.analytics import STAT_FIELDS


def encode_json(value: dict) -> str:
    return json.dumps(value, allow_nan=False, sort_keys=True, separators=(",", ":"))


def latest_parameters(row: Iterable[Any]) -> tuple[str, str, int, int, str, bool]:
    device, event, event_time, published, readings, anomaly = row
    return device, str(UUID(event)), event_time, published, encode_json(readings), anomaly


def window_parameters(row: Iterable[Any]) -> tuple[str, str, int, int, int, str]:
    device, kind, start, end, count, stats = row
    encoded = {name: dict(zip(STAT_FIELDS, values, strict=True)) for name, values in stats.items()}
    return device, kind, start, end, count, encode_json(encoded)


def anomaly_parameters(row: Iterable[Any]) -> tuple[str, str, str, int, float, float, str, int, int]:
    device, event, sensor, event_time, value, threshold, direction, version, detected = row
    return device, str(UUID(event)), sensor, event_time, value, threshold, direction, version, detected

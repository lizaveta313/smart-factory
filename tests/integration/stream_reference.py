"""Batch oracle for the streaming acceptance tests."""

from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal, ROUND_HALF_EVEN
import json
from typing import Any

from producer.catalog import CONTRACTS

Event = dict[str, Any]


def oracle_windows(events: list[Event], size_seconds: int) -> list[dict]:
    devices = defaultdict(list)
    for event in events:
        devices[event["device_id"]].append((round(datetime.fromisoformat(event["event_time"]).timestamp() * 1000), event))
    result = []
    for device, records in devices.items():
        first = min(when // 10000 * 10 for when, _ in records) - size_seconds + 10
        last = max(when // 10000 * 10 for when, _ in records)
        for start in range(first, last + 1, 10):
            members = [event for when, event in records if start * 1000 <= when < (start + size_seconds) * 1000]
            if not members:
                continue
            stats = {}
            for name in members[0]["readings"]:
                values = [Decimal(str(event["readings"][name])) for event in members]
                avg = (sum(values) / len(values)).quantize(Decimal("0.001"), rounding=ROUND_HALF_EVEN)
                stats[name] = {"count": len(values), "avg": float(avg), "min": float(min(values)), "max": float(max(values))}
            result.append({
                "device_id": device, "window_kind": "tumbling_10s" if size_seconds == 10 else "sliding_60s_10s",
                "window_start": stamp(start), "window_end": stamp(start + size_seconds),
                "event_count": len(members), "stats": stats,
            })
    return result


def stamp(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, tz=UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def oracle_anomalies(events: list[Event]) -> list[dict]:
    catalog = json.loads((CONTRACTS / "equipment-v1.json").read_text())
    profiles = {profile["device_type"]: profile["sensors"] for profile in catalog["profiles"]}
    results = []
    for event in events:
        for sensor, value in event["readings"].items():
            low, high = profiles[event["device_type"]][sensor]
            if low <= value <= high:
                continue
            results.append({
                "device_id": event["device_id"], "event_id": event["event_id"], "event_time": event["event_time"],
                "sensor": sensor, "value": value, "threshold": low if value < low else high,
                "direction": "below" if value < low else "above", "profile_version": catalog["profile_version"],
            })
    return results

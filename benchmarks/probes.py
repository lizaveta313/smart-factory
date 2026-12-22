"""Exact FastAPI visibility observations from the host that publishes each probe."""

import asyncio
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from typing import Any
from uuid import UUID, uuid5

from confluent_kafka import Producer
import httpx

from benchmarks.model import describe
from benchmarks.stack import append, utc
from producer.catalog import Device
from producer.events import Measurement, utc_timestamp
from producer.kafka_output import KafkaSettings, MAIN_TOPIC

API = "/api/v1"


class Probes:
    def __init__(self, bootstrap: str, api: httpx.AsyncClient, path: Path, run_id: UUID,
                 interval: float, period: float, timeout: float) -> None:
        settings = KafkaSettings.from_env({"KAFKA_BOOTSTRAP_SERVERS": bootstrap, "KAFKA_CLIENT_ID": "sf-bench-probes"})
        self.producer = Producer(settings.producer_config())
        self.api = api
        self.path = path
        self.interval = interval
        self.period = period
        self.timeout = timeout
        self.run_id = run_id
        self.sequence = 0
        self.probes: list[dict] = []
        self.windows: list[dict] = []
        self.published: list[dict] = []
        self.requests: Counter = Counter()
        self.requests_by_phase: dict[str, Counter] = {}
        self.phase = "readiness"

    def send(self, name: str, partition: int, device: Device, event_time: datetime | None = None) -> dict:
        self.sequence += 1
        event_id = uuid5(self.run_id, f"{name}:{partition}:{self.sequence}")
        now = datetime.now(UTC)
        when = now if event_time is None else event_time
        readings = tuple((sensor.name, round((sensor.minimum + sensor.maximum) / 2, 3)) for sensor in device.sensors)
        message = Measurement(event_id, device.device_id, device.device_type, when, readings).publish(now)
        row = {"kind": name, "event_id": str(event_id), "device_id": device.device_id,
               "partition": partition, "topic": MAIN_TOPIC, "event_time": utc_timestamp(when),
               "payload_bytes": len(message.payload), "readings": dict(readings),
               "published_at": utc_timestamp(now), "publish_monotonic_seconds": monotonic(),
               "acknowledged_at": None, "ack_monotonic_seconds": None, "offset": None, "delivery_error": None}

        def delivered(error: Any, result: Any) -> None:
            row.update(acknowledged_at=utc() if error is None else None,
                       ack_monotonic_seconds=monotonic() if error is None else None,
                       offset=result.offset() if error is None else None,
                       delivery_error=error.name() if error is not None else None)
            if error is None and result.partition() != partition:
                row["delivery_error"] = "unexpected_partition"
            append(self.path / "control-deliveries.jsonl", row)

        self.producer.produce(MAIN_TOPIC, key=message.device_id.encode(), value=message.payload, on_delivery=delivered)
        self.published.append(row)
        return row

    async def get(self, route: str, **filters: str) -> dict | None:
        name = route.split("/")[0]
        self.requests[name] += 1
        self.requests_by_phase.setdefault(self.phase, Counter())[name] += 1
        try:
            response = await self.api.get(f"{API}/{route}", params=filters)
            response.raise_for_status()
            return response.json()
        except (httpx.HTTPError, ValueError):
            return None

    async def observe_latest(self, row: dict) -> dict:
        deadline = row["publish_monotonic_seconds"] + self.timeout
        observed = None
        status = "timeout"
        try:
            while monotonic() < deadline:
                self.producer.poll(0)
                if row["delivery_error"]:
                    status = "delivery_error"
                    break
                data = await self.get(f"equipment/{row['device_id']}")
                sampled = monotonic()
                if sampled <= deadline and data and (data.get("latest") or {}).get("event_id") == row["event_id"]:
                    observed = sampled
                    status = "visible"
                    break
                await asyncio.sleep(min(self.interval, max(0, deadline - monotonic())))
        except asyncio.CancelledError:
            status = "aborted"
            raise
        finally:
            result = row | {"source": "Kafka delivery callback and FastAPI equipment detail",
                            "observed_at": utc(), "outcome": status,
                            "first_visible_monotonic_seconds": observed,
                            "latency_ms": (observed - row["publish_monotonic_seconds"]) * 1000
                            if observed is not None else None}
            self.probes.append(result)
            append(self.path / "latency-probes.jsonl", result)
        return result

    async def device_loop(self, partition: int, device: Device, until: float) -> None:
        while monotonic() < until:
            row = self.send("latest", partition, device)
            result = await self.observe_latest(row)
            # Even after timeout the event can arrive. Retire this device for the rest of the run.
            if result["outcome"] != "visible" or row["delivery_error"]:
                return
            await asyncio.sleep(max(0, min(until, row["publish_monotonic_seconds"] + self.period) - monotonic()))

    def expected_windows(self, events: list[dict]) -> list[dict]:
        expected = []
        for event in events:
            start = int(datetime.fromisoformat(event["event_time"]).timestamp()) // 10 * 10
            for kind, size in (("tumbling_10s", 10), ("sliding_60s_10s", 60)):
                for offset in range(0, size, 10):
                    left = datetime.fromtimestamp(start - offset, UTC)
                    right = left + timedelta(seconds=size)
                    expected.append({"device_id": event["device_id"], "partition": event["partition"],
                                     "window_kind": kind, "window_start": utc_timestamp(left),
                                     "window_end": utc_timestamp(right), "event_count": 1,
                                     "stats": {key: {"count": 1, "avg": value, "min": value, "max": value}
                                               for key, value in event["readings"].items()}})
        return expected

    async def observe_windows(self, expected: list[dict], deadline: float) -> None:
        if not expected:
            return
        reference_utc, reference_mono = datetime.now(UTC), monotonic()
        remaining = list(expected)
        try:
            while remaining and monotonic() < deadline:
                due: dict[tuple[str, str], list[dict]] = {}
                for row in remaining:
                    end = datetime.fromisoformat(row["window_end"])
                    if end <= datetime.now(UTC):
                        due.setdefault((row["device_id"], row["window_kind"]), []).append(row)
                for (device_id, kind), rows in due.items():
                    data = await self.get("aggregates", device_id=device_id, window_kind=kind,
                                          **{"from": min(row["window_end"] for row in rows),
                                             "to": min(utc_timestamp(datetime.now(UTC)), utc_timestamp(
                                                 datetime.fromisoformat(max(row["window_end"] for row in rows))
                                                 + timedelta(seconds=1)))})
                    sampled = monotonic()
                    if not data or sampled > deadline:
                        continue
                    actual = {(item["window_start"], item["window_end"]): item for item in data["items"]}
                    for row in rows:
                        match = actual.get((row["window_start"], row["window_end"]))
                        if not match:
                            continue
                        end_mono = reference_mono + (datetime.fromisoformat(row["window_end"]) - reference_utc).total_seconds()
                        correct = all(match[field] == row[field] for field in ("event_count", "stats"))
                        self.record_window(row, "visible" if correct else "unexpected_aggregate",
                                           (sampled - end_mono) * 1000 if correct else None)
                        remaining.remove(row)
                if remaining:
                    await asyncio.sleep(self.interval)
        except asyncio.CancelledError:
            for row in remaining:
                self.record_window(row, "aborted", None)
            raise
        for row in remaining:
            self.record_window(row, "timeout", None)

    def record_window(self, row: dict, outcome: str, latency: float | None) -> None:
        result = row | {"outcome": outcome, "latency_ms": latency, "source": "FastAPI aggregates",
                        "observed_at": utc()}
        self.windows.append(result)
        append(self.path / "window-latency.jsonl", result)

    def latency_summary(self) -> dict:
        def summarize(rows: list[dict]) -> dict:
            return {"sent_or_expected": len(rows), "outcomes": dict(Counter(row["outcome"] for row in rows)),
                    "latency_ms": describe([row["latency_ms"] for row in rows if row["latency_ms"] is not None])}
        return {"poll_interval_seconds": self.interval, "probe_period_seconds": self.period,
                "probe_timeout_seconds": self.timeout, "request_counts": dict(self.requests),
                "request_counts_by_phase": self.requests_by_phase,
                "latest": summarize([row for row in self.probes if row["kind"] == "latest"]),
                "windows": {kind: summarize([row for row in self.windows if row["window_kind"] == kind])
                            for kind in ("tumbling_10s", "sliding_60s_10s")}}

    def main_rate(self, sample: dict, lower: float, upper: float) -> float | None:
        left = sample["accepted_interval_start_monotonic_seconds"]
        right = sample["monotonic_seconds"]
        rate = sample["accepted_events_per_second_all_devices"]
        if left is None or rate is None or not lower <= left < right <= upper:
            return None
        confirmed = {item["event_id"]: item["first_visible_monotonic_seconds"] for item in self.probes}
        extras = 0
        for row in self.published:
            sent = row["publish_monotonic_seconds"]
            if sent > right:
                continue
            seen = confirmed.get(row["event_id"])
            if seen is not None and seen <= left:
                continue
            if sent > left and seen is not None and seen <= right:
                extras += 1
            else:
                return None
        adjusted = rate - extras / (right - left)
        return adjusted if adjusted >= 0 else None

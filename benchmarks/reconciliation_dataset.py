"""Generate and load independent, bounded-memory Stage 9C.3A fixtures."""

from collections import Counter
from collections.abc import Callable
import csv
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import islice
import json
from pathlib import Path
from subprocess import run
from typing import IO
from uuid import uuid5

from benchmarks.model import Schedule, controls, partition
from benchmarks.stack import Stack
from producer.catalog import build_catalog
from producer.config import Config
from producer.events import Measurement, utc_timestamp
from producer.generator import generate


@dataclass(frozen=True)
class Scenario:
    name: str
    main_records: int
    reject_every: int
    dlq_passes: int
    confirming_scans: int
    supplemental_rejected: int

    @property
    def main_count(self) -> int:
        return self.main_records + self.supplemental_rejected

    def rejects(self, offset: int) -> bool:
        return self.reject_every > 0 and (offset + 1) % self.reject_every == 0


@dataclass
class SensorStats:
    total: int
    minimum: int
    maximum: int

    def merge(self, other: "SensorStats") -> None:
        self.total += other.total
        self.minimum = min(self.minimum, other.minimum)
        self.maximum = max(self.maximum, other.maximum)


@dataclass
class Bucket:
    count: int = 0
    stats: dict[str, SensorStats] = field(default_factory=dict)

    def merge(self, other: "Bucket") -> None:
        self.count += other.count
        for sensor, column in other.stats.items():
            if sensor in self.stats:
                self.stats[sensor].merge(column)
            else:
                self.stats[sensor] = SensorStats(column.total, column.minimum, column.maximum)

    def serialize(self) -> str:
        return json.dumps({
            sensor: {"count": self.count,
                     "avg": float(round(Decimal(column.total) / self.count) / Decimal(1000)),
                     "min": column.minimum / 1000, "max": column.maximum / 1000}
            for sensor, column in self.stats.items()
        }, separators=(",", ":"))


class Reference:
    """Independent model over generated measurements, before inspecting any Kafka or SQL result."""

    def __init__(self, anomalies: IO[str], catalog_count: int) -> None:
        self.anomalies = csv.writer(anomalies)
        self.catalog = {device.device_id: device for device in build_catalog(catalog_count)}
        self.latest: dict[str, tuple[Measurement, bool]] = {}
        self.published: dict[str, str] = {}
        self.buckets: dict[tuple[str, int], Bucket] = {}
        self.rows: Counter[str] = Counter()

    def add(self, event: Measurement) -> None:
        epoch = int(event.event_time.timestamp()) // 10 * 10
        bucket = self.buckets.setdefault((event.device_id, epoch), Bucket())
        bucket.count += 1
        readings = dict(event.readings)
        device = self.catalog[event.device_id]
        anomalous = False
        for sensor in device.sensors:
            value = readings[sensor.name]
            scaled = round(value * 1000)
            column = bucket.stats.get(sensor.name)
            if column is None:
                bucket.stats[sensor.name] = SensorStats(scaled, scaled, scaled)
            else:
                column.total += scaled
                column.minimum = min(column.minimum, scaled)
                column.maximum = max(column.maximum, scaled)
            if value < sensor.minimum or value > sensor.maximum:
                threshold = sensor.minimum if value < sensor.minimum else sensor.maximum
                stamp = utc_timestamp(event.event_time)
                self.anomalies.writerow((event.device_id, event.event_id, sensor.name, stamp, value, threshold,
                                         "below" if value < threshold else "above", device.profile_version, stamp))
                self.rows["anomalies"] += 1
                anomalous = True
        previous = self.latest.get(event.device_id)
        # Compare milliseconds and canonical UUIDs, as persisted by the schema.
        key = (utc_timestamp(event.event_time), str(event.event_id))
        if previous is None or (utc_timestamp(previous[0].event_time), str(previous[0].event_id)) < key:
            self.latest[event.device_id] = (event, anomalous)

    def write_results(self, directory: Path) -> None:
        with (directory / "latest.csv").open("w", newline="") as stream:
            writer = csv.writer(stream)
            for device, (event, anomalous) in sorted(self.latest.items()):
                writer.writerow((device, event.event_id, utc_timestamp(event.event_time), self.published[device],
                                 json.dumps(dict(event.readings)), anomalous))
                self.rows["latest"] += 1
        sliding: dict[tuple[str, int], Bucket] = {}
        with (directory / "windows.csv").open("w", newline="") as stream:
            writer = csv.writer(stream)
            for (device, epoch), bucket in sorted(self.buckets.items()):
                self.window(writer, device, epoch, 10, bucket)
                for start in range(epoch - 50, epoch + 1, 10):
                    sliding.setdefault((device, start), Bucket()).merge(bucket)
            for (device, start), bucket in sorted(sliding.items()):
                self.window(writer, device, start, 60, bucket)

    def window(self, writer: csv.writer, device: str, epoch: int, width: int, bucket: Bucket) -> None:
        kind = "tumbling_10s" if width == 10 else "sliding_60s_10s"
        writer.writerow((device, kind, utc_timestamp(datetime.fromtimestamp(epoch, UTC)),
                         utc_timestamp(datetime.fromtimestamp(epoch + width, UTC)), bucket.count, bucket.serialize()))
        self.rows[kind] += 1


def make_controls(stack: Stack, schedule: Schedule) -> list[tuple[str, Measurement]]:
    latest, window, tail, _ = controls(stack.args.devices)
    result = []
    for kind, devices, count in (("latest", latest, 15), ("window", window, 1), ("tail", tail, 116)):
        for device in devices.values():
            for i in range(count):
                when = schedule.end + timedelta(seconds=i) if kind == "tail" else (
                    schedule.start + timedelta(seconds=i * 16))
                readings = tuple((sensor.name, round((sensor.minimum + sensor.maximum) / 2, 3))
                                 for sensor in device.sensors)
                event = Measurement(uuid5(stack.args.run_id, f"{device.device_id}:{i+1}"), device.device_id,
                                    device.device_type, when, readings)
                result.append((kind, event))
    return result


def generate_spool(stack: Stack, spec: Scenario, schedule: Schedule, directory: Path, model: Reference,
                   guard: Callable[[], None]) -> dict:
    rate = spec.main_count / (schedule.warmup_seconds + schedule.measurement_seconds)
    config = Config.from_env(stack.settings | {"EVENTS_PER_SECOND": str(rate),
                                               "START_TIME_UTC": utc_timestamp(schedule.start)}, schedule.start)
    offsets: Counter[int] = Counter()
    cohorts: Counter[str] = Counter()
    rejected: Counter[str] = Counter()
    max_bytes = 0
    with (directory / "input.jsonl").open("wb") as spool:
        for index, plan in enumerate(islice(generate(config), spec.main_count)):
            if index % 4096 == 0:
                guard()
            event = plan.measurement
            p = partition(event.device_id)
            phase = schedule.cohort(event.event_time)
            cohorts[phase] += 1
            if spec.rejects(offsets[p]):
                rejected[phase] += 1
            else:
                model.add(event)
            offsets[p] += 1
            payload = event.publish(event.event_time).payload
            max_bytes = max(max_bytes, len(event.device_id) + len(payload))
            spool.write(event.device_id.encode() + b"\t" + payload + b"\n")
    return {"main_by_partition": dict(offsets), "main_by_cohort": dict(cohorts),
            "rejected_by_cohort": dict(rejected), "max_main_key_and_payload_bytes": max_bytes}


COLUMNS = {
    "latest": "equipment_latest(device_id,event_id,event_time,published_at,readings,has_anomaly)",
    "windows": "window_aggregates(device_id,window_kind,window_start,window_end,event_count,stats)",
    "anomalies": "anomalies(device_id,event_id,sensor,event_time,value,threshold,direction,profile_version,detected_at)",
}


def load_postgres(stack: Stack, directory: Path) -> None:
    for name, columns in COLUMNS.items():
        with (directory / f"{name}.csv").open("rb") as stream:
            result = run((*stack.prefix, "exec", "-T", "postgres", "psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
                          "-U", "smart_factory", "-d", "smart_factory", "-c",
                          f"COPY {columns} FROM STDIN WITH (FORMAT csv)"), env=stack.env,
                         stdin=stream, capture_output=True, timeout=60, check=False)
        if result.returncode:
            raise RuntimeError(stack.scrub(result.stderr.decode(errors="replace")[-2000:]))
    stack.sql("ANALYZE equipment_latest; ANALYZE window_aggregates; ANALYZE anomalies")

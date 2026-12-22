"""Live Flink, Kafka and Docker observations."""

import asyncio
from collections import Counter, defaultdict
import json
from math import isfinite
from pathlib import Path
from threading import Lock
import re
from time import monotonic
from typing import Any
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition
import httpx

from backend.flink import FlinkClient, FlinkObservationError, Observation, throughput
from benchmarks.model import complete_sum, describe, lag_row, resource_summary
from benchmarks.stack import Stack, append, atomic, docker, utc
from producer.kafka_output import MAIN_TOPIC
from producer.kafka_read import watermarks

FLINK_GAUGES = ("backPressuredTimeMsPerSecond", "busyTimeMsPerSecond", "idleTimeMsPerSecond",
                "currentInputWatermark")
FLINK_ERRORS = (httpx.HTTPError, TimeoutError, FlinkObservationError, TypeError, KeyError, ValueError)
OFFSET_METRIC = re.compile(r"\.topic\.sensor-events\.partition\.(\d+)\.currentOffset$")


def consumer(bootstrap: str, group: str | None = None) -> Consumer:
    return Consumer({"bootstrap.servers": bootstrap, "group.id": group or f"bench-reader-{uuid4().hex}",
                     "enable.auto.commit": False, "enable.auto.offset.store": False,
                     "auto.offset.reset": "error", "allow.auto.create.topics": False, "log_level": 0})


class KafkaObserver:
    def __init__(self, bootstrap: str, group: str) -> None:
        self.client = consumer(bootstrap, group)
        self.lock = Lock()

    def sample(self) -> dict:
        with self.lock:
            offsets = watermarks(self.client, MAIN_TOPIC, monotonic() + 4)
            committed = {row.partition: row.offset if row.offset >= 0 else None for row in
                         self.client.committed([TopicPartition(MAIN_TOPIC, p) for p in offsets], timeout=4)}
        rows = {p: lag_row(begin, end, committed.get(p)) for p, (begin, end) in offsets.items()}
        return {"source": "Kafka watermark offsets and OffsetFetch", "observed_at": utc(),
                "monotonic_seconds": monotonic(), "partitions": rows,
                "committed_lag_records": complete_sum([row["committed_lag_records"] for row in rows.values()])}

    def ends(self, topic: str = MAIN_TOPIC) -> dict[int, int]:
        with self.lock:
            return {p: end for p, (_, end) in watermarks(self.client, topic, monotonic() + 8).items()}

    def close(self) -> None:
        with self.lock:
            self.client.close()


class FlinkObserver:
    def __init__(self, client: httpx.AsyncClient, job_id: str, path: Path) -> None:
        self.client = FlinkClient(client, timeout=4)
        self.job_id = job_id
        self.job = f"/jobs/{job_id}"
        self.previous: Observation | None = None
        self.path = path
        self.failed_captured: set[int] = set()
        self.advertised: dict[str, list[str]] = {}
        self.discovery_deadline = 0.

    async def sample(self) -> dict:
        try:
            observation = await self.client.observe()
        except FLINK_ERRORS as error:
            observation = None
            reason = type(error).__name__
        else:
            reason = None
        row = {"source": "Flink REST", "observed_at": utc(), "monotonic_seconds": monotonic(),
               "accepted_interval_start_monotonic_seconds": self.previous.sampled_at if self.previous else None,
               "accepted_events_per_second_all_devices": None, "attempt_identity": None,
               "observed_job_id": None, "observation_error": reason}
        if observation:
            row.update(observation.metrics.model_dump(mode="json"),
                       monotonic_seconds=observation.sampled_at, attempt_identity=observation.identity,
                       observed_job_id=observation.metrics.job_id,
                       accepted_events_per_second_all_devices=throughput(self.previous, observation))
        else:
            row.update(dict.fromkeys(("job_id", "job_status", "parallelism", "task_managers", "slots_total",
                                      "slots_available", "received_total", "accepted_total", "invalid_total",
                                      "duplicate_total", "too_late_total", "source_pending_records")))
        self.previous = observation
        diagnostics = await asyncio.gather(self.details(), self.checkpoints(), return_exceptions=True)
        for label, result in zip(("task_metrics", "checkpoints"), diagnostics, strict=True):
            if isinstance(result, FLINK_ERRORS):
                row[label] = None
                row[f"{label}_error"] = type(result).__name__
            elif isinstance(result, BaseException):
                raise result
            else:
                row[label] = result
        return row

    async def details(self) -> dict:
        job = await self.client.get(self.job)
        graph = self.client.graph(job)
        name_counts = Counter(name for name, _ in graph.values())
        refresh_identifiers = monotonic() >= self.discovery_deadline

        async def sample_vertex(vid: str, name: str, size: int) -> tuple[str, dict]:
            vertex = f"{self.job}/vertices/{vid}/subtasks"
            if refresh_identifiers or vid not in self.advertised:
                found = await self.client.get(f"{vertex}/0/metrics", metrics=())
                self.advertised[vid] = sorted(set(self.advertised.get(vid, ())) |
                                              {item["id"] for item in found})
            rows = await asyncio.gather(*(self.client.get(f"{vertex}/{index}/metrics", metrics=FLINK_GAUGES)
                                          for index in range(size)))
            attempts = await self.client.get(f"{self.job}/vertices/{vid}")
            label = name if name_counts[name] == 1 else f"{name} [{vid}]"
            return label, {"vertex_id": vid, "vertex_name": name, "parallelism": size,
                          "attempts": [{key: entry.get(key) for key in ("subtask", "attempt", "status", "start-time",
                                                                       "taskmanager-id")}
                                       for entry in attempts.get("subtasks", [])],
                          "subtasks": [{metric: numeric(item.get(metric)) for metric in FLINK_GAUGES}
                                       for item in ({row["id"]: row.get("value") for row in rows_at_index}
                                                    for rows_at_index in rows)]}

        vertices = await asyncio.gather(*(sample_vertex(vid, name, size) for vid, (name, size) in graph.items()))
        if refresh_identifiers:
            self.discovery_deadline = monotonic() + 15
            atomic(self.path / "flink-metric-ids.json",
                   {"observed_at": utc(), "job_id": self.job_id, "by_vertex_id_subtask_0": self.advertised})
        return {"job_status": job["state"], "job_id": self.job_id, "vertices": dict(vertices)}

    async def checkpoints(self) -> dict:
        data = await self.client.get(f"{self.job}/checkpoints")
        for entry in data.get("history", []):
            cid = entry["id"]
            if entry["status"] != "FAILED" or cid in self.failed_captured:
                continue
            try:
                view = await self.client.get(f"{self.job}/checkpoints/details/{cid}")
            except FLINK_ERRORS as error:
                append(self.path / "failed-checkpoint-lookups.jsonl",
                       {"observed_at": utc(), "id": cid, "error": type(error).__name__, "history_entry": entry})
            else:
                atomic(self.path / f"checkpoint-failed-{cid}.json", {"observed_at": utc(), "details": view})
                self.failed_captured.add(cid)
        append(self.path / "checkpoints.jsonl", {"observed_at": utc(), "job_id": self.job_id, **data})
        latest = data.get("latest", {})
        started = [entry["id"] for entry in data.get("history", [])]
        return {"counts": data.get("counts"), "latest_started_id": max(started, default=None),
                "completed": latest.get("completed"),
                "failed": latest.get("failed"), "restored": latest.get("restored")}


class SourceOffsetObserver(FlinkObserver):
    async def details(self) -> dict:
        data = await super().details()
        source = next((v for name, v in data["vertices"].items()
                       if name.startswith("Source: factory_raw_kafka[")), None)
        if source is None:
            return data
        advertised = self.advertised.get(source["vertex_id"], [])
        example = next((name for name in advertised if OFFSET_METRIC.search(name)), None)
        if example is None:
            return data
        names = tuple(OFFSET_METRIC.sub(f".topic.sensor-events.partition.{p}.currentOffset", example)
                      for p in range(6))
        base = f"{self.job}/vertices/{source['vertex_id']}/subtasks"
        readings = await asyncio.gather(*(self.client.get(f"{base}/{i}/metrics", metrics=names)
                                          for i in range(source["parallelism"])), return_exceptions=True)
        data["source_offsets_observed_at"] = utc()
        data["source_last_emitted_offsets_by_subtask"] = [
            {int(match[1]): numeric(row["value"]) for row in entries if (match := OFFSET_METRIC.search(row["id"]))}
            if not isinstance(entries, BaseException) else None for entries in readings]
        return data


def numeric(value: Any) -> int | float | None:
    try:
        # Keep millisecond watermarks and the long-min sentinel exact.
        number = int(value) if re.fullmatch(r"-?\d+", str(value)) else float(value)
        return number if isfinite(number) else None
    except (ValueError, TypeError, OverflowError):
        return None


def bytes_value(value: str) -> int | None:
    match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*(B|[kKMGT]i?B)\s*", value)
    if not match:
        return None
    unit = match[2]
    base = 1024 if "i" in unit else 1000
    exponent = "BKMGT".index(unit[0].upper())
    return round(float(match[1]) * base**exponent)


def io_pair(value: str) -> tuple[int | None, int | None]:
    fields = value.split("/")
    return tuple(bytes_value(field) for field in fields) if len(fields) == 2 else (None, None)


def resource_rows(stack: Stack, phase: str) -> list[dict]:
    containers = stack.container_details()
    running = {row["container_id"]: row for row in containers if row["status"] == "running"}
    result = docker("stats", "--no-stream", "--no-trunc", "--format", "{{json .}}", *running,
                    timeout=12) if running else ""
    stats = {row["ID"]: row for row in map(json.loads, result.splitlines())}
    sampled_at = utc()
    rows = []
    for item in containers:
        entry = stats.get(item["container_id"], {})
        cpu = numeric(entry.get("CPUPerc", "").rstrip("%"))
        mem, mem_limit = io_pair(entry.get("MemUsage", ""))
        rx, tx = io_pair(entry.get("NetIO", ""))
        read, written = io_pair(entry.get("BlockIO", ""))
        rows.append({**item, "phase": phase, "source": "docker stats --no-stream and filtered inspect",
                     "observed_at": sampled_at, "cpu_percent": cpu, "memory_bytes": mem,
                     "memory_limit_bytes": mem_limit, "network_rx_bytes": rx, "network_tx_bytes": tx,
                     "block_read_bytes": read, "block_write_bytes": written})
    return rows


def summarize_resources(rows: list[dict]) -> dict:
    by_service = defaultdict(list)
    for row in rows:
        by_service[row["service"]].append(row)
    return {name: resource_summary(values) for name, values in by_service.items()}


def summarize_taskmanagers(rows: list[dict], workers: list[dict]) -> dict:
    """Aggregate only complete snapshots, retaining independent worker measurements."""
    inventory = {row["container_id"]: row for row in workers}
    samples: dict[str, dict[str, dict]] = defaultdict(dict)
    individual: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        if row["service"] == "taskmanager":
            cid = row["container_id"]
            samples[row["observed_at"]][cid] = row
            individual[cid].append(row)

    fields = ("cpu_percent", "memory_bytes", "network_rx_bytes", "network_tx_bytes",
              "block_read_bytes", "block_write_bytes")
    snapshots = []
    for stamp, readings in sorted(samples.items()):
        complete = set(readings) == set(inventory) and bool(inventory)
        cpu = [row.get("cpu_percent") for row in readings.values()]
        memory = [row.get("memory_bytes") for row in readings.values()]
        quota = sum(row["cpu_limit"] for row in inventory.values())
        total_cpu = sum(cpu) if complete and None not in cpu else None
        total_memory = sum(memory) if complete and None not in memory else None
        fractions = ([row["cpu_percent"] / (100 * inventory[cid]["cpu_limit"])
                      for cid, row in readings.items()] if total_cpu is not None else [])
        snapshots.append({"observed_at": stamp, "worker_set_complete": complete, "cpu_percent": total_cpu,
                          "cpu_quota_fraction": total_cpu / (100 * quota) if total_cpu is not None else None,
                          "cpu_quota_fraction_spread": max(fractions) - min(fractions) if fractions else None,
                          "memory_bytes": total_memory})
    per_worker = {}
    for cid, meta in inventory.items():
        series = individual[cid]
        per_worker[cid] = {
            "resource_id": meta.get("resource_id"),
            "cpu_limit": meta["cpu_limit"], "memory_limit_bytes": meta["memory_limit_bytes"],
            "cpu_quota_fraction": describe([row["cpu_percent"] / (100 * meta["cpu_limit"])
                                            for row in series if row.get("cpu_percent") is not None]),
            **{name: describe([row[name] for row in series if row.get(name) is not None]) for name in fields},
        }
    return {"workers": per_worker, "snapshots": snapshots,
            "aggregate": {name: describe([row[name] for row in snapshots if row[name] is not None])
                          for name in ("cpu_percent", "cpu_quota_fraction", "cpu_quota_fraction_spread",
                                       "memory_bytes")}}

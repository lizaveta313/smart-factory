"""Run one experiment and preserve the evidence before tearing it down."""

import argparse
import asyncio
from collections import Counter
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
from time import monotonic, process_time
from typing import Any
from uuid import uuid4

from confluent_kafka import KafkaException
import httpx

from benchmarks.admission import (IMAGES, evidence_admission, require_deployed_runtime, require_deployed_topics,
                                  trusted_images, vm_memory)
from benchmarks.dlq_diagnostics import rejection_distribution
from benchmarks.metrics import FlinkObserver, KafkaObserver, SourceOffsetObserver, resource_rows, summarize_resources
from benchmarks.model import HIGH_LOAD_RATE, RECONCILIATION_SECONDS, Schedule, arguments, controls, describe, distribution
from benchmarks.probes import Probes
from benchmarks.reconcile import initialize_sql, reconcile
from benchmarks.stack import (
    Artifacts, Incomplete, Interrupted, Stack, append, atomic, budget, disk_available, docker_disk_probe,
    project_lock, run_cmd, utc,
)
from benchmarks.storage import READINESS_SECONDS, disk_errors, retention
from benchmarks import topology
from processor.config import JobConfig
from processor.jdbc_config import JdbcConfig
from producer.config import Config
from producer.catalog import build_catalog
from producer.generator import generate
from producer.kafka_output import KafkaSettings, MAIN_TOPIC

EXIT = {"completed": 0, "incomplete": 3, "failed": 1, "aborted": 130}


def configuration(args: argparse.Namespace) -> dict:
    omitted = {"check", "check_environment", "resume", "cleanup", "output", "limit",
               "taskmanager_budget", "taskmanager_process_mib"}
    config = {name: value for name, value in vars(args).items() if name not in omitted and not name.startswith("_")}
    if config.get("high_load_evidence") is None:
        config.pop("high_load_evidence", None)
    config["run_id"] = str(args.run_id)
    config["limits"] = {name: list(limit) for name, limit in args.limits.items()}
    config["taskmanager_topology"] = topology.requested(args)
    config["device_partition_distribution"] = {str(p): n for p, n in distribution(args.devices).items()}
    config["demo_device_partition_distribution"] = {str(p): n for p, n in distribution(20).items()}
    return config


def retry(args: argparse.Namespace, config: dict) -> tuple[str | None, bool]:
    if not args.resume:
        return None, False
    original = args.output / config["run_id"]
    previous = json.loads((original / "manifest.json").read_text())
    saved = json.loads((original / "config.json").read_text())
    saved.setdefault("retention_bytes", None)
    saved.setdefault("dlq_retention_bytes", None)
    saved.setdefault("retention_profile", "auto")
    saved.setdefault("reconciliation_timeout", RECONCILIATION_SECONDS)
    if "taskmanager_topology" not in saved:
        legacy = argparse.Namespace(taskmanagers=saved["taskmanagers"], slots=saved["slots"],
                                    parallelism=saved["parallelism"], limits=saved["limits"])
        saved["taskmanager_topology"] = topology.requested(legacy)
    if saved != config or previous["run_id"] != config["run_id"]:
        raise ValueError("--resume requires the original run parameters")
    prior_attempts = []
    for path in args.output.glob("*/manifest.json"):
        if path.parent == original:
            continue
        try:
            candidate = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if candidate.get("retry_of") == config["run_id"]:
            prior_attempts.append(candidate)
    completed = [item for item in [previous, *prior_attempts] if item["status"] == "completed"]
    if completed:
        return max(completed, key=lambda item: item["updated_at"])["run_id"], True
    args.run_id = uuid4()
    return config["run_id"], False


def estimate(stack: Stack) -> dict:
    now = datetime.now(UTC)
    catalog_size = controls(stack.args.devices)[3]
    config = Config.from_env(stack.settings | {"DEVICE_COUNT": str(catalog_size)}, now, False)
    sample = generate(config)
    messages = [next(sample).measurement.publish(now) for _ in range(max(200, catalog_size * 2))]
    size = max(len(item.payload) + len(item.device_id.encode()) for item in messages)
    recovery = JobConfig.from_env(stack.settings).recovery
    result = retention(stack.args, distribution(stack.args.devices), max(350, size),
                       restart_attempts=recovery.restart_attempts, retained_checkpoints=recovery.retained,
                       max_sensors=max(len(d.sensors) for d in build_catalog(catalog_size)))
    result["sampled_max_input_bytes"] = size
    result["sample_records"] = len(messages)
    return result


def live_preflight(stack: Stack, retained: dict) -> tuple[dict, list[str]]:
    stack.verify_unused()
    checks = budget(stack.args, stack.directory)
    checks["taskmanager_topology"] = topology.requested(stack.args)
    checks["ownership"] = {"project": stack.project, "previous_resources": False}
    checks["docker"]["data_disk_free_bytes_at_probe"] = docker_disk_probe()
    errors = checks["errors"] + disk_errors(retained, checks["host"]["artifact_disk_free_bytes"],
                                            checks["docker"]["data_disk_free_bytes_at_probe"])
    available = checks["host"]["available_memory_estimate_bytes"]
    needed = retained["host_reconciliation_memory_bytes"]["working_set_estimate"] + 512 * 2**20
    if available is None or available < needed:
        errors.append(f"host reconciliation memory needs an estimated {needed} bytes including reserve; "
                      f"host availability estimate: {available}")
    if max(checks["docker"]["other_cpu_percent_samples"]) >= 25:
        errors.append("competing Docker CPU usage reached 25% of one core")
    checks["docker"]["available_memory_bytes_at_probe"] = vm_memory()
    if checks["docker"]["available_memory_bytes_at_probe"] < 512 * 2**20:
        errors.append("Docker VM available memory is below 512 MiB")
    if stack.args.target_events_per_second >= HIGH_LOAD_RATE:
        proof = evidence_admission(stack.args, retained) if not errors else {
            "decision": "blocked_before_live_load", "reason": "fresh environment preflight failed"}
        checks["high_load_admission"] = proof
        if proof["decision"] != "admitted_diagnostic":
            errors.append("blocked_before_live_load: " + proof["reason"])
    return checks, errors


def pinned_runtime_required(args: argparse.Namespace) -> bool:
    return (getattr(args, "_recovery_profile", False) or args.target_events_per_second >= HIGH_LOAD_RATE or
            (topology.enabled(args) and getattr(args, "_stage_9c3b", False) and not args.dashboard))


def environment(stack: Stack, checks: dict, retention_check: dict) -> dict:
    config = JobConfig.from_env(stack.settings)
    jdbc = JdbcConfig.from_env(stack.settings)
    git = run_cmd("git", "rev-parse", "HEAD").stdout.strip()
    dirty = bool(run_cmd("git", "status", "--porcelain").stdout.strip())
    checkpoint = config.recovery
    return checks | {"git": {"commit": git, "dirty": dirty},
                     "versions": {"flink": "1.20.6", "kafka": "3.9.2", "postgresql": "16.16",
                                  "container_python": "3.11.18", "host_httpx": version("httpx"),
                                  "host_confluent_kafka": version("confluent-kafka")},
                     "postgresql": {"jdbc_batch_size": jdbc.batch_size,
                                    "jdbc_batch_interval_ms": jdbc.batch_interval_ms,
                                    "jdbc_max_retries": jdbc.max_retries},
                     "flink": {"parallelism": config.parallelism, "group_id": config.group,
                               "max_parallelism": config.max_parallelism,
                               "out_of_order_ms": config.out_of_order_ms,
                               "watermark_interval_ms": config.watermark_interval_ms,
                               "idle_timeout_ms": config.idle_ms,
                               "checkpoint_interval_ms": checkpoint.interval_ms,
                               "checkpoint_timeout_ms": checkpoint.timeout_ms,
                               "checkpoint_min_pause_ms": checkpoint.min_pause_ms,
                               "checkpoint_retained_count": checkpoint.retained,
                               "tolerable_checkpoint_failures": checkpoint.tolerable_failures,
                               "restart_attempts": checkpoint.restart_attempts,
                               "restart_delay_ms": checkpoint.restart_delay_ms,
                               "checkpoint_storage": "filesystem", "state_backend": "hashmap"},
                     "kafka": {"broker_count": 1, "broker_heap": stack.settings["KAFKA_HEAP_OPTS"],
                               "input_partitions": 6, "replication_factor": 1, "retention_check": retention_check},
                     "producer": KafkaSettings.from_env(stack.settings).producer_config(),
                     "traffic": {"dashboard_enabled": stack.args.dashboard, "dashboard_requests_scheduled": 0,
                                 "api_probe_interval_seconds": stack.args.probe_interval,
                                 "api_probe_period_seconds_per_device": stack.args.probe_period,
                                 "metrics_interval_seconds": stack.args.metrics_interval,
                                 "backend_flink_poll_interval_seconds": int(stack.settings["BACKEND_METRICS_POLL_SECONDS"])}}


def final_log(result: str) -> dict | None:
    for line in reversed(result.splitlines()):
        try:
            row = json.loads(line[line.index("{"):])
        except (ValueError, KeyError):
            continue
        if row.get("kind") == "finished":
            return row
    return None


def covered(lag: dict, offsets: dict[int, int]) -> bool:
    partitions = lag.get("partitions", {})
    return all((row := partitions.get(p, {})).get("committed_offset") is not None
               and row["committed_offset"] >= end for p, end in offsets.items())


def advance(samples: list[int | None], minimum: int) -> bool:
    return bool(samples) and all(value is not None and value >= minimum for value in samples)



def probe_start(now: float, last_sample: float | None, metrics_interval: float, measurement_end: float) -> float:
    if last_sample is None:
        return now
    offset = min(2., metrics_interval * .4)
    predicted = last_sample + offset
    cycles = max(0, int((now - predicted) // metrics_interval))
    predicted += cycles * metrics_interval
    if predicted < now:
        predicted += metrics_interval
    # Short smoke phases can be shorter than a configured metrics interval.
    return predicted if predicted < measurement_end - 1. else now


def growing(values: list[int | None], threshold: float) -> bool:
    return len(values) >= 5 and all(value is not None for value in values[-5:]) and all(
        right > left for left, right in zip(values[-5:-1], values[-4:])) and values[-1] - values[-5] >= threshold



def accepted_intervals(rows: list[dict], probes: Probes, schedule: dict) -> list[dict]:
    start, end = schedule["measurement_monotonic_seconds"]
    warmup_end_ms = int(datetime.fromisoformat(schedule["measurement_start_utc"]).timestamp() * 1000) - 1
    witness = None
    identity = None
    intervals = []
    for row in rows:
        stamp = row["monotonic_seconds"]
        if row.get("attempt_identity") != identity:
            identity = row.get("attempt_identity")
            witness = None
        left = row.get("accepted_interval_start_monotonic_seconds")
        if left is not None and start <= left < stamp <= end:
            # REST gathers watermarks separately from accepted_total. Use only a
            # watermark witnessed in a strictly earlier sampling round.
            fenced = witness is not None and left > witness
            intervals.append({
                "source": "Flink accepted_total delta with control timing and warmup watermark",
                "observed_at": row["observed_at"], "warmup_watermark_proven": fenced,
                "main_accepted_events_per_second": probes.main_rate(row, start, end) if fenced else None,
                "all_devices_accepted_events_per_second": row["accepted_events_per_second_all_devices"],
                "interval_start_monotonic_seconds": left, "interval_end_monotonic_seconds": stamp,
            })
        vertex = ((row.get("task_metrics") or {}).get("vertices") or {}).get("process-telemetry", {})
        marks = [item["currentInputWatermark"] for item in vertex.get("subtasks", [])]
        if identity and witness is None and advance(marks, warmup_end_ms):
            witness = stamp
    return intervals


class Live:
    @classmethod
    def configure(cls, stack: Stack, retained: dict) -> None:
        """Allow a benchmark profile to configure its owned Compose overlay."""

    @classmethod
    def verify_topics(cls, topics: dict, retained: dict) -> None:
        """Allow a benchmark profile to verify deployed topic settings."""

    def __init__(self, stack: Stack, evidence: Artifacts, api: httpx.AsyncClient,
                 flink: FlinkObserver, probes: Probes, kafka: KafkaObserver, summary: dict) -> None:
        self.stack, self.evidence = stack, evidence
        self.api, self.flink, self.probes, self.kafka = api, flink, probes, kafka
        self.args = stack.args
        self.path = evidence.path
        self.summary = summary
        self.phase = "readiness"
        self.metrics: list[dict] = []
        self.lags: list[dict] = []
        self.resources: list[dict] = []
        self.latest_writes: list[dict] = []
        self.fatal: str | None = None
        self.observed_attempts = set()
        self.tasks: list[asyncio.Task] = []
        self.measure_seconds: tuple[float, float] | None = None

    def expected_interruption(self, sampled_at: float) -> bool:
        return False

    def measurement_started(self) -> None:
        """Start any extra measurements for this profile."""

    def drain_ready(self, metric: dict, lag: dict, end: dict[int, int]) -> bool:
        return (covered(lag, end) and metric.get("received_total") is not None
                and metric["received_total"] >= sum(end.values()))

    async def verify_results(self, result: dict, window: dict, latest: dict) -> None:
        if not result["passed"]:
            raise Incomplete("reconciliation mismatch")
        visible_latest_partitions = {row["partition"] for row in self.probes.probes
                                     if row["outcome"] == "visible" and row["kind"] == "latest"}
        if (len(self.probes.windows) != 7 * len(window) or
                any(row["outcome"] != "visible" for row in self.probes.windows) or
                visible_latest_partitions != latest.keys()):
            raise Incomplete("latency observations incomplete")

    async def collect(self) -> None:
        failures = Counter()
        last_progress = monotonic()
        last_received = None
        last_disk_check = 0.
        while True:
            started, cpu_started = monotonic(), process_time()
            phase = self.phase
            results = await asyncio.gather(
                self.flink.sample(), asyncio.to_thread(self.kafka.sample),
                asyncio.to_thread(resource_rows, self.stack, phase), self.probes.get("streaming/metrics"),
                return_exceptions=True)
            flink_result, lag_result, resource_result, backend_result = results
            for name, result in zip(("flink", "kafka", "docker", "backend"), results, strict=True):
                if isinstance(result, Exception):
                    append(self.path / "collection-errors.jsonl",
                           {"source": name, "phase": phase, "observed_at": utc(), "error": type(result).__name__,
                            "message": self.stack.scrub(str(result))[:300]})
            if isinstance(flink_result, Exception):
                flink_result = {"observation_error": type(flink_result).__name__, "observed_at": utc(),
                                "source": "Flink REST", "monotonic_seconds": started}
            attempt = flink_result.get("attempt_identity")
            if attempt:
                self.observed_attempts.add(str(attempt))
            self.metrics.append(flink_result | {"phase": phase})
            append(self.path / "metrics.jsonl", self.metrics[-1])
            status = (flink_result.get("task_metrics") or {}).get("job_status") or flink_result.get("job_status")
            interrupted = self.expected_interruption(started)
            if status and status != "RUNNING" and (not interrupted or
                    status in {"FAILED", "CANCELED", "FINISHED", "SUSPENDED", "CANCELLING"}):
                self.fatal = f"Flink job state {status}"
            if isinstance(lag_result, Exception):
                lag_result = {"partitions": {}, "committed_lag_records": None, "observed_at": utc(),
                              "source": "Kafka watermark offsets and OffsetFetch",
                              "monotonic_seconds": monotonic(), "error": type(lag_result).__name__}
            self.lags.append(lag_result | {"phase": phase})
            append(self.path / "kafka-lag.jsonl", self.lags[-1])
            if isinstance(resource_result, Exception):
                failures["docker"] += 1
            else:
                failures["docker"] = 0
                runtime = self.evidence.manifest.get("taskmanager_topology", {}).get("actual")
                if runtime:
                    expected = {row["container_id"] for row in runtime["workers"]}
                    observed = {row["container_id"] for row in resource_result if row["service"] == "taskmanager"}
                    if observed != expected and not interrupted:
                        self.fatal = "TaskManager container set changed after topology validation"
                for row in resource_result:
                    self.resources.append(row)
                    append(self.path / "resources.jsonl", row)
                    if row["oom_killed"]:
                        self.fatal = f"container OOM: {row['service']}"
                    ratio = (row["memory_bytes"] or 0) / (row["memory_limit_bytes"] or float("inf"))
                    service = row["container_id"]
                    failures[service] = failures[service] + 1 if ratio >= .98 else 0
                    if failures[service] >= 3:
                        self.fatal = f"container memory limit under pressure: {row['service']}"
                    expected_stop = interrupted and row["service"] == "taskmanager"
                    if (row["service"] not in {"simulator", "database-init", "kafka-init"}
                            and row["status"] != "running" and not expected_stop):
                        self.fatal = f"container stopped: {row['service']}"
            if failures["docker"] >= 3:
                self.fatal = "Docker resource collector failed three consecutive rounds"
            if isinstance(backend_result, dict):
                self.latest_writes.append({"source": "FastAPI streaming metrics / PostgreSQL latest",
                                           "observed_at": utc(), "phase": phase,
                                           **{key: value for key, value in backend_result.items()
                                              if key.startswith("latest_write_latency") or key == "database_observed_at"}})
                append(self.path / "latest-write-latency.jsonl", self.latest_writes[-1])
            received = flink_result.get("received_total")
            if received is not None and received != last_received:
                last_received, last_progress = received, monotonic()
            if phase in {"warmup", "measurement"} and monotonic() - last_progress > 45 and not interrupted:
                self.fatal = "no observed Flink input progress for 45 seconds"
            if phase == "measurement" and not interrupted:
                pending = [row.get("source_pending_records") for row in self.metrics if row["phase"] == phase]
                committed = [row["committed_lag_records"] for row in self.lags if row["phase"] == phase]
                if growing(pending, max(100, 8 * self.args.target_events_per_second)) and growing(committed, 100):
                    self.fatal = "sustained growth of Flink pending records and Kafka committed lag"
                    self.summary["stable"] = False
            if started - last_disk_check >= 15:
                last_disk_check = started
                try:
                    disk = await asyncio.to_thread(self.stack.disk_bytes)
                    append(self.path / "disk.jsonl", {"observed_at": utc(), "source": "df in Kafka container",
                                                      "docker_disk_available_bytes": disk})
                    if disk < 3 * 2**30 or shutil.disk_usage(self.path).free < 3 * 2**30:
                        self.fatal = "available disk fell below 3 GiB"
                except (RuntimeError, ValueError, subprocess.TimeoutExpired) as error:
                    append(self.path / "collection-errors.jsonl",
                           {"source": "disk", "observed_at": utc(), "error": type(error).__name__})
            self.evidence.save()
            elapsed = monotonic() - started
            append(self.path / "collector-timing.jsonl",
                   {"observed_at": utc(), "phase": phase, "wall_seconds": elapsed,
                    "host_process_cpu_seconds": process_time() - cpu_started})
            await asyncio.sleep(max(0, self.args.metrics_interval - elapsed))

    async def pause(self, seconds: float) -> None:
        deadline = monotonic() + seconds
        while monotonic() < deadline:
            if self.fatal:
                raise Incomplete(self.fatal)
            for task in self.tasks:
                if task.done() and not task.cancelled() and task.exception() is not None:
                    raise Incomplete(f"collector or probe failed: {type(task.exception()).__name__}")
            self.probes.producer.poll(0)
            await asyncio.sleep(min(.2, max(0, deadline - monotonic())))

    async def until(self, deadline: float, predicate: Any, reason: str) -> Any:
        while monotonic() < deadline:
            if result := predicate():
                return result
            await self.pause(.2)
        raise Incomplete(reason)

    async def readiness(self) -> dict:
        deadline = monotonic() + READINESS_SECONDS
        while monotonic() < deadline:
            ready = await self.api.get("/health/ready")
            row = self.metrics[-1] if self.metrics else {}
            checkpoint = (row.get("checkpoints") or {}).get("completed")
            if ready.status_code == 200 and row.get("attempt_identity") and checkpoint:
                if topology.enabled(self.args):
                    details = row.get("task_metrics")
                    if not details:
                        await self.pause(.5)
                        continue
                    runtime = self.evidence.manifest["taskmanager_topology"]["actual"]
                    assigned = topology.verify_placement(details["vertices"],
                        {worker["resource_id"] for worker in runtime["workers"]}, self.args.parallelism,
                        require_all_workers=self.args.parallelism == runtime["slots_total"])
                    placement = {"observed_at": row["observed_at"], "completed_checkpoint": checkpoint,
                                 "subtasks_by_worker": assigned}
                    atomic(self.path / "taskmanager-placement.json", placement)
                    self.evidence.manifest["taskmanager_topology"]["placement"] = placement
                    self.evidence.save()
                return row
            await self.pause(.5)
        raise Incomplete("readiness timeout waiting for API, RUNNING attempts and completed checkpoint")

    async def generation(self, schedule: Schedule, start: float, active_end: float,
                         latest: dict, windows: dict) -> dict:
        self.stack.env["BENCH_START"] = schedule.start.isoformat()
        await asyncio.to_thread(self.stack.capture, "simulator-start.log", "up", "-d", "--no-deps", "--no-build",
                                "simulator", timeout=40)
        if pinned_runtime_required(self.args):
            await asyncio.to_thread(lambda: require_deployed_runtime(
                self.stack.container_details(), self.args.limits, getattr(self.args, "_approved_images", IMAGES)))
        await self.pause(max(0, start - monotonic()))
        self.phase = self.probes.phase = "warmup"
        with self.evidence.phase("warmup"):
            await self.wait_simulator_until(self.measure_seconds[0])
        self.phase = self.probes.phase = "measurement"
        with self.evidence.phase("measurement"):
            self.measurement_started()
            anchor = self.metrics[-1]["monotonic_seconds"] if self.metrics else None
            initial_probe = probe_start(monotonic(), anchor, self.args.metrics_interval, active_end)
            self.summary["schedule"]["first_probe_not_before_monotonic_seconds"] = initial_probe
            atomic(self.path / "schedule.json", self.summary["schedule"])
            await self.pause(max(0., initial_probe - monotonic()))
            self.tasks.extend(asyncio.create_task(self.probes.device_loop(p, device, active_end))
                              for p, device in latest.items())
            await self.pause(min(1., max(0, active_end - monotonic())))
            events = [self.probes.send("window", p, device) for p, device in windows.items()]
            self.tasks.extend(asyncio.create_task(self.probes.observe_latest(row)) for row in events)
            self.tasks.append(asyncio.create_task(
                self.probes.observe_windows(self.probes.expected_windows(events), active_end + self.args.drain_timeout)))
            await self.wait_simulator_until(active_end)
        self.phase = self.probes.phase = "flush"
        with self.evidence.phase("producer_stop_and_flush"):
            deadline = monotonic() + 25
            while monotonic() < deadline:
                log = await asyncio.to_thread(self.stack.capture, "producer.log", "logs", "--no-color", "simulator")
                if result := final_log(log):
                    self.summary["producer"] = result
                    return result
                await self.pause(.4)
            raise Incomplete("producer flush timeout or missing terminal producer metrics")

    async def wait_simulator_until(self, deadline: float) -> None:
        while monotonic() + .3 < deadline:
            await self.pause(min(3., max(0, deadline - monotonic())))
            log = await asyncio.to_thread(self.stack.capture, "producer.log", "logs", "--no-color", "simulator")
            if result := final_log(log):
                self.summary["producer"] = result
                if monotonic() + 1 < deadline:
                    raise Incomplete("producer exited before the end of the scheduled phase")

    async def drain(self, schedule: Schedule, main_end: dict[int, int], tail: dict) -> tuple[dict, dict]:
        self.phase = self.probes.phase = "drain"
        started = monotonic()
        timeout = started + self.args.drain_timeout
        required_watermark = int((schedule.end + timedelta(seconds=50)).timestamp() * 1000) - 1
        checkpoint_floor = None
        end = None
        summary = {"started_at": utc(), "timeout_seconds": self.args.drain_timeout,
                   "required_watermark_ms": required_watermark, "completed": False, "main_flush_end": main_end}
        self.summary["drain"] = summary
        sent = float("-inf")
        while monotonic() < timeout:
            metric = self.metrics[-1] if self.metrics else {}
            lag = self.lags[-1] if self.lags else {}
            vertex = ((metric.get("task_metrics") or {}).get("vertices") or {}).get("process-telemetry", {})
            marks = [row["currentInputWatermark"] for row in vertex.get("subtasks", [])]
            checkpoints = metric.get("checkpoints") or {}
            checkpoint = (checkpoints.get("completed") or {}).get("id")
            summary.update(observed_watermarks_ms=marks, residual_kafka_lag=lag,
                           source_pending_records=metric.get("source_pending_records"), completed_checkpoint_id=checkpoint,
                           duration_seconds=monotonic() - started)
            atomic(self.path / "drain.json", summary)
            if checkpoint_floor is None:
                if advance(marks, required_watermark) and checkpoint is not None:
                    # Freeze offsets only after every tail callback has run.
                    pending = self.probes.producer.flush(.4)
                    if not pending:
                        end = await asyncio.to_thread(self.kafka.ends)
                        checkpoint_floor = checkpoints.get("latest_started_id") or checkpoint
                        summary.update(watermark_checkpoint_floor=checkpoint_floor, drain_end=end)
                elif monotonic() - sent >= 2.:
                    for partition_number, device in tail.items():
                        self.probes.send("tail", partition_number, device)
                    sent = monotonic()
            elif (advance(marks, required_watermark) and checkpoint is not None and checkpoint > checkpoint_floor
                  and self.drain_ready(metric, lag, end)):
                summary.update(completed=True, ended_at=utc(), duration_seconds=monotonic() - started)
                atomic(self.path / "drain.json", summary)
                return end, metric
            await self.pause(.5)
        raise Incomplete("drain timeout waiting for watermarks, a later completed checkpoint and committed offset fence")

    async def execute(self) -> None:
        sampler = asyncio.create_task(self.collect())
        self.tasks.append(sampler)
        try:
            with self.evidence.phase("readiness"):
                baseline = await self.readiness()
                start_offsets = await asyncio.to_thread(self.kafka.ends)
                if any(start_offsets.values()) or any((await asyncio.to_thread(self.kafka.ends, "sensor-events-rejected")).values()):
                    raise ValueError("isolated Kafka topics are not empty")
                atomic(self.path / "initial-offsets.json", {"observed_at": utc(), "input": start_offsets,
                                                            "dlq": {"0": 0, "1": 0, "2": 0}})
            latest, window, tail, _ = controls(self.args.devices)
            now = datetime.now(UTC)
            schedule = Schedule.future(now, self.args.warmup, self.args.measurement)
            start = monotonic() + (schedule.start - now).total_seconds()
            self.measure_seconds = (start + self.args.warmup, start + self.args.warmup + self.args.measurement)
            self.summary["schedule"] = {"start_utc": schedule.start.isoformat(),
                                        "measurement_start_utc": schedule.measurement.isoformat(),
                                        "measurement_end_utc_exclusive": schedule.end.isoformat(),
                                        "measurement_monotonic_seconds": self.measure_seconds}
            atomic(self.path / "schedule.json", self.summary["schedule"])
            produced = await self.generation(schedule, start, self.measure_seconds[1], latest, window)
            main_end = await asyncio.to_thread(self.kafka.ends)
            with self.evidence.phase("controlled_drain"):
                end, final = await self.drain(schedule, main_end, tail)
            self.phase = self.probes.phase = "reconciliation"
            with self.evidence.phase("data_reconciliation"):
                try:
                    result = await asyncio.to_thread(reconcile, self.stack, schedule, start_offsets, main_end, end,
                                                     produced, self.probes.published, baseline, final)
                except (KafkaException, ValueError, KeyError, TypeError, TimeoutError, subprocess.TimeoutExpired) as error:
                    atomic(self.path / "reconciliation.json", {"observed_at": utc(), "passed": None,
                           "error": self.stack.scrub(str(error)), "offsets": {"start": start_offsets,
                           "main_flush_end": main_end, "drain_end": end}})
                    raise Incomplete("reconciliation evidence unavailable") from error
                atomic(self.path / "reconciliation.json", result)
                self.summary["reconciliation_passed"] = result["passed"]
                self.summary["accepted_throughput_tumbling_events_per_second"] = (
                    result["cohorts"]["measurement"]["accepted_vs_tumbling"]["actual"] / self.args.measurement)
                if not getattr(self.args, "_stage_9c3b", False):
                    await self.verify_results(result, window, latest)
            if getattr(self.args, "_stage_9c3b", False):
                with self.evidence.phase("watermark_diagnostics"):
                    try:
                        distribution = await asyncio.to_thread(rejection_distribution, self.stack.bootstrap,
                                                               schedule, result["dlq"], monotonic() + 30)
                        atomic(self.path / "rejection-distribution.json", distribution)
                    except (KafkaException, ValueError, TimeoutError, KeyError) as error:
                        append(self.path / "collection-errors.jsonl", {"source": "rejection_distribution",
                               "error": str(error)})
                await self.verify_results(result, window, latest)
        finally:
            for task in self.tasks:
                task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)
            self.probes.producer.flush(.8)
            self.summarize()

    def summarize(self) -> None:
        intervals = accepted_intervals(self.metrics, self.probes, self.summary["schedule"]) if self.measure_seconds else []
        rates = [row["main_accepted_events_per_second"] for row in intervals]
        raw_rates = [row["all_devices_accepted_events_per_second"] for row in intervals
                     if row["all_devices_accepted_events_per_second"] is not None]
        for row in intervals:
            append(self.path / "accepted-throughput.jsonl", row)
        measurements = [row for row in self.metrics if row["phase"] == "measurement"]
        lag = [row["committed_lag_records"] for row in self.lags
               if row["phase"] == "measurement" and row["committed_lag_records"] is not None]
        pending = [row["source_pending_records"] for row in measurements if row.get("source_pending_records") is not None]
        report = self.summary
        report.update(flink_accepted_events_per_second=describe([value for value in rates if value is not None]),
                      flink_accepted_all_devices_events_per_second=describe(raw_rates),
                      flink_accepted_interval_samples=len(rates), flink_attempt_epochs=len(self.observed_attempts),
                      committed_lag_records=describe(lag), flink_source_pending_records=describe(pending),
                      resources_measurement=summarize_resources([row for row in self.resources if row["phase"] == "measurement"]),
                      latency=self.probes.latency_summary(),
                      latest_write_latency_backend=next((row for row in reversed(self.latest_writes)
                         if row["phase"] == "measurement" and row.get("latest_write_latency_samples")), None),
                      checkpoints=(self.metrics[-1].get("checkpoints") if self.metrics else None))
        stats = report.get("producer", {}).get("phases", {}).get("measurement")
        if stats:
            report["target_achieved"] = (stats["generation_per_second"] is not None and
                                         stats["generation_per_second"] >= .99 * self.args.target_events_per_second and
                                         stats["acknowledged_total"] >= .99 * self.args.target_events_per_second
                                         * self.args.measurement)
        if report["stable"] is None and report.get("drain", {}).get("completed") and lag and pending:
            report["stable"] = len(self.observed_attempts) == 1 and not self.fatal and not growing(
                pending, max(100, self.args.target_events_per_second * 8))


def checkpoint_context(path: Path, span_seconds: float) -> None:
    history_file = path / "checkpoints.jsonl"
    if not history_file.exists():
        return
    failed = {}
    for line in history_file.read_text().splitlines():
        for checkpoint in json.loads(line).get("history", []):
            if checkpoint["status"] == "FAILED":
                failed[checkpoint["id"]] = checkpoint
    contexts = []
    for identifier, checkpoint in sorted(failed.items()):
        begin = checkpoint.get("trigger_timestamp")
        ended = checkpoint.get("failure_timestamp") or checkpoint.get("latest_ack_timestamp")
        if begin is None:
            continue
        if ended is None or ended < begin:
            ended = begin
        low, high = begin - span_seconds * 1000, ended + span_seconds * 1000
        sources = {}
        for file in ("metrics.jsonl", "resources.jsonl", "kafka-lag.jsonl"):
            if not (path / file).exists():
                continue
            rows = (json.loads(line) for line in (path / file).read_text().splitlines())
            sources[file] = [row for row in rows
                             if low <= datetime.fromisoformat(row["observed_at"]).timestamp() * 1000 <= high]
        contexts.append({"id": identifier, "history": checkpoint, "surrounding_samples": sources})
    atomic(path / "checkpoint-failure-context.json", {"observed_at": utc(), "margin_seconds": span_seconds,
                                                      "failures": contexts})


async def live(stack: Stack, evidence: Artifacts, jid: str, summary: dict,
               profile: type[Live] = Live) -> None:
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    for name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(name, task.cancel)
    try:
        async with (
            httpx.AsyncClient(base_url=stack.address("backend", "8000"), timeout=2, trust_env=False) as api,
            httpx.AsyncClient(base_url=stack.address("jobmanager", "8081"), timeout=3, trust_env=False) as rest
        ):
            kafka = KafkaObserver(stack.bootstrap, stack.settings["FLINK_KAFKA_GROUP_ID"])
            probes = Probes(stack.bootstrap, api, evidence.path, stack.args.run_id,
                            stack.args.probe_interval, stack.args.probe_period, stack.args.probe_timeout)
            try:
                observer = SourceOffsetObserver if getattr(stack.args, "_stage_9c3b", False) else FlinkObserver
                await profile(stack, evidence, api, observer(rest, jid, evidence.path), probes, kafka, summary).execute()
            finally:
                kafka.close()
    except asyncio.CancelledError as error:
        raise Interrupted("signal received") from error
    finally:
        for name in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(name)
            signal.signal(name, request_stop)


def request_stop(signum: int, _frame: Any) -> None:
    raise Interrupted(f"received {signal.Signals(signum).name}")


def export(stack: Stack, summary: dict, jid: str | None) -> None:
    checkpoint_context(stack.directory, stack.args.metrics_interval * 2)
    inventory = stack.inventory()
    atomic(stack.directory / "container-environment.json",
           {"observed_at": utc(), **inventory, "images": stack.images(inventory["containers"])})
    if topology.enabled(stack.args):
        topology.snapshot_throttling(stack, [row for row in inventory["containers"]
                                             if row["service"] == "taskmanager"], "end")
    if inventory["containers"]:
        stack.capture("compose.log", "logs", "--no-color", "--timestamps", timeout=55)
        services = {row["service"] for row in inventory["containers"]}
        if "simulator" in services:
            stack.capture("producer.log", "logs", "--no-color", "simulator")
            final = final_log((stack.directory / "producer.log").read_text())
            if final:
                summary["producer"] = final
        if "jobmanager" in services:
            stack.capture("flink.log", "logs", "--no-color", "--timestamps", "jobmanager", "taskmanager")
    if jid is None:
        return
    try:
        with httpx.Client(base_url=stack.address("jobmanager", "8081"), timeout=3, trust_env=False) as rest:
            for name in ("checkpoints", "exceptions"):
                response = rest.get(f"/jobs/{jid}/{name}")
                response.raise_for_status()
                data = response.json()
                atomic(stack.directory / f"final-flink-{name}.json", {"observed_at": utc(), "data": data})
                if name == "checkpoints" and (getattr(stack.args, "_stage_9c3b", False) or topology.enabled(stack.args)):
                    export_checkpoint_details(stack.directory, rest, jid, data, topology.enabled(stack.args))
    except (httpx.HTTPError, RuntimeError, ValueError) as error:
        atomic(stack.directory / "final-flink-diagnostic-error.json",
               {"observed_at": utc(), "error": type(error).__name__})


def export_checkpoint_details(directory: Path, rest: httpx.Client, jid: str, checkpoints: dict,
                              all_vertices: bool = False) -> None:
    job_url = f"/jobs/{jid}"
    job = rest.get(job_url)
    job.raise_for_status()
    graph = job.json()["vertices"]
    vertices = [row["id"] for row in graph if all_vertices or row["name"] == "process-telemetry"
                or row["name"].startswith("Source: factory_raw_kafka[")]
    counter_rows = []
    for row in graph:
        operator = row["name"]
        keys = {"validate-records": ("received_total", "invalid_total"),
                "process-telemetry": ("accepted_total", "duplicate_total", "too_late_total")}.get(operator)
        if not keys:
            continue
        metric_ids = {f"{operator}.{key}": key for key in keys}
        for index in range(row["parallelism"]):
            try:
                counters = rest.get(f"{job_url}/vertices/{row['id']}/subtasks/{index}/metrics",
                                    params={"get": ",".join(metric_ids)})
                counters.raise_for_status()
                found = {value["id"]: value.get("value") for value in counters.json()}
                counter_rows.append({"operator": operator, "subtask": index,
                                     "counters": {key: found.get(name) for name, key in metric_ids.items()}})
            except (httpx.HTTPError, AttributeError, KeyError, TypeError, ValueError) as error:
                counter_rows.append({"operator": operator, "subtask": index, "observation_error": str(error)})
    atomic(directory / "final-outcome-subtasks.json", {"observed_at": utc(), "rows": counter_rows})
    for row in checkpoints.get("history", [])[:10]:
        if row["status"] != "COMPLETED":
            continue
        checkpoint = row["id"]
        artifact = directory / f"completed-checkpoint-{checkpoint}.json"
        if artifact.exists():
            continue
        try:
            url = f"{job_url}/checkpoints/details/{checkpoint}"
            detail = rest.get(url)
            detail.raise_for_status()
            tasks = []
            for vertex in vertices:
                task = rest.get(f"{url}/subtasks/{vertex}")
                task.raise_for_status()
                tasks.append(task.json())
            atomic(artifact, {"details": detail.json(), "focused_tasks": tasks})
        except (httpx.HTTPError, ValueError, KeyError) as error:
            append(directory / "collection-errors.jsonl", {"source": "completed_checkpoint",
                   "checkpoint_id": checkpoint, "error": str(error)})


def initialize_topics(stack: Stack) -> None:
    for suffix in ("", "-retry"):
        filename = f"kafka-init{suffix}.log"
        result = stack.compose("run", "--rm", "--no-deps", "--pull", "never", "-T", "kafka-init",
                               timeout=60, check=False)
        details = stack.scrub(result.stdout + result.stderr)
        (stack.directory / filename).write_text(details)
        if not result.returncode:
            return
        # A new broker can briefly lag topic creation in metadata or config lookups.
        if suffix or "UNKNOWN_TOPIC_OR_PART" not in details or '"topic_created"' not in details:
            raise RuntimeError(f"Kafka initialization failed; see {filename}")


def build_runtime_images(stack: Stack, pinned_runtime: bool) -> None:
    if pinned_runtime or os.environ.get("BENCH_MATRIX_REUSE_IMAGES") == "1":
        return
    overlay = json.loads(stack.overlay.read_text())
    prefix = "sf-benchmark-"
    for service in overlay["services"].values():
        image = service.get("image", "")
        if image.startswith(prefix):
            service["image"] = f"{stack.project}-{image.removeprefix(prefix)}"
    atomic(stack.overlay, overlay)
    services = ["jobmanager", "kafka-init", "database-init", "backend"]
    if stack.args.dashboard:
        services.append("dashboard")
    stack.capture("build.log", "build", *services, timeout=360)


def execute(args: argparse.Namespace, config: dict, parent: str | None, profile: type[Live] = Live) -> int:
    evidence = Artifacts(args.output / config["run_id"], config, parent)
    stack = Stack(args, evidence.path)
    topology.apply_process_memory(stack)
    evidence.manifest["taskmanager_topology"] = {"requested": config["taskmanager_topology"]}
    summary = {"run_id": config["run_id"], "status": "failed", "target_achieved": None,
               "stable": None, "reconciliation_passed": None, "smoke": args.smoke}
    owned = False
    jid = None
    status = "failed"
    high_load = args.target_events_per_second >= HIGH_LOAD_RATE
    try:
        with evidence.phase("preflight"):
            retained = estimate(stack)
            atomic(evidence.path / "storage-budget.json", retained)
            for warning in retained["warnings"]:
                print(json.dumps({"preflight_warning": warning}), flush=True)
            if retained["errors"]:
                if high_load:
                    summary["high_load_admission"] = "blocked_before_live_load"
                    atomic(evidence.path / "high-load-admission.json",
                           {"decision": "blocked_before_live_load", "reason": "; ".join(retained["errors"])})
                raise ValueError("; ".join(retained["errors"]))
            checks, errors = live_preflight(stack, retained)
            atomic(evidence.path / "environment.json", environment(stack, checks, retained))
            if "high_load_admission" in checks:
                atomic(evidence.path / "high-load-admission.json", checks["high_load_admission"])
                summary["high_load_admission"] = checks["high_load_admission"]["decision"]
            if errors:
                raise ValueError("; ".join(errors))
            approved_digest = checks["high_load_admission"]["evidence_sha256"] if high_load else None
            args._approved_images = trusted_images(approved_digest) if high_load else IMAGES
            checks["benchmark_subnets"] = stack.configure()
            profile.configure(stack, retained)
            if topology.enabled(args):
                evidence.manifest["taskmanager_topology"]["compose"] = topology.verify_compose(stack)
            atomic(evidence.path / "environment.json", environment(stack, checks, retained))
            evidence.manifest["ownership"] = "exclusive_compose_project"
            evidence.save()
            owned = True
        with evidence.phase("infrastructure_startup"):
            pinned_runtime = pinned_runtime_required(args)
            build_runtime_images(stack, pinned_runtime)
            stack.capture("startup.log", "up", "-d", "--no-build", "--wait", "--wait-timeout", "130",
                          "postgres", "kafka", "jobmanager", "taskmanager", timeout=155)
            disk = stack.disk_bytes()
            checks["docker"]["data_disk_free_bytes_at_start"] = disk
            atomic(evidence.path / "environment.json", environment(stack, checks, retained))
            if errors := disk_errors(retained, shutil.disk_usage(evidence.path).free, disk):
                raise ValueError("; ".join(errors))
            evidence.manifest["resources"] = stack.inventory()
            if pinned_runtime:
                require_deployed_runtime(evidence.manifest["resources"]["containers"], args.limits, args._approved_images)
            if topology.enabled(args):
                evidence.manifest["taskmanager_topology"]["actual"] = topology.inspect_workers(stack)
                topology.snapshot_throttling(stack, evidence.manifest["taskmanager_topology"]["actual"]["workers"],
                                             "start")
            evidence.save()
        with evidence.phase("database_and_kafka_initialization"):
            stack.capture("database-init.log", "run", "--rm", "--no-deps", "-T", "database-init", timeout=65)
            initialize_topics(stack)
            if high_load or topology.enabled(args) or profile is not Live:
                from benchmarks.reconciliation_kafka import actual_topics
                topics = actual_topics(stack)
                atomic(evidence.path / "actual-topic-config.json", topics)
                profile.verify_topics(topics, retained)
            if high_load:
                require_deployed_topics(topics, args.high_load_evidence, approved_digest)
            baseline = initialize_sql(stack)
            if baseline["catalog"] != controls(args.devices)[3] or any(value for key, value in baseline.items() if key != "catalog"):
                raise ValueError("invalid initial database state")
            postgres_settings = stack.sql("""
                SELECT jsonb_object_agg(name, setting || coalesce(' ' || unit, ''))
                FROM pg_settings WHERE name IN ('server_version','shared_buffers','work_mem','max_connections',
                'wal_level','synchronous_commit','fsync','TimeZone','log_timezone','effective_cache_size')
            """)
            atomic(evidence.path / "initial-database.json", {"observed_at": utc(), "rows": baseline,
                                                             "settings": json.loads(postgres_settings)})
        with evidence.phase("flink_job_startup"):
            response = stack.capture("submission.log", "exec", "-T", "jobmanager", "python", "-m",
                                     "processor.submit", "fresh", "--parallelism", str(args.parallelism), timeout=125)
            jid = json.loads(response.splitlines()[-1])["job_id"]
            services = ["backend", "dashboard"] if args.dashboard else ["backend"]
            stack.capture("interfaces-startup.log", "up", "-d", "--no-build", "--wait", "--wait-timeout", "45",
                          *services, timeout=65)
            if pinned_runtime:
                require_deployed_runtime(stack.container_details(), args.limits, args._approved_images)
            evidence.manifest.update(job_id=jid, resources=stack.inventory(), ports={
                "flink": stack.address("jobmanager", "8081"), "kafka_monitor": stack.bootstrap,
                "backend": stack.address("backend", "8000")})
            evidence.save()
        asyncio.run(live(stack, evidence, jid, summary, profile))
        if not args.smoke and not summary["flink_accepted_events_per_second"]["samples"]:
            raise Incomplete("no Flink throughput interval unambiguously separates the control probes")
        status = "completed"
    except (Incomplete, Interrupted, KeyboardInterrupt) as error:
        status = "incomplete" if isinstance(error, Incomplete) else "aborted"
        summary["reason"] = stack.scrub(str(error))
    except (ValueError, OSError, RuntimeError, AttributeError, KeyError, KafkaException, httpx.HTTPError,
            subprocess.TimeoutExpired) as error:
        summary["reason"] = stack.scrub(str(error))
    finally:
        summary["status"] = status
        atomic(evidence.path / "summary.json", summary)
        if owned:
            status = finish(stack, evidence, summary, jid, status)
        evidence.manifest.update(status=status, retry_required=status != "completed")
        evidence.save()
    print(json.dumps({"status": status, "run_id": config["run_id"], "reason": summary.get("reason"),
                      "target_achieved": summary["target_achieved"], "stable": summary["stable"],
                      "reconciliation_passed": summary["reconciliation_passed"]}, ensure_ascii=False), flush=True)
    return EXIT[status]


def finish(stack: Stack, evidence: Artifacts, summary: dict, jid: str | None, status: str) -> str:
    try:
        if status != "completed":
            stack.compose("stop", "-t", "20", "simulator", timeout=28, check=False)
        with evidence.phase("artifact_export"):
            export(stack, summary, jid)
            atomic(evidence.path / "summary.json", summary)
        with evidence.phase("teardown"):
            if stack.args.keep_resources:
                stack.compose("stop", timeout=55)
                evidence.manifest["cleanup"] = "stopped_and_retained"
            else:
                stack.capture("teardown.log", "down", "--volumes", "--remove-orphans", timeout=95)
                if any(stack.inventory().values()):
                    raise RuntimeError("some owned Docker resources remain")
                evidence.manifest["cleanup"] = "removed"
    except (ValueError, OSError, RuntimeError, Interrupted, subprocess.TimeoutExpired) as error:
        evidence.manifest["cleanup"] = "pending"
        summary["cleanup_error"] = stack.scrub(str(error))
        if status == "completed":
            status = "incomplete"
    finally:
        summary["status"] = status
        atomic(evidence.path / "summary.json", summary)
    return status


def cleanup(args: argparse.Namespace) -> int:
    directory = args.output / str(args.run_id)
    manifest = json.loads((directory / "manifest.json").read_text())
    stack = Stack(args, directory)
    if manifest["project"] != stack.project or manifest["ownership"] != "exclusive_compose_project":
        raise ValueError("manifest does not show exclusive ownership")
    if manifest["cleanup"] == "removed":
        print(json.dumps({"status": "already_clean", "run_id": str(args.run_id)}))
        return 0
    stack.compose("stop", "-t", "20", "simulator", timeout=28, check=False)
    summary = json.loads((directory / "summary.json").read_text()) if (directory / "summary.json").exists() else {
        "status": "aborted", "reason": "interrupted before summary export", "run_id": str(args.run_id)}
    export(stack, summary, manifest.get("job_id"))
    if manifest["status"] == "running":
        manifest["status"] = "aborted"
    atomic(directory / "summary.json", summary)
    stack.capture("teardown.log", "down", "--volumes", "--remove-orphans", timeout=95)
    if any(stack.inventory().values()):
        raise RuntimeError("some owned Docker resources remain")
    manifest.update(cleanup="removed", updated_at=utc(), artifacts=sorted(i.name for i in directory.iterdir()))
    atomic(directory / "manifest.json", manifest)
    print(json.dumps({"status": "cleaned", "run_id": str(args.run_id)}))
    return 0


def main() -> int:
    args = arguments()
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    config = configuration(args)
    args._stage_9c3b = os.environ.get("BENCH_STAGE_9C3B") == "1"
    try:
        if args.check:
            stack = Stack(args, args.output)
            topology.apply_process_memory(stack)
            retained = estimate(stack)
            errors = list(retained["errors"])
            result = {"config": config, "retention": retained}
            if args.check_environment:
                try:
                    checks, environment_errors = live_preflight(stack, retained)
                    result["environment"] = environment(stack, checks, retained)
                    errors.extend(environment_errors)
                except (ValueError, OSError, RuntimeError, subprocess.TimeoutExpired) as error:
                    errors.append("environment preflight unavailable: " + stack.scrub(str(error)))
            else:
                free = disk_available(args.output)
                result["host_artifact_disk_free_bytes"] = free
                errors.extend(disk_errors(retained, free))
                if args.target_events_per_second >= HIGH_LOAD_RATE:
                    errors.append("blocked_before_live_load: a fresh environment preflight is required")
            result.update(status="blocked" if errors else "configuration_valid", errors=errors)
            print(json.dumps(result, indent=2))
            return 2 if errors else 0
        with project_lock(config["run_id"]):
            if args.cleanup:
                return cleanup(args)
            parent, skip = retry(args, config)
            if skip:
                print(json.dumps({"status": "completed", "run_id": parent, "skipped": True}))
                return 0
            if parent:
                with project_lock(str(args.run_id)):
                    return execute(args, configuration(args), parent)
            return execute(args, config, None)
    except Interrupted as error:
        print(json.dumps({"status": "aborted", "reason": str(error)}))
        return EXIT["aborted"]
    except (ValueError, OSError, RuntimeError, KeyError, subprocess.TimeoutExpired) as error:
        print(json.dumps({"status": "failed", "reason": type(error).__name__ if isinstance(error, OSError) else str(error)}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

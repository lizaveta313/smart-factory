"""Benchmark configuration, cohorts and arithmetic shared by host and simulator."""

import argparse
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from math import ceil, isfinite
from pathlib import Path
import statistics
from uuid import UUID, uuid4

from producer.catalog import Device, build_catalog

PARTITIONS = 6
CONSERVATIVE_RETENTION_RATE = 1_000
HIGH_LOAD_RATE = 10_000
RECONCILIATION_SECONDS = 120
FULL_REFERENCE_MAX = 50_000
DEFAULT_LIMITS = {
    "kafka": (1.0, 1024), "postgres": (1.5, 1024), "jobmanager": (1.0, 1280),
    "taskmanager": (3.0, 2304), "simulator": (1.0, 256), "backend": (0.75, 384),
    "dashboard": (0.5, 384),
}
DEFAULT_TM_PROCESS_MIB = 1728
# Flink 1.20 defaults leave 60% of Flink memory for framework, network and
# task heap at the minimum process size. JVM metaspace and overhead are separate.
MIN_TM_PROCESS_MIB = 256 + 192 + ceil((128 + 128 + 64) / (1 - 0.4))
ROOT = Path(__file__).resolve().parents[1]


def partition(key: str) -> int:
    data = key.encode()
    multiplier = 0x5BD1E995
    mask = 0xFFFFFFFF
    value = 0x9747B28C ^ len(data)
    blocks = len(data) // 4 * 4
    for index in range(0, blocks, 4):
        word = int.from_bytes(data[index:index + 4], "little") * multiplier & mask
        word = ((word >> 24) ^ word) * multiplier & mask
        value = (value * multiplier & mask) ^ word
    if data[blocks:]:
        value = ((value ^ int.from_bytes(data[blocks:], "little")) * multiplier) & mask
    value = ((value ^ (value >> 13)) * multiplier) & mask
    return ((value ^ (value >> 15)) & 0x7FFFFFFF) % PARTITIONS


def distribution(count: int) -> dict[int, int]:
    counts = Counter(partition(device.device_id) for device in build_catalog(count))
    return {p: counts[p] for p in range(PARTITIONS)}


def controls(count: int) -> tuple[dict[int, Device], dict[int, Device], dict[int, Device], int]:
    selected: dict[int, list[Device]] = {p: [] for p in range(PARTITIONS)}
    for index, device in enumerate(build_catalog(count + 500)[count:], count + 1):
        devices = selected[partition(device.device_id)]
        if len(devices) < 3:
            devices.append(device)
        if all(len(items) == 3 for items in selected.values()):
            return ({p: items[0] for p, items in selected.items()},
                    {p: items[1] for p, items in selected.items()},
                    {p: items[2] for p, items in selected.items()}, index)
    raise ValueError("could not select control devices")


@dataclass(frozen=True)
class Schedule:
    start: datetime
    warmup_seconds: int
    measurement_seconds: int

    @property
    def measurement(self) -> datetime:
        return self.start + timedelta(seconds=self.warmup_seconds)

    @property
    def end(self) -> datetime:
        return self.measurement + timedelta(seconds=self.measurement_seconds)

    def cohort(self, event_time: datetime) -> str:
        if self.start <= event_time < self.measurement:
            return "warmup"
        if self.measurement <= event_time < self.end:
            return "measurement"
        raise ValueError("main event time outside cohort")

    @classmethod
    def future(cls, now: datetime, warmup: int, measurement: int) -> "Schedule":
        start = datetime.fromtimestamp(ceil((now.timestamp() + 6) / 10) * 10, UTC)
        return cls(start, warmup, measurement)


def percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = int(position)
    return ordered[lower] + (ordered[ceil(position)] - ordered[lower]) * (position - lower)


def describe(values: list[float]) -> dict:
    return {"samples": len(values), "min": min(values, default=None), "max": max(values, default=None),
            "mean": statistics.fmean(values) if values else None,
            "p50": percentile(values, .5), "p95": percentile(values, .95),
            "p99": percentile(values, .99) if len(values) >= 100 else None,
            "small_sample": len(values) < 100}


def complete_sum(values: list[int | None]) -> int | None:
    return sum(item for item in values if item is not None) if values and None not in values else None


def lag_row(begin: int, end: int, committed: int | None) -> dict:
    return {"log_start_offset": begin, "log_end_offset": end, "committed_offset": committed,
            "committed_lag_records": end - committed if committed is not None and 0 <= committed <= end else None,
            "committed_before_log_start": committed < begin if committed is not None else None}


def resource_summary(rows: list[dict]) -> dict:
    fields = ("cpu_percent", "memory_bytes", "memory_limit_bytes", "network_rx_bytes", "network_tx_bytes",
              "block_read_bytes", "block_write_bytes")
    return {name: {"median": percentile(values, .5), "peak": max(values, default=None)}
            for name in fields if (values := [row[name] for row in rows if row.get(name) is not None])}


def arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run one isolated Smart Factory benchmark")
    parser.add_argument("--target-events-per-second", type=int, default=100)
    parser.add_argument("--parallelism", type=int, default=2)
    parser.add_argument("--taskmanagers", type=int, default=1)
    parser.add_argument("--slots", type=int, default=4)
    parser.add_argument("--devices", type=int, default=60)
    parser.add_argument("--warmup", type=int, default=60)
    parser.add_argument("--measurement", type=int, default=180)
    parser.add_argument("--drain-timeout", type=int, default=115)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--anomaly-probability", type=float, default=.01)
    parser.add_argument("--late-event-probability", type=float, default=0.)
    parser.add_argument("--metrics-interval", type=float, default=5.)
    parser.add_argument("--probe-interval", type=float, default=.25, help="HTTP polling period in seconds")
    parser.add_argument("--probe-period", type=float, default=5., help="minimum seconds between probes per device")
    parser.add_argument("--probe-timeout", type=float, default=8.)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--run-id", type=UUID)
    parser.add_argument("--output", type=Path, default=ROOT / ".venv/stage9-evidence")
    parser.add_argument("--limit", action="append", default=[], metavar="SERVICE=CPU,MIB",
                        help="resource limit for each container of the service")
    parser.add_argument("--taskmanager-budget", metavar="CPU,MIB",
                        help="ceiling for all TaskManager replicas combined")
    parser.add_argument("--taskmanager-process-mib", type=int,
                        help="explicit Flink process size per TaskManager, preserving component defaults")
    parser.add_argument("--retention-bytes", type=int, help="override input topic retention bytes per partition")
    parser.add_argument("--dlq-retention-bytes", type=int, help="override DLQ retention bytes per partition")
    parser.add_argument("--retention-profile", choices=("auto", "expected", "conservative"), default="auto")
    parser.add_argument("--reconciliation-timeout", type=int, default=RECONCILIATION_SECONDS)
    parser.add_argument("--dashboard", action="store_true")
    parser.add_argument("--keep-resources", action="store_true")
    parser.add_argument("--check", action="store_true", help="validate configuration without starting Docker services")
    parser.add_argument("--check-environment", action="store_true",
                        help="include Docker resource checks and a temporary disk probe in --check")
    parser.add_argument("--high-load-evidence", help="explicit accepted Stage 9C.3A diagnostic gate artifact")
    parser.add_argument("--smoke", action="store_true", help="use 10 s warmup, 10 s measurement and at most 20 events/s")
    parser.add_argument("--resume", action="store_true", help="skip a completed identical run or link a fresh attempt")
    parser.add_argument("--cleanup", action="store_true", help="export logs and remove owned resources for --run-id")
    args = parser.parse_args(argv)
    if args.cleanup and (args.run_id is None or args.resume or args.check):
        parser.error("--cleanup requires --run-id and a standalone invocation")
    if args.resume and args.run_id is None:
        parser.error("--resume requires the original --run-id")
    if args.smoke:
        args.warmup, args.measurement = 10, 10
        args.target_events_per_second = min(args.target_events_per_second, 20)
    if not (1 <= args.target_events_per_second <= 10000 and 1 <= args.taskmanagers <= 8 and
            1 <= args.slots <= 32 and 1 <= args.parallelism <= min(128, args.taskmanagers * args.slots) and
            1 <= args.devices <= 1000 and 1 <= args.repeat and
            0 <= args.seed < 2**64 and 0 <= args.warmup <= 3600 and 10 <= args.measurement <= 3600 and
            args.warmup % 10 == args.measurement % 10 == 0 and 1 <= args.drain_timeout <= 600 and
            2 <= args.metrics_interval <= 30 and .1 <= args.probe_interval <= 5 and
            2 <= args.probe_period <= 60 and args.probe_interval <= args.probe_timeout <= 60 and
            all(0 <= p <= 1 for p in (args.anomaly_probability, args.late_event_probability))):
        parser.error("invalid rate, topology, catalog size, seed, durations, probability or polling interval")
    if args.check_environment and not args.check:
        parser.error("--check-environment requires --check")
    for name in ("retention_bytes", "dlq_retention_bytes"):
        value = getattr(args, name)
        if value is not None and not 2**20 <= value <= 2**40:
            parser.error(f"--{name.replace('_', '-')} must be in [1048576, 1099511627776]")
    if not 1 <= args.reconciliation_timeout <= 1800:
        parser.error("--reconciliation-timeout must be in [1, 1800] seconds")
    if args.target_events_per_second >= CONSERVATIVE_RETENTION_RATE and args.retention_profile == "expected":
        parser.error("targets of 1000 events/s or more require the conservative retention profile")
    limits = DEFAULT_LIMITS.copy()
    for item in args.limit:
        try:
            name, value = item.split("=")
            cpu, memory = value.split(",")
            cpus, mib = float(cpu), int(memory)
            if name not in limits or not isfinite(cpus) or not .1 <= cpus <= 128 or not 64 <= mib <= 131072:
                raise ValueError
            limits[name] = (cpus, mib)
        except ValueError:
            parser.error(f"invalid resource limit {item!r}; expected SERVICE=CPU,MIB")
    if not args.dashboard:
        del limits["dashboard"]
    tm_cpu, tm_mib = limits["taskmanager"]
    process_mib = (DEFAULT_TM_PROCESS_MIB if args.taskmanager_process_mib is None
                   else args.taskmanager_process_mib)
    if process_mib < MIN_TM_PROCESS_MIB:
        parser.error(f"TaskManager process size must be at least {MIN_TM_PROCESS_MIB} MiB with Flink memory defaults")
    if tm_mib < process_mib or limits["jobmanager"][1] < 1024 or limits["kafka"][1] < 768:
        parser.error("memory limits must accommodate Flink process sizes and the Kafka JVM")
    if args.taskmanager_budget is not None:
        try:
            cpu, memory = args.taskmanager_budget.split(",")
            budget_cpu, budget_mib = float(cpu), int(memory)
            if not isfinite(budget_cpu) or budget_cpu <= 0 or budget_mib <= 0:
                raise ValueError
        except ValueError:
            parser.error("invalid --taskmanager-budget; expected positive CPU,MIB")
        if round(tm_cpu * args.taskmanagers, 9) > budget_cpu or tm_mib * args.taskmanagers > budget_mib:
            parser.error("TaskManager replicas exceed the aggregate CPU/RAM budget")
        args.taskmanager_budget = [budget_cpu, budget_mib]
    args.limits = limits
    args.run_id = args.run_id or uuid4()
    return args

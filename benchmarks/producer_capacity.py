"""Run a frozen producer-only capacity experiment in sequential isolated projects."""

import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path
import signal
from subprocess import TimeoutExpired
from time import monotonic, process_time, sleep
from uuid import UUID, uuid4, uuid5

from confluent_kafka import KafkaException, TIMESTAMP_LOG_APPEND_TIME

from benchmarks.metrics import consumer, resource_rows, summarize_resources
from benchmarks.model import ROOT, arguments, distribution, partition
from benchmarks.reconcile import event_digest
from benchmarks.stack import Stack, append, atomic, budget, disk_available, docker, docker_disk_probe, utc
from benchmarks.storage import GIB
from processor.models import epoch_ms
from processor.validation import SKEW_MS
from producer.catalog import build_catalog
from producer.kafka_init import TOPICS
from producer.kafka_output import MAIN_TOPIC
from producer.kafka_read import records, require_range, watermarks

READ_TIMEOUT = 120
SUPPORTED_RATES = (100, 500, 1000, 2000, 5000, 10_000)
SOURCE_FILES = ("producer/catalog.py", "producer/config.py", "producer/events.py", "producer/generator.py",
                "producer/kafka_output.py", "producer/scheduler.py", "benchmarks/simulator.py",
                "benchmarks/capacity_probe.py", "benchmarks/producer_capacity.py")


def input_budget(rate: int, warmup: int, measurement: int, *, second_scan: bool = False) -> dict:
    planned = rate * (warmup + measurement)
    cycles, remainder = divmod(planned, 60)
    # Stage 9C.1 input estimate, without compression credit.
    sizes = {p: (cycles * devices + min(devices, remainder)) * (350 + 128) * 2
             for p, devices in distribution(60).items()}
    cfg = TOPICS[MAIN_TOPIC].config
    return {"planned_records": planned, "max_partition_bytes": max(sizes.values()),
            "retention_bytes_per_partition": int(cfg["retention.bytes"]),
            "required_retention_seconds": 120 + 3 + warmup + measurement + 35
            + READ_TIMEOUT * (2 if second_scan else 1) + 90,
            "retention_ms": int(cfg["retention.ms"]),
            "docker_disk_bytes_with_reserve": sum(sizes.values()) + 6 * GIB + 3 * GIB}


def event_count_for_device(total: int, index: int, devices: int) -> int:
    cycles, remainder = divmod(total, devices)
    return cycles + int(index < remainder)


def measure_offset_read(bootstrap: str, initial: dict[int, tuple[int, int]], final: dict[int, tuple[int, int]]) -> dict:
    start = {p: offsets[1] for p, offsets in initial.items()}
    end = {p: offsets[1] for p, offsets in final.items()}
    deadline = monotonic() + READ_TIMEOUT
    reader = consumer(bootstrap)
    try:
        require_range(MAIN_TOPIC, watermarks(reader, MAIN_TOPIC, deadline), start, end)
        wall_at, cpu_at = monotonic(), process_time()
        count = sum(1 for _ in records(reader, MAIN_TOPIC, start, end, deadline))
        seconds = monotonic() - wall_at
        return {"records": count, "scan_seconds": seconds, "cpu_seconds": process_time() - cpu_at,
                "records_per_second": count / seconds}
    finally:
        reader.close()


def reconcile_input(bootstrap: str, run_id: UUID, initial: dict[int, tuple[int, int]], producer: dict) -> dict:
    phases = producer["phases"]
    boundary = datetime.fromisoformat(producer["schedule"]["measurement"])
    warmup_start = datetime.fromisoformat(producer["schedule"]["start"])
    stop = datetime.fromisoformat(producer["schedule"]["end"])
    start = {p: offsets[1] for p, offsets in initial.items()}
    counters = Counter()
    seen = Counter()
    observed = Counter()
    expected = Counter()
    sizes = Counter()
    timestamps = {}
    timestamp_skew = Counter()
    devices = {d.device_id: i for i, d in enumerate(build_catalog(60))}
    device_partitions = {name: partition(name) for name in devices}
    expected_partitions = {"warmup": Counter(), "measurement": Counter()}
    warmup = phases["warmup"]["generated"]
    total = sum(phase["generated"] for phase in phases.values())
    for name, i in devices.items():
        p = device_partitions[name]
        count_warm = event_count_for_device(warmup, i, 60)
        expected_partitions["warmup"][p] += count_warm
        expected_partitions["measurement"][p] += event_count_for_device(total, i, 60) - count_warm

    wall_start, cpu_start = monotonic(), process_time()
    deadline = wall_start + READ_TIMEOUT
    client = consumer(bootstrap)
    try:
        final = watermarks(client, MAIN_TOPIC, deadline)
        if final.keys() != initial.keys():
            raise ValueError("the broker partition set changed")
        end = {p: offsets[1] for p, offsets in final.items()}
        require_range(MAIN_TOPIC, final, start, end)
        scanned_at = monotonic()
        for record in records(client, MAIN_TOPIC, start, end, deadline):
            payload = record.value()
            row = json.loads(payload)
            name = row["device_id"]
            p = record.partition()
            event_time = datetime.fromisoformat(row["event_time"])
            if not warmup_start <= event_time < stop:
                raise ValueError(f"event outside benchmark phases at {p}:{record.offset()}")
            phase = "warmup" if event_time < boundary else "measurement"
            if row["schema_version"] != 1 or name not in devices or record.key() != name.encode() or p != device_partitions[name]:
                raise ValueError(f"invalid schema, device or Kafka key at {p}:{record.offset()}")
            key = phase, name
            if key in timestamps and event_time < timestamps[key]:
                raise ValueError(f"event time regressed within the phase at {p}:{record.offset()}")
            published_ms = epoch_ms(datetime.fromisoformat(row["published_at"]))
            event_ms = epoch_ms(event_time)
            timestamp_type, append_ms = record.timestamp()
            if (timestamp_type != TIMESTAMP_LOG_APPEND_TIME or published_ms < event_ms - SKEW_MS
                    or published_ms > append_ms + SKEW_MS):
                raise ValueError(f"timestamp outside the v1 Kafka clock-skew contract at {p}:{record.offset()}")
            if published_ms < event_ms:
                timestamp_skew["publish_precedes_event"] += 1
                timestamp_skew["max_publish_lead_ms"] = max(timestamp_skew["max_publish_lead_ms"],
                                                           event_ms - published_ms)
            timestamps[key] = event_time
            counters[phase, p] += 1
            seen[key] += 1
            first = 0 if phase == "warmup" else event_count_for_device(warmup, devices[name], 60)
            identifier = UUID(row["event_id"])
            wanted = uuid5(run_id, f"{name}:{first + seen[key]}")
            if identifier != wanted:
                raise ValueError(f"unexpected UUID sequence or duplicate at {p}:{record.offset()}: "
                                 f"{phase} {name} at {event_time.isoformat()}, "
                                 f"expected ordinal {first + seen[key]} ({wanted}), got {identifier}")
            observed[key] += event_digest(identifier)
            expected[key] += event_digest(wanted)
            sizes[len(payload)] += 1
        scan_seconds = monotonic() - scanned_at
    finally:
        client.close()

    count = sum(sizes.values())
    dimensions = {}
    for name, phase in phases.items():
        actual = sum(counters[name, p] for p in start)
        dimensions[name] = {"acknowledged": phase["acknowledged_total"], "actual": actual,
                            "unexplained_deficit": max(0, phase["acknowledged_total"] - actual),
                            "excess": max(0, actual - phase["acknowledged_total"]),
                            "records_by_partition": {p: counters[name, p] for p in start},
                            "expected_by_partition": dict(expected_partitions[name])}
    verification = Counter()
    for name, phase in dimensions.items():
        verification["ack_balance"] += abs(phase["actual"] - phase["acknowledged"])
        verification["partition_distribution"] += sum(
            counters[name, p] != expected_partitions[name][p] for p in start)
        for key in ("failed_total", "unknown_total", "unsent_total"):
            verification[key] += phases[name][key]
    verification["fingerprints"] = sum(observed[key] != expected[key] for key in observed.keys() | expected.keys())
    verification["offset_count"] = abs(count - sum(end[p] - start[p] for p in start))
    verification["payload_sum"] = abs(sum(size * n for size, n in sizes.items()) -
                                      sum(row["acknowledged_payload_bytes"] for row in phases.values()))
    return {"passed": not any(verification.values()), "checks": dict(verification), "phases": dimensions,
            "exact_uuid_sequence_per_phase_and_device": True,
            "fingerprint": "sum_sha256_uuid_bytes_per_phase_and_device",
            "initial_watermarks": initial, "final_watermarks": final, "records": count,
            "timestamp_skew_within_contract": dict(timestamp_skew),
            "payload_bytes": {"min": min(sizes), "max": max(sizes),
                              "mean": sum(size * n for size, n in sizes.items()) / count},
            "read_and_verify_seconds": scan_seconds, "wall_seconds": monotonic() - wall_start,
            "cpu_seconds": process_time() - cpu_start, "records_per_second": count / scan_seconds}


def parse_probe_log(contents: str) -> list[dict]:
    found = []
    for line in contents.splitlines():
        # Compose prefixes lines with a service name. Ignore Docker's own diagnostics.
        i = line.find("{")
        if i >= 0:
            try:
                entry = json.loads(line[i:])
            except json.JSONDecodeError:
                continue
            if isinstance(entry, dict) and "kind" in entry:
                found.append(entry)
    return found


def monitor(stack: Stack, profile: str, timeout: int) -> None:
    start = last_progress = monotonic()
    last_generated = -1
    samples: list[dict] = []
    try:
        while monotonic() - start < timeout:
            details = stack.container_details()
            simulator = next(row for row in details if row["service"] == "simulator")
            if simulator["oom_killed"] or any(row["oom_killed"] for row in details):
                raise ValueError("OOM in the producer-only project")
            if simulator["status"] == "exited":
                if simulator["exit_code"]:
                    raise ValueError(f"simulator exited {simulator['exit_code']}")
                return
            if any(row["status"] != "running" for row in details):
                raise ValueError("unexpected container state during generation")
            contents = stack.compose("logs", "--no-color", "--tail", "6", "simulator", timeout=7).stdout
            logs = parse_probe_log(contents)
            counts = [sum(row["generated"].values()) for row in logs if row["kind"] in {"progress", "draining"}]
            if counts and max(counts) > last_generated:
                last_generated, last_progress = max(counts), monotonic()
            if monotonic() - last_progress > 18 and profile != "A1":
                raise TimeoutError("no simulator generation progress in 18 seconds")
            current = resource_rows(stack, "producer_capacity")
            for row in current:
                append(stack.directory / "resources.jsonl", row)
            samples.extend(current)
            if disk_available(stack.directory) < 3 * GIB or (profile == "B" and stack.disk_bytes() < 3 * GIB):
                raise ValueError("free disk fell below 3 GiB")
            if any(row["memory_bytes"] >= .98 * row["memory_limit_bytes"] for row in current
                   if row.get("memory_bytes") is not None and row.get("memory_limit_bytes")):
                raise ValueError("container memory reached 98% of its limit")
            sleep(1 if profile == "A1" else 3)
        raise TimeoutError("producer experiment exceeded its wall-clock budget")
    finally:
        atomic(stack.directory / "resources-summary.json", summarize_resources(samples))


def preflight(stack: Stack, planned: dict | None) -> dict:
    stack.verify_unused()
    labels = docker("ps", "--format", '{{.Label "com.docker.compose.project"}}').splitlines()
    if any(label.startswith("sf-bench-") for label in labels):
        raise ValueError("a foreign Smart Factory benchmark project is running")
    checks = budget(stack.args, stack.directory)
    errors = list(checks["errors"])
    if max(checks["docker"]["other_cpu_percent_samples"]) >= 25:
        errors.append("competing Docker CPU reached 25% of one core")
    if checks["host"]["artifact_disk_free_bytes"] < 3 * GIB:
        errors.append("less than 3 GiB free on the host")
    if checks["docker"]["architecture"] not in {"aarch64", "arm64"} or checks["host"]["architecture"] != "arm64":
        errors.append("native Linux ARM64 containers on an ARM64 host are required")
    if planned is not None:
        checks["input_budget"] = planned
        vm_free = docker_disk_probe()
        checks["docker"]["data_disk_free_bytes_at_probe"] = vm_free
        if min(checks["host"]["artifact_disk_free_bytes"], vm_free) < planned["docker_disk_bytes_with_reserve"]:
            errors.append("insufficient free disk for the input journal and reserve")
        if planned["max_partition_bytes"] >= planned["retention_bytes_per_partition"]:
            errors.append("input retention.bytes is insufficient")
        if planned["required_retention_seconds"] * 1000 >= planned["retention_ms"]:
            errors.append("input retention.ms is insufficient")
    checks["errors"] = errors
    checks["owned_project_unused"] = True
    atomic(stack.directory / "preflight.json", checks)
    if errors:
        raise ValueError(". ".join(errors))
    return checks


def attempt(root: Path, label: str, profile: str, rate: int, warmup: int, measurement: int,
            diagnostics: bool, count: int) -> dict:
    run_id = uuid4()
    directory = root / str(run_id)
    directory.mkdir()
    args = arguments(["--run-id", str(run_id), "--target-events-per-second", str(rate),
                      "--warmup", str(warmup), "--measurement", str(measurement)])
    args.limits = {name: args.limits[name] for name in ("simulator", "kafka") if name == "simulator" or profile == "B"}
    stack = Stack(args, directory)
    manifest = {"label": label, "profile": profile, "target_rate": rate, "warmup_seconds": warmup,
                "measurement_seconds": measurement, "run_id": str(run_id), "project": stack.project,
                "source_sha256": {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest() for name in SOURCE_FILES},
                "diagnostics": diagnostics, "status": "incomplete", "started_at": utc(), "cleanup": None,
                "producer": None, "reconciliation": None, "reason": None}
    atomic(directory / "manifest.json", manifest)
    owned = False
    try:
        second_scan = profile == "B" and diagnostics and "confirm" in label
        planned = input_budget(rate, warmup, measurement, second_scan=second_scan) if profile == "B" else None
        preflight(stack, planned)
        stack.configure()
        overlay = json.loads(stack.overlay.read_text())
        sim = overlay["services"]["simulator"]
        sim["entrypoint"] = ["python3", "-m", "benchmarks.capacity_probe"]
        sim["environment"].update(CAPACITY_PROFILE=profile, CAPACITY_DIAGNOSTICS=str(int(diagnostics)),
                                  CAPACITY_COUNT=str(count), PYTHONDONTWRITEBYTECODE="1")
        overlay["services"]["kafka-init"]["entrypoint"] = ["python3", "-m", "benchmarks.capacity_probe", "--init-kafka"]
        atomic(stack.overlay, overlay)
        stack.compose("config", "--quiet")
        owned = True
        if profile == "B":
            stack.capture("kafka-start.log", "up", "-d", "--no-build", "--wait", "--wait-timeout", "90", "kafka",
                          timeout=100)
            if stack.disk_bytes() < planned["docker_disk_bytes_with_reserve"]:
                raise ValueError("Kafka data volume has insufficient disk")
            stack.capture("kafka-init.log", "run", "--rm", "--no-deps", "-T", "kafka-init", timeout=55)
            reader = consumer(stack.bootstrap)
            try:
                initial = watermarks(reader, MAIN_TOPIC, monotonic() + 10)
            finally:
                reader.close()
            if initial != dict.fromkeys(range(6), (0, 0)):
                raise ValueError("input topic is not empty or does not have six partitions")
        stack.capture("simulator-start.log", "up", "-d", "--no-build", "--no-deps", "simulator")
        monitor(stack, profile, warmup + measurement + 35)
        contents = stack.capture("simulator.log", "logs", "--no-color", "simulator")
        logs = parse_probe_log(contents)
        metadata = next(row for row in logs if row["kind"] == "capacity_started")
        producer = next(row for row in logs if row["kind"] == "capacity_finished")
        manifest.update(runtime=metadata, producer=producer)
        if metadata["platform"] != "aarch64" or metadata["python"] != "3.11.18" or not producer["valid"]:
            raise ValueError("probe runtime or terminal counts are invalid")
        if profile == "B":
            manifest["reconciliation"] = reconcile_input(stack.bootstrap, run_id, initial, producer)
            if not manifest["reconciliation"]["passed"]:
                raise ValueError("Kafka reconciliation mismatch")
            if second_scan:
                manifest["offset_only_read"] = measure_offset_read(
                    stack.bootstrap, initial, manifest["reconciliation"]["final_watermarks"])
        manifest["status"] = "completed"
    except (ValueError, TypeError, KeyError, RuntimeError, OSError, TimeoutError, TimeoutExpired,
            KafkaException, StopIteration) as error:
        manifest["reason"] = stack.scrub(f"{type(error).__name__}: {error}")
    finally:
        if owned:
            try:
                manifest["containers"] = stack.container_details()
                manifest["images"] = stack.images(manifest["containers"])
                if manifest["status"] != "completed":
                    contents = stack.capture("failed-project.log", "logs", "--no-color", timeout=25)
                    for row in parse_probe_log(contents):
                        if row["kind"] == "capacity_finished":
                            manifest["producer"] = row
            except (ValueError, OSError, RuntimeError, TimeoutExpired) as error:
                manifest["export_error"] = stack.scrub(str(error))
            finally:
                try:
                    stack.capture("teardown.log", "down", "--volumes", "--remove-orphans", timeout=100)
                    manifest["remaining_resources"] = stack.inventory()
                    manifest["cleanup"] = "removed" if not any(manifest["remaining_resources"].values()) else "pending"
                except (ValueError, OSError, RuntimeError, TimeoutExpired) as error:
                    manifest["cleanup"] = "pending"
                    manifest["cleanup_error"] = stack.scrub(str(error))
        manifest["ended_at"] = utc()
        atomic(directory / "manifest.json", manifest)
    print(json.dumps({key: manifest[key] for key in ("label", "profile", "target_rate", "status", "reason",
                                                     "run_id", "cleanup")}), flush=True)
    return manifest


def run_series(root: Path, suite: str, from_rate: int | None = None) -> int:
    plan = json.loads((root / "experiment-plan.json").read_text())
    screen = plan["screening"]
    confirm = plan["confirmation"]
    if tuple(screen["rates"]) != SUPPORTED_RATES:
        raise ValueError("unexpected screening ladder")
    if suite == "generation":
        for label, diag in (("A1-off-1", False), ("A1-on", True), ("A1-off-2", False)):
            result = attempt(root, label, "A1", 10_000, 10, 30, diag, plan["a1_records_per_attempt"])
            if result["status"] != "completed" or result["cleanup"] != "removed":
                return 1
    if suite in ("A2", "B"):
        stop_ladder = False
        for rate in (value for value in screen["rates"] if from_rate is None or value >= from_rate):
            if stop_ladder:
                append(root / "not-run.jsonl", {"profile": suite, "rate": rate, "status": "not_run",
                                                 "reason": "earlier ladder attempt failed safety or correctness"})
                continue
            result = attempt(root, f"{suite}-{rate}-screen", suite, rate, screen["warmup_seconds"],
                             screen["measurement_seconds"], True, 0)
            stop_ladder = result["status"] != "completed" or result["cleanup"] != "removed"
        return int(stop_ladder)
    if suite == "confirm":
        results = sorted((json.loads(path.read_text()) for path in root.glob("*/manifest.json")),
                         key=lambda run: run["started_at"])
        qualified = {entry["target_rate"]: entry for entry in results if entry["profile"] == "B"
                     and entry["label"].endswith("-screen") and entry["status"] == "completed"}
        if 1000 not in qualified:
            raise ValueError("1000-event/s confirmation requires a successful screening run")
        higher = sorted(rate for rate in qualified if rate > 1000)
        edge = next((rate for rate in higher if qualified[rate]["producer"]["phases"]["measurement"][
            "ack_rate_after_flush"] < .99 * rate), max(higher, default=1000))
        atomic(root / "confirmation-rates.json", {"edge": edge, "selected_from_completed_rates": sorted(qualified)})
        cases = [("B-1000-confirm-off", "B", 1000, False), ("B-1000-confirm-on", "B", 1000, True)]
        if edge > 1000:
            cases.extend([("A2-edge-confirm-on", "A2", edge, True), ("B-edge-confirm-on", "B", edge, True)])
        for label, profile, rate, diagnostics in cases:
            result = attempt(root, label, profile, rate, confirm["warmup_seconds"], confirm["measurement_seconds"],
                             diagnostics, 0)
            if result["status"] != "completed" or result["cleanup"] != "removed":
                return 1
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--from-rate", type=int, choices=SUPPORTED_RATES,
                        help="restart a screening ladder from the specified target in new projects")
    parser.add_argument("suite", choices=("generation", "A2", "B", "confirm"))
    args = parser.parse_args()
    if args.from_rate is not None and args.suite not in {"A2", "B"}:
        parser.error("--from-rate applies only to screening suites A2 and B")
    def halt(_signum: int, _frame: object) -> None:
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, halt)
    return run_series(args.output.resolve(), args.suite, args.from_rate)


if __name__ == "__main__":
    raise SystemExit(main())

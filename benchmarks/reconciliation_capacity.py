"""Run the isolated, real Kafka/PostgreSQL reconciliation ladder from a frozen plan."""

import argparse
from contextlib import contextmanager
from datetime import datetime, UTC, timedelta
from importlib.metadata import version
import json
from multiprocessing import get_context
from pathlib import Path
import platform
import resource
import signal
from subprocess import TimeoutExpired
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, process_time
from traceback import format_exc
from typing import Iterator
from uuid import uuid4

from benchmarks.metrics import resource_rows, summarize_resources
from benchmarks.model import ROOT, Schedule, arguments, controls, distribution
from benchmarks.reconcile import initialize_sql, reconcile, snapshot
from benchmarks.reconciliation_dataset import Reference, Scenario, generate_spool, load_postgres, make_controls
from benchmarks.reconciliation_kafka import actual_topics, offsets, publish_dlq, publish_input, verify_fences
from benchmarks.run import estimate
from benchmarks.stack import Stack, append, atomic, budget, disk_available, docker, host_available_memory, utc
from benchmarks.storage import GIB, MIB, disk_errors
from benchmarks.topics import DLQ
from producer.kafka_output import MAIN_TOPIC

EVIDENCE = ROOT / ".venv/stage9-evidence/9c3a"
KAFKA_IMAGE = "apache/kafka@sha256:05b4616e0702ef2729327705d54ad6b50ea70b271c4b730fabd2320789fb7b02"
SERVICES = {"kafka", "postgres", "kafka-init", "database-init"}
COUNTERS = {"flink_received_total", "flink_accepted_total", "flink_duplicate_total", "flink_invalid_total",
            "flink_too_late_total"}


def args_for(run_id, plan: dict) -> argparse.Namespace:
    args = arguments(["--target-events-per-second", "10000", "--devices", str(plan["devices"]),
                      "--warmup", "60", "--measurement", "180", "--drain-timeout", "115",
                      "--seed", str(plan["seed"]), "--anomaly-probability", str(plan["anomaly_probability"]),
                      "--metrics-interval", "4", "--probe-period", "16", "--run-id", str(run_id),
                      "--retention-bytes", str(plan["input_retention_bytes_per_partition"]),
                      "--dlq-retention-bytes", str(plan["dlq_retention_bytes_per_partition"]),
                      "--reconciliation-timeout", str(plan["deadline_seconds"])])
    args.limits = {name: tuple(limits) for name, limits in plan["limits"].items()}
    return args


def vm_state(raw: str) -> dict:
    lines = raw.splitlines()
    fields = {line.split(":")[0]: line.split(":")[1].strip() for line in lines[2:] if ":" in line}
    return {"disk_free_bytes": int(lines[1].split()[3]) * 1024,
            "memory_available_bytes": int(fields["MemAvailable"].split()[0]) * 1024,
            "memory_total_bytes": int(fields["MemTotal"].split()[0]) * 1024,
            "load_average": [float(x) for x in lines[-1].split()[:3]]}


def preflight(stack: Stack, plan: dict, directory: Path) -> dict:
    stack.verify_unused()
    limits = estimate(stack)
    # Reserve the full-pipeline budget and a separate diagnostic spool on the host.
    spool = 2 * GIB
    limits["disk_budget_bytes"] += spool
    limits["diagnostic_spool_reserve_bytes"] = spool
    limits["diagnostic_exposure_seconds"] = plan["diagnostic_max_exposure_seconds"]
    atomic(directory / "storage-budget.json", limits)
    env = budget(stack.args, directory)
    raw = docker("run", "--rm", "--pull=never", "--network", "none", "--memory", "128m", "--cpus", ".25",
                 "--label", "smart-factory.benchmark.disk-probe=9c3a", "--entrypoint", "sh", KAFKA_IMAGE,
                 "-c", "df -Pk /; cat /proc/meminfo; cat /proc/loadavg", timeout=20)
    vm = vm_state(raw)
    env["docker_vm"] = vm
    env["errors"].extend(limits["errors"] + disk_errors(limits, env["host"]["artifact_disk_free_bytes"],
                                                       vm["disk_free_bytes"]))
    if env["docker"]["architecture"] not in ("arm64", "aarch64") or platform.machine() not in ("arm64", "aarch64"):
        env["errors"].append("native ARM64 runtime is required")
    if vm["memory_available_bytes"] < env["requested_limits"]["memory_bytes"] + 512 * MIB:
        env["errors"].append("insufficient available Docker VM memory")
    memory = env["host"]["available_memory_estimate_bytes"]
    if memory is None or memory < limits["host_reconciliation_memory_bytes"]["working_set_estimate"] + 512 * MIB:
        env["errors"].append("insufficient estimated host memory for reconciliation")
    if any(value >= 25 for value in env["docker"]["other_cpu_percent_samples"]):
        env["errors"].append("background Docker CPU is at or above 25% of one CPU")
    env["project"] = stack.project
    env["owned_resources_before_start"] = {"containers": [], "volumes": [], "networks": []}
    atomic(directory / "preflight.json", env)
    if env["errors"]:
        raise RuntimeError("; ".join(env["errors"]))
    return limits


def initialize(stack: Stack, directory: Path) -> dict:
    subnets = stack.configure()
    overlay = json.loads(stack.overlay.read_text())
    overlay["services"]["database-init"]["volumes"] = [
        "./database:/opt/factory/database:ro", "./contracts:/opt/factory/contracts:ro",
        "./producer:/opt/factory/producer:ro",
    ]
    overlay["services"]["kafka-init"]["volumes"].append("./producer:/app/producer:ro")
    atomic(stack.overlay, overlay)
    stack.capture("compose-start.log", "up", "-d", "--no-build", "--pull", "never", "--wait",
                  "--wait-timeout", "80", "kafka", "postgres", timeout=90)
    for service in ("database-init", "kafka-init"):
        stack.capture(service + ".log", "run", "--rm", "--no-deps", "--pull", "never",
                      "-T", service, timeout=60)
    inventory = stack.inventory()
    details = inventory["containers"]
    for row in details:
        if [row["cpu_limit"], row["memory_limit_bytes"] / MIB] != list(stack.args.limits[row["service"]]):
            raise ValueError(f"Incorrect resource limits for {row['service']}")
    images = stack.images(details)
    if len(images) != 2 or any(not item["native"] or item["os"] != "linux" for item in images.values()):
        raise ValueError("Both runtime images must be native Linux ARM64")
    kafka_version = stack.capture("kafka-version.log", "exec", "-T", "kafka",
                                  "/opt/kafka/bin/kafka-topics.sh", "--version")
    postgres_version = stack.sql("SHOW server_version")
    if not kafka_version.startswith("3.9.2") or not postgres_version.startswith("16.16"):
        raise ValueError("Unexpected Kafka or PostgreSQL version")
    env = {"inventory": inventory, "images": images, "subnets": subnets, "kafka_version": kafka_version,
           "postgres_version": postgres_version, "python": platform.python_version(),
           "libraries": {name: version(name) for name in ("confluent-kafka", "psycopg", "httpx")}}
    atomic(directory / "runtime.json", env)
    return initialize_sql(stack)


def sql_profile(stack: Stack) -> dict:
    return json.loads(stack.sql("""
      SELECT jsonb_build_object(
        'latest', (SELECT count(*) FROM equipment_latest),
        'anomalies', (SELECT count(*) FROM anomalies),
        'tumbling_10s', (SELECT count(*) FROM window_aggregates WHERE window_kind='tumbling_10s'),
        'sliding_60s_10s', (SELECT count(*) FROM window_aggregates WHERE window_kind='sliding_60s_10s'),
        'window_conflicts', (SELECT count(*) FROM window_result_conflicts))
    """))


def reconcile_worker(stack: Stack, schedule: Schedule, fences: dict, fixture: dict, control_acks: list[dict],
                     path: Path) -> None:
    trace: dict = {}
    payload: dict = {"status": "incomplete", "reconciliation": None, "trace": trace}
    start, cpu = monotonic(), process_time()
    try:
        phases = {name: {"generated_total": fixture["main_by_cohort"].get(name, 0),
                         "acknowledged_total": fixture["main_by_cohort"].get(name, 0)}
                  for name in ("warmup", "measurement")}
        actual = reconcile(stack, schedule, dict.fromkeys(fences["main_end"], 0), fences["main_end"],
                           fences["final_end"], {"phases": phases}, control_acks, {}, {}, trace=trace)
        bad = {name: value for name, value in actual["mismatches"].items() if value and name not in COUNTERS}
        payload.update(reconciliation=actual, data_mismatches=bad,
                       status="data_mismatch" if bad else "passed_data_checks")
    except Exception as error:
        payload.update(error=str(error), error_type=type(error).__name__, traceback=format_exc())
    finally:
        usage = resource.getrusage(resource.RUSAGE_SELF)
        payload.update(wall_seconds=monotonic() - start, cpu_seconds=process_time() - cpu,
                       peak_rss_bytes=usage.ru_maxrss * (1 if platform.system() == "Darwin" else 1024))
        payload["deadline_status"] = ("exceeded" if payload.get("error_type") == "TimeoutError"
                                      or payload["wall_seconds"] > stack.args.reconciliation_timeout
                                      else "within_deadline" if payload["reconciliation"] is not None
                                      else "incomplete")
        atomic(path, payload)


class Attempt:
    def __init__(self, spec: Scenario, plan: dict) -> None:
        self.spec = spec
        self.plan = plan
        self.run_id = uuid4()
        self.path = EVIDENCE / "attempts" / f"{spec.name}-{self.run_id}"
        self.path.mkdir(parents=True)
        self.stack = Stack(args_for(self.run_id, plan), self.path)
        self.time = monotonic()
        self.finished = Event()
        self.hazard: str | None = None
        self.phase_name = "preflight"
        self.claimed = False
        self.temps_peak = 0
        self.data: dict = {"scenario": spec.name, "run_id": str(self.run_id), "started_at": utc(),
                           "specification": vars(spec), "status": "incomplete", "phases": {}, "passes": []}

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        self.phase_name = name
        self.data["active_phase"] = name
        since = monotonic()
        print(json.dumps({"scenario": self.spec.name, "run_id": str(self.run_id), "phase": name}), flush=True)
        atomic(self.path / "attempt.json", self.data)
        success = False
        try:
            yield
            success = True
        finally:
            self.data["phases"][name] = {"wall_seconds": monotonic() - since, "completed": success}
            atomic(self.path / "attempt.json", self.data)

    def guard(self) -> None:
        if self.hazard:
            raise RuntimeError(self.hazard)
        if monotonic() - self.time > self.plan["diagnostic_max_exposure_seconds"] - 120:
            raise TimeoutError("diagnostic exposure budget reached")
        if disk_available(self.path) < 3 * GIB:
            raise RuntimeError("host disk reserve breached")

    def monitor(self) -> None:
        pressure, failures = 0, 0
        while not self.finished.is_set():
            try:
                phase = self.phase_name
                rows = resource_rows(self.stack, phase)
                for row in rows:
                    append(self.path / "resources.jsonl", row)
                if len(rows) != 2 or any(row["oom_killed"] or row["status"] != "running" for row in rows):
                    self.hazard = "Kafka/PostgreSQL stopped, disappeared or was OOM-killed"
                    return
                near_limit = any(row["memory_bytes"] is not None and row["memory_limit_bytes"] and
                                 row["memory_bytes"] >= .98 * row["memory_limit_bytes"] for row in rows)
                pressure = pressure + 1 if near_limit else 0
                vm = vm_state(self.stack.compose("exec", "-T", "kafka", "sh", "-c",
                             "df -Pk /var/lib/kafka/data; cat /proc/meminfo; cat /proc/loadavg", timeout=8).stdout)
                host_memory = host_available_memory()
                append(self.path / "environment-samples.jsonl", {"phase": phase, "observed_at": utc(),
                       "docker_vm": vm, "host_available_memory_estimate_bytes": host_memory,
                       "host_disk_free_bytes": disk_available(self.path)})
                if pressure >= 3 or vm["memory_available_bytes"] < 512 * MIB or (
                        host_memory is not None and host_memory < 512 * MIB):
                    self.hazard = "sustained container pressure or host/VM memory reserve breached"
                    return
                if vm["disk_free_bytes"] < 3 * GIB:
                    self.hazard = "Docker VM disk reserve breached"
                    return
                failures = 0
            except (RuntimeError, ValueError, TimeoutError, TimeoutExpired, OSError) as exc:
                append(self.path / "monitor-errors.jsonl", {"observed_at": utc(), "error": str(exc)})
                failures += 1
                if failures >= 3:
                    self.hazard = "lost Docker monitoring"
                    return
            self.finished.wait(4)

    def scan(self, i: int, schedule: Schedule, fences: dict, fixture: dict, control_acks: list[dict],
             expected: dict) -> bool:
        report = self.path / f"reconciliation-{i}.json"
        before = offsets(self.stack)
        atomic(self.path / f"offsets-before-{i}.json", before)
        verify_fences(before, expected)
        worker = get_context("spawn").Process(target=reconcile_worker,
                   args=(self.stack, schedule, fences, fixture, control_acks, report))
        worker.start()
        time_limit = monotonic() + self.stack.args.reconciliation_timeout + 5
        try:
            while worker.is_alive():
                self.guard()
                if monotonic() >= time_limit:
                    raise TimeoutError("reconciliation worker exceeded deadline and shutdown grace")
                worker.join(.2)
        finally:
            if worker.is_alive():
                worker.kill()
                worker.join(3)
        if not report.exists():
            raise RuntimeError(f"reconciliation worker exited {worker.exitcode} without a result")
        result = json.loads(report.read_text())
        after = offsets(self.stack)
        atomic(self.path / f"offsets-after-{i}.json", after)
        verify_fences(after, expected)
        actual = result["reconciliation"]
        valid = actual is not None and result["status"] == "passed_data_checks"
        if actual is not None:
            measured = actual["dlq"]
            unique = sum(fixture["rejected_by_cohort"].values())
            valid &= (measured["records"], measured["unique_coordinates"], measured["replayed_coordinate_records"],
                      measured["reasons"].get("too_late", 0), sum(actual["control_records"].values())) == (
                          unique * self.spec.dlq_passes, unique, unique * (self.spec.dlq_passes - 1),
                          unique, len(control_acks))
        valid &= result["deadline_status"] == "within_deadline"
        self.data["passes"].append({"index": i, "artifact": report.name, "valid": valid,
                                    "cache": "first_after_writes" if i == 1 else "repeat_same_dataset",
                                    **{k: result[k] for k in ("status", "wall_seconds", "cpu_seconds",
                                                              "peak_rss_bytes", "deadline_status")}})
        return valid

    def execute(self) -> bool:
        stack, path = self.stack, self.path
        sampler = None
        try:
            with self.phase("preflight"):
                storage = preflight(stack, self.plan, path)
            with self.phase("initialize"):
                self.claimed = True
                self.data["sql_initial"] = initialize(stack, path)
                topic_config = actual_topics(stack)
                for row in topic_config.values():
                    if int(row["config"]["retention.ms"]) <= self.plan["diagnostic_max_exposure_seconds"] * 1000:
                        raise ValueError("Actual Kafka time retention cannot cover diagnostic exposure")
                atomic(path / "topic-config.json", topic_config)
                empty = offsets(stack)
                atomic(path / "offsets-empty.json", empty)
                if any(bounds != (0, 0) for topic in empty.values() for bounds in topic.values()):
                    raise ValueError("Kafka fixture topics were not empty")
                sampler = Thread(target=self.monitor, daemon=True)
                sampler.start()
            prep = monotonic()
            start = datetime.fromtimestamp((int(datetime.now(UTC).timestamp()) - 420) // 10 * 10, UTC)
            schedule = Schedule(start, 60, 180)
            fixture_dir = EVIDENCE / "dataset-manifests"
            with TemporaryDirectory(prefix="spool-", dir=path) as work:
                directory = Path(work)
                with self.phase("generate"):
                    with (directory / "anomalies.csv").open("w", newline="") as stream:
                        model = Reference(stream, controls(stack.args.devices)[3])
                        fixture = generate_spool(stack, self.spec, schedule, directory, model, self.guard)
                        control_events = make_controls(stack, schedule)
                        for _, event in control_events:
                            model.add(event)
                    if fixture["max_main_key_and_payload_bytes"] > storage["payload_and_key_bytes_estimate"]:
                        raise ValueError("observed payload exceeds conservative input budget")
                with self.phase("publish_input"):
                    fences, control_acks = publish_input(stack, directory, model, control_events, self.guard)
                    if fences["main_end"] != fixture["main_by_partition"]:
                        raise ValueError("Kafka input ACKs differ from generated partition counts")
                    atomic(path / "control-acks.json", control_acks)
                    atomic(path / "input-fences.json", fences)
                with self.phase("publish_dlq"):
                    dlq = publish_dlq(stack, self.spec, fences["main_end"], self.guard, self.time + 960)
                    if dlq["max_envelope_bytes"] and dlq["max_envelope_bytes"] > storage["dlq_envelope_bytes_estimate"]:
                        raise ValueError("observed DLQ envelope exceeds conservative budget")
                    expected = {MAIN_TOPIC: fences["final_end"], DLQ: dlq["end"]}
                    post_publish = offsets(stack)
                    atomic(path / "offsets-published.json", post_publish)
                    verify_fences(post_publish, expected)
                with self.phase("load_postgres"):
                    model.write_results(directory)
                    self.temps_peak = sum(item.stat().st_size for item in directory.iterdir())
                    load_postgres(stack, directory)
                    sql = sql_profile(stack)
                    if any(sql[name] != model.rows[name] for name in sql):
                        raise ValueError("migrated PostgreSQL fixture differs from independent model counts")
                    atomic(path / "sql-profile.json", {"prepared_table_rows": sql, "snapshot": snapshot(stack)})
                    del model
                fixture.update({"run_id": str(self.run_id), "schedule": {"start": start.isoformat(),
                                "measurement": schedule.measurement.isoformat(), "end": schedule.end.isoformat()},
                                "fences": fences, "dlq": dlq, "controls": len(control_acks), "sql": sql,
                                "seed": stack.args.seed, "scenario": vars(self.spec),
                                "status": "fixture_published_and_sql_loaded"})
                atomic(fixture_dir / (path.name + ".json"), fixture)
            self.data["preparation_wall_seconds"] = monotonic() - prep
            self.data["fixture"] = fixture
            for i in range(1, self.spec.confirming_scans + 1):
                with self.phase(f"reconciliation_{i}"):
                    if not self.scan(i, schedule, fences, fixture, control_acks, expected):
                        raise ValueError(f"data reconciliation pass {i} did not qualify")
            self.guard()
            self.data["status"] = "passed"
        except (Exception, KeyboardInterrupt) as exc:
            self.data["error"] = stack.scrub(str(exc))
            self.data["error_type"] = type(exc).__name__
            self.data["failed_phase"] = self.phase_name
            (path / "error.log").write_text(stack.scrub(format_exc()))
        finally:
            self.finished.set()
            if sampler is not None:
                sampler.join(30)
            self.finish()
        return self.data["status"] == "passed" and self.data["cleanup"] == "completed"

    def finish(self) -> None:
        self.data.update(ended_at=utc(), temporary_disk_peak_bytes=self.temps_peak if self.temps_peak else None,
                         monitor_hazard=self.hazard, cleanup="not_started")
        try:
            if self.claimed:
                with self.phase("export"):
                    self.data["inventory_before_cleanup"] = self.stack.inventory()
                    details = self.data["inventory_before_cleanup"]["containers"]
                    for service, directory in (("kafka", "/var/lib/kafka/data"),
                                               ("postgres", "/var/lib/postgresql/data")):
                        if any(row["service"] == service and row["status"] == "running" for row in details):
                            usage = self.stack.compose("exec", "-T", service, "du", "-sk", directory).stdout
                            self.data[service + "_disk_bytes"] = int(usage.split()[0]) * 1024
                    self.stack.capture("services.log", "logs", "--no-color", "--tail", "300", "kafka", "postgres")
        except Exception as exc:
            self.data["export_error"] = self.stack.scrub(str(exc))
        try:
            if self.claimed:
                with self.phase("cleanup"):
                    owned = self.stack.inventory()
                    if (any(row["service"] not in SERVICES for row in owned["containers"])
                            or any(not name.startswith(self.stack.project + "_")
                                   for name in owned["volumes"] + owned["networks"])):
                        raise ValueError("Unexpected Compose ownership; cleanup withheld")
                    self.stack.capture("cleanup.log", "down", "--volumes", "--timeout", "8", timeout=75)
                    inventory = self.stack.inventory()
                    self.data["inventory_after_cleanup"] = inventory
                    if any(inventory.values()):
                        raise RuntimeError("Owned Docker resources remain after cleanup")
            self.data["cleanup"] = "completed"
        except Exception as exc:
            self.data["cleanup_error"] = self.stack.scrub(str(exc))
            self.data["cleanup"] = "incomplete"
        self.data["total_attempt_wall_seconds"] = monotonic() - self.time
        if (self.path / "resources.jsonl").exists():
            rows = [json.loads(line) for line in (self.path / "resources.jsonl").read_text().splitlines()]
            self.data["docker_resources"] = summarize_resources(rows)
        atomic(self.path / "attempt.json", self.data)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-scenario", default="smoke", choices=("smoke", "A", "B", "C", "D", "E"))
    parser.add_argument("--through-scenario", default="E", choices=("smoke", "A", "B", "C", "D", "E"))
    ns = parser.parse_args()
    plan = json.loads((EVIDENCE / "experiment-plan.json").read_text())
    parts = [Scenario(**row) for row in plan["scenarios"]]
    names = [s.name for s in parts]
    start, end = names.index(ns.from_scenario), names.index(ns.through_scenario)
    if end < start:
        parser.error("end precedes start")
    previous = {row["scenario"] for path in (EVIDENCE / "attempts").glob("*/attempt.json")
                if (row := json.loads(path.read_text()))["status"] == "passed" and row["cleanup"] == "completed"}
    if not set(names[:start]) <= previous:
        parser.error("Earlier ladder rungs require successful completion and cleanup")

    def stop(_signum: int, _frame: object) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    for spec in parts[start:end + 1]:
        if not Attempt(spec, plan).execute():
            return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

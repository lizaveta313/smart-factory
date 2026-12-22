"""Recovery probes and artifacts for isolated Docker tests."""

from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import subprocess
from typing import Any
from uuid import uuid4

from processor.config import snapshot_path
from processor.control import FlinkRest
from scripts.kafka_check import Compose, coordinates
from tests.integration.flink_support import TOPIC, event, isolated_stack, poll, report

TRACE = re.compile(r"stage5b-([a-z]+)(?::\d+)?>(\s*\{.*\})$")
ALIGNED = -5123
MANUAL_INTERVAL = "600000"
Record = tuple[int, bytes, bytes]


class Recovery:
    def __init__(self, stack: Compose, directory: Path, *, stage: str = "stage5c") -> None:
        self.stack = stack
        self.directory = directory
        self.jobs: list[str] = []
        self.evidence: dict[str, Any] = {"project": stack.project}
        self.stage = stage
        configured_group = stack.settings.get("FLINK_KAFKA_GROUP_ID", "")
        self.group = configured_group if configured_group.startswith(f"{stage}-test-") else f"{stage}-test-{uuid4().hex}"
        self.connect()

    def connect(self) -> None:
        self.api = FlinkRest("http://" + self.stack.run("port", "jobmanager", "8081").stdout.strip())

    def cli(self, *args: str, check: bool = True) -> dict:
        result = self.stack.run("exec", "-T", "-e", f"FLINK_KAFKA_GROUP_ID={self.group}",
                                "jobmanager", "python", "-m", "processor.submit",
                                *args, timeout=150, check=check)
        if not check:
            return {"code": result.returncode, "stdout": result.stdout, "stderr": result.stderr}
        return json.loads(result.stdout.splitlines()[-1])

    def start(self, parallelism: int = 2, snapshot: str | None = None, trace: bool = True) -> str:
        action = ("fresh",) if snapshot is None else ("restore", snapshot)
        args = []
        if trace:
            args.append("--trace-results")
        elif self.stage == "stage5c":
            args.append("--technical-sinks")
        response = self.cli(*action, "--parallelism", str(parallelism), *args)
        job_id = response["job_id"]
        self.jobs.append(job_id)
        assert response["state"] == "RUNNING"
        return job_id

    def trace(self, channel: str, prior: Counter[tuple[str, str]] | None = None) -> list[dict]:
        previous = prior.copy() if prior is not None else Counter()
        new = []
        counts, rows = self.traces()
        assert previous <= counts, "Attempt boundary disappeared from the TaskManager logs"
        for key, row in rows:
            if previous[key]:
                previous[key] -= 1
            elif key[0] == channel:
                new.append(row)
        return new

    def traces(self) -> tuple[Counter[tuple[str, str]], list[tuple[tuple[str, str], dict]]]:
        logs = self.stack.run("logs", "--no-color", "taskmanager").stdout
        rows = [((match[1], match[2]), json.loads(match[2])) for line in logs.splitlines()
                if (match := TRACE.search(line))]
        return Counter(key for key, _ in rows), rows

    def outcomes(self, acks: list[dict], prior: Counter[tuple[str, str]] | None = None) -> list[dict]:
        expected = [coordinates(row) for row in acks]
        values = poll(lambda: self.trace("outcome", prior),
                      lambda rows: set(expected) <= {coordinates(row) for row in rows}, "source coordinates")
        counts = Counter(coordinates(row) for row in values)
        assert all(counts[coord] == 1 for coord in expected)
        indexed = {coordinates(row): row for row in values}
        return [indexed[coord] for coord in expected]

    def checkpoint(self, job_id: str) -> dict:
        # A long periodic interval leaves the checkpoint cut under the test's control.
        result = self.api.operation(job_id, "checkpoints", "checkpoints", {"checkpointType": "FULL"})
        stats = self.api.checkpoints(job_id)["latest"]["completed"]
        assert stats["id"] == result["checkpointId"] and stats["state_size"] > 0
        return stats

    def vertex(self, job_id: str, name: str = "process-telemetry") -> dict:
        vertex, = [v for v in self.api.job(job_id)["vertices"] if name in v["name"]]
        return vertex

    def attempts(self, job_id: str) -> list[dict]:
        vertex = self.vertex(job_id)["id"]
        return self.api.request(f"jobs/{job_id}/vertices/{vertex}")["subtasks"]

    def watermarks(self, job_id: str) -> list[int | None]:
        vertex = self.vertex(job_id)
        metric = "currentInputWatermark"
        return [int(value) if (value := self.api.metrics(
            f"jobs/{job_id}/vertices/{vertex['id']}/subtasks/{index}", (metric,),
        ).get(metric)) is not None else None for index in range(vertex["parallelism"])]

    def watermark(self, job_id: str, minimum: int) -> list[int | None]:
        return poll(lambda: self.watermarks(job_id),
                    lambda rows: all(value is not None and value >= minimum for value in rows),
                    f"watermark >= {minimum}", timeout=45)

    def verify_files(self, location: str, managers: int = 1, *, state_files: bool = True) -> list[dict]:
        path = snapshot_path(location)
        root = str(path.parent if path.name == "_metadata" else path)
        command = (
            "from pathlib import Path; import json, os, sys;"
            "p=Path(sys.argv[1]); m=p/'_metadata';"
            "assert m.stat().st_size>0 and os.access(p.parent, os.W_OK | os.X_OK);"
            "print(json.dumps({str(f.relative_to(p)): f.stat().st_size for f in p.rglob('*') if f.is_file()}))"
        )
        results = []
        for options, service in [((), "jobmanager"), *((("--index", str(i)), "taskmanager")
                                                      for i in range(1, managers + 1))]:
            result = self.stack.run("exec", "-T", *options, service, "python", "-c", command, root)
            files = json.loads(result.stdout)
            assert files["_metadata"] > 0
            if state_files:
                assert any(name != "_metadata" and size > 0 for name, size in files.items()), files
            results.append(files)
        assert all(files == results[0] for files in results)
        return results

    def group_offsets(self, expected: dict[int, int]) -> dict[int, int]:
        def describe() -> dict[int, int]:
            result = self.stack.run("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                                    "--bootstrap-server", "kafka:9092", "--describe", "--group", self.group,
                                    timeout=20, check=False)
            rows = [line.split() for line in result.stdout.splitlines() if line.startswith(self.group + " ")]
            return {int(row[2]): int(row[3]) for row in rows if row[1] == TOPIC and row[3].isdigit()}

        return poll(describe, lambda positions: all(positions.get(p) == o for p, o in expected.items()),
                    f"checkpoint commits {expected}", timeout=35)

    def collect(self, label: str, job_id: str) -> None:
        status = self.api.status(job_id)
        status["plan"] = self.api.job(job_id)["plan"]
        status["exceptions"] = self.api.request(f"jobs/{job_id}/exceptions")
        vertex = self.vertex(job_id)["id"]
        for kind in ("completed", "failed"):
            item = status["checkpoints"]["latest"].get(kind)
            if item is not None:
                path = f"jobs/{job_id}/checkpoints/details/{item['id']}"
                details = self.api.request(path)
                status[kind + "_details"] = details
                if details["tasks"].get(vertex):
                    status[kind + "_keyed_subtasks"] = self.api.request(f"{path}/subtasks/{vertex}")
        self.evidence[label] = status

    def save_logs(self, label: str) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        logs = self.stack.run("logs", "--no-color", "jobmanager", "taskmanager", "kafka",
                              timeout=30, check=False)
        (self.directory / f"{label}.log").write_text(logs.stdout + logs.stderr)

    def save(self) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        for job_id in self.jobs:
            try:
                self.collect(job_id, job_id)
            except (OSError, KeyError, ValueError) as error:
                self.evidence[job_id] = {"diagnostic_error": str(error)}
        containers = self.stack.run("ps", "-aq", "jobmanager", "taskmanager", "kafka",
                                    timeout=20, check=False).stdout.split()
        if containers:
            result = subprocess.run(
                ["docker", "inspect", "--format", "[{{json .Name}},{{json .State.Status}},"
                 "{{json .State.OOMKilled}},{{json .State.ExitCode}}]", *containers],
                capture_output=True, check=False, text=True, timeout=20,
            )
            self.evidence["container_states"] = [
                {"name": name, "state": state, "oom_killed": oom, "exit_code": code}
                for name, state, oom, code in map(json.loads, result.stdout.splitlines())
            ]
        (self.directory / "recovery.json").write_text(json.dumps(self.evidence, indent=2, sort_keys=True))
        self.save_logs("compose")
        report(f"{self.stage}-artifacts", path=str(self.directory), project=self.stack.project)


@contextmanager
def recovery_stack(tmp_path: Path, **settings: str) -> Iterator[Recovery]:
    directory = Path(os.environ.get("FLINK_RECOVERY_ARTIFACT_DIR", str(tmp_path)))
    with isolated_stack("stage5c", startup_logs=directory, DEVICE_COUNT="32", **settings) as stack:
        recovery = Recovery(stack, directory / stack.project)
        try:
            yield recovery
        except Exception as error:
            recovery.evidence["test_error"] = str(error)
            raise
        finally:
            recovery.save()


def batch(delta: int, count: int = 20) -> list[Record]:
    rows = []
    for index in range(count):
        key, payload = event(index, ALIGNED + delta)
        data = json.loads(payload)
        # Each phase varies all readings and produces anomalies in the deterministic cohort.
        shift = delta % 80_000 / 100_000
        if index % 2 == 0:
            shift = -shift
        data["readings"] = {name: round(value + shift, 3) for name, value in data["readings"].items()}
        rows.append((index % 6, key, json.dumps(data).encode()))
    return rows


def tail(delta: int = 80_000, partitions: range = range(6)) -> list[Record]:
    return [(partition, *event(20 + partition, ALIGNED + delta)) for partition in partitions]

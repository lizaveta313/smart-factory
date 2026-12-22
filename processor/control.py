"""Bounded Flink 1.20 REST operations for a local session cluster."""

from collections.abc import Callable
import json
import re
import time
from typing import Any, TypeVar
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from processor.config import JOB_NAME

TERMINAL = {"FAILED", "CANCELED", "FINISHED", "SUSPENDED"}
T = TypeVar("T")


def identifier(value: str) -> str:
    if not re.fullmatch(r"[a-fA-F0-9]{32}", value):
        raise ValueError(f"Expected a 32-digit hexadecimal Flink ID, got {value!r}")
    return value.lower()


def wait_for(check: Callable[[], T | None], label: str, timeout: float) -> T:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result is not None:
            return result
        time.sleep(min(0.5, max(0, deadline - time.monotonic())))
    raise TimeoutError(f"Timed out waiting for {label}. Check Flink status before retrying.")


class FlinkRest:
    def __init__(self, base: str = "http://jobmanager:8081", timeout: float = 90) -> None:
        self.base = base
        self.timeout = timeout

    def request(self, path: str, method: str = "GET", data: dict | None = None) -> Any:
        request = Request(f"{self.base}/{path}", method=method,
                          data=json.dumps(data).encode() if data is not None else None,
                          headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=5) as response:
            payload = response.read()
        return json.loads(payload) if payload else None

    def active(self) -> list[dict]:
        return [job for job in self.request("jobs/overview")["jobs"] if job["state"] not in TERMINAL]

    def job(self, job_id: str) -> dict:
        return self.request(f"jobs/{identifier(job_id)}")

    def select(self, job_id: str | None) -> str:
        if job_id is None:
            candidates = [job for job in self.active() if job["name"] == JOB_NAME]
            if len(candidates) != 1:
                raise ValueError("Expected one active Smart Factory job. Specify a job ID.")
            job_id = candidates[0]["jid"]
        job_id = identifier(job_id)
        if self.job(job_id)["name"] != JOB_NAME:
            raise ValueError(f"Job {job_id} is outside the Smart Factory job family")
        return job_id

    def checkpoints(self, job_id: str) -> dict:
        return self.request(f"jobs/{identifier(job_id)}/checkpoints")

    def wait_state(self, job_id: str, target: str) -> dict:
        def check() -> dict | None:
            job = self.job(job_id)
            if job["state"] == target:
                if target != "RUNNING" or all(
                    v["tasks"].get("RUNNING", 0) == v["parallelism"] for v in job["vertices"]
                ):
                    return job
            if job["state"] in TERMINAL:
                raise ValueError(f"Job {job_id} reached {job['state']}: {self.request(f'jobs/{job_id}/exceptions')}")
            return None

        return wait_for(check, f"{job_id} to reach {target}", self.timeout)

    def operation(self, job_id: str, action: str, poll_at: str, body: dict) -> dict:
        if self.job(job_id)["state"] != "RUNNING":
            raise ValueError(f"{action} requires a RUNNING job")
        path = f"jobs/{identifier(job_id)}"
        result = self.request(f"{path}/{action}", "POST", body)
        trigger = identifier(result["request-id"])

        def check() -> dict | None:
            response = self.request(f"{path}/{poll_at}/{trigger}")
            status = response["status"]["id"]
            if status == "IN_PROGRESS":
                return None
            if status != "COMPLETED":
                raise ValueError(f"Unknown Flink operation status {status!r}")
            operation = response["operation"]
            failure = operation.get("failure-cause") or operation.get("failureCause")
            if failure:
                cause = failure.get("stack-trace", failure) if isinstance(failure, dict) else failure
                raise ValueError(f"{action} ({trigger}) failed: {cause}")
            return operation

        return wait_for(check, f"{action} ({trigger})", self.timeout)

    def savepoint(self, job_id: str, directory: str, *, stop: bool = False) -> str:
        if stop:
            result = self.operation(job_id, "stop", "savepoints",
                                    {"targetDirectory": directory, "drain": False, "formatType": "CANONICAL"})
        else:
            result = self.operation(job_id, "savepoints", "savepoints",
                                    {"target-directory": directory, "cancel-job": False, "formatType": "CANONICAL"})
        location = result.get("location")
        if not location:
            raise ValueError("Flink completed the savepoint request without returning a location")
        if stop:
            self.wait_state(job_id, "FINISHED")
        return location

    def cancel(self, job_id: str) -> None:
        if self.job(job_id)["state"] in TERMINAL:
            raise ValueError(f"Job {job_id} is already terminal")
        self.request(f"jobs/{identifier(job_id)}?mode=cancel", "PATCH")
        self.wait_state(job_id, "CANCELED")

    def metrics(self, path: str, names: tuple[str, ...]) -> dict[str, str]:
        selected = {
            row["id"] for row in self.request(f"{path}/metrics")
            if row["id"].rsplit(".", 1)[-1] in names
        }
        if not selected:
            return {}
        query = urlencode({"get": ",".join(sorted(selected))})
        return {row["id"]: row["value"] for row in self.request(f"{path}/metrics?{query}")}

    def status(self, job_id: str) -> dict:
        job = self.job(job_id)
        path = f"jobs/{job_id}"
        cluster = self.request("overview")
        vertices = []
        for vertex in job["vertices"]:
            vertex_path = f"{path}/vertices/{vertex['id']}"
            subtasks = []
            for row in self.request(vertex_path)["subtasks"]:
                keys = ("subtask", "attempt", "status", "taskmanager-id", "host")
                info = {key: row[key] for key in keys if key in row}
                if row["status"] == "RUNNING":
                    info["watermarks"] = self.metrics(
                        f"{vertex_path}/subtasks/{row['subtask']}", ("currentInputWatermark", "currentOutputWatermark"),
                    )
                subtasks.append(info)
            vertices.append({**vertex, "subtasks": subtasks})
        return {
            "job_id": job_id, "state": job["state"],
            "cluster": {key: cluster[key] for key in ("taskmanagers", "slots-total", "slots-available")},
            "job_metrics": self.metrics(path, ("numRestarts", "fullRestarts", "downtime", "restartingTime")),
            "checkpoint_config": self.request(f"{path}/checkpoints/config"),
            "checkpoints": self.checkpoints(job_id), "vertices": vertices,
        }

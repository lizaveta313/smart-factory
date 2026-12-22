"""Read-only observations of the Flink 1.20 REST API."""

import asyncio
from collections.abc import Awaitable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import logging
import re
from time import monotonic
from typing import Any, TypeVar

import httpx

from backend.diagnostics import log
from backend.models import FlinkMetrics, PipelineStatus
from processor.config import JOB_NAME

TERMINAL = {"FINISHED", "FAILED", "CANCELED", "SUSPENDED"}
RECOVERING = {"INITIALIZING", "CREATED", "RESTARTING", "RECONCILING", "FAILING"}
COUNTERS = {"validate-records": ("received_total", "invalid_total"),
            "process-telemetry": ("accepted_total", "duplicate_total", "too_late_total")}
KAFKA_SOURCE = "Source: factory_raw_kafka["
HEX_ID = re.compile(r"[0-9a-f]{32}")
Attempt = tuple[int, int, int, str]
VertexAttempts = tuple[tuple[str, tuple[Attempt, ...]], ...]
T = TypeVar("T")


class FlinkObservationError(ValueError):
    pass


def pipeline_status(state: str) -> PipelineStatus:
    if state == "RUNNING":
        return "running"
    if state in RECOVERING:
        return "recovering"
    if state in TERMINAL or state == "CANCELLING":
        return "stopped"
    return "unknown"


def identifier(value: Any) -> str:
    if isinstance(value, str) and HEX_ID.fullmatch(value):
        return value
    raise FlinkObservationError("invalid_id")


def natural(value: Any) -> int | None:
    if type(value) is int and 0 <= value <= 2**63 - 1:
        return value
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,19}", value):
        return natural(int(value))
    return None


def epoch_ms(value: Any) -> datetime | None:
    ms = natural(value)
    if ms is not None:
        try:
            return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=ms)
        except OverflowError:
            pass
    return None


def required_number(value: Any) -> int:
    number = natural(value)
    if number is None:
        raise FlinkObservationError("invalid_number")
    return number


async def together(requests: Sequence[Awaitable[T]]) -> list[T]:
    # Wait for the round to settle before starting another round for this source.
    results = await asyncio.gather(*requests, return_exceptions=True)
    output = []
    for result in results:
        if isinstance(result, BaseException):
            raise result
        output.append(result)
    return output


@dataclass(frozen=True, slots=True)
class Observation:
    metrics: FlinkMetrics
    pipeline: PipelineStatus
    sampled_at: float
    identity: tuple[str, int, int, VertexAttempts] | None = None
    accepted: tuple[int, ...] | None = None


def throughput(previous: Observation | None, current: Observation) -> float | None:
    if (previous is None or current.identity is None or previous.identity != current.identity
            or previous.accepted is None or current.accepted is None):
        return None
    elapsed = current.sampled_at - previous.sampled_at
    deltas = [new - old for old, new in zip(previous.accepted, current.accepted, strict=True)]
    if any(delta < 0 for delta in deltas):
        log("flink_counter_reset", logging.INFO, job_id=current.metrics.job_id)
        return None
    if elapsed > 0:
        return sum(deltas) / elapsed
    return None


class FlinkClient:
    def __init__(self, client: httpx.AsyncClient, timeout: float) -> None:
        self.client = client
        self.timeout = timeout
        self.concurrency = asyncio.Semaphore(8)

    async def get(self, path: str, *, metrics: tuple[str, ...] | None = None) -> Any:
        async with self.concurrency:
            response = await self.client.get(path, params={"get": ",".join(metrics)} if metrics else None)
            response.raise_for_status()
            payload = response.json()
        if not isinstance(payload, list if metrics is not None else dict):
            raise FlinkObservationError("invalid_payload")
        return payload

    async def attempts(self, path: str, size: int) -> tuple[Attempt, ...]:
        view = await self.get(path)
        attempts = []
        for row in view["subtasks"]:
            attempt = (required_number(row["subtask"]), required_number(row["attempt"]),
                       required_number(row["start-time"]), row["taskmanager-id"])
            if row["status"] != "RUNNING" or not isinstance(attempt[-1], str):
                raise FlinkObservationError("subtask_transition")
            attempts.append(attempt)
        attempts.sort()
        if [row[0] for row in attempts] != list(range(size)):
            raise FlinkObservationError("incomplete_subtasks")
        return tuple(attempts)

    async def subtask_metrics(self, path: str, names: tuple[str, ...]) -> dict[str, int | None]:
        rows = await self.get(path, metrics=names)
        values: dict[str, int | None] = {}
        for row in rows:
            metric = row["id"]
            if metric in names:
                values[metric] = None if metric in values else natural(row.get("value"))
        return {name.split(".")[-1]: values.get(name) for name in names}

    async def pending_records(self, vertex_path: str, size: int) -> int | None:
        try:
            path = f"{vertex_path}/subtasks"
            advertised = await self.get(f"{path}/0/metrics", metrics=())
            names = tuple(row["id"] for row in advertised if row["id"].rsplit(".", 1)[-1] == "pendingRecords")
            if len(names) != 1:
                return None
            samples = await together([self.subtask_metrics(f"{path}/{index}/metrics", names) for index in range(size)])
            counts = [sample["pendingRecords"] for sample in samples if sample["pendingRecords"] is not None]
            return sum(counts) if len(counts) == size else None
        except (httpx.HTTPError, KeyError, TypeError, ValueError, AttributeError) as error:
            log("flink_source_metrics_failed", logging.WARNING, error=type(error).__name__)
            return None

    async def observe(self) -> Observation:
        try:
            async with asyncio.timeout(self.timeout):
                return await self._observe()
        except FlinkObservationError:
            raise
        except (KeyError, TypeError, ValueError, AttributeError) as error:
            raise FlinkObservationError("invalid_payload") from error

    @staticmethod
    def graph(job: dict[str, Any]) -> dict[str, tuple[str, int]]:
        return {identifier(vertex["id"]): (vertex["name"], required_number(vertex["parallelism"]))
                for vertex in job["vertices"]}

    async def checkpoint_metrics(self, path: str) -> tuple[datetime | None, int | None]:
        try:
            data = await self.get(f"{path}/checkpoints")
            latest = data.get("latest", {}).get("completed") or {}
            return epoch_ms(latest.get("latest_ack_timestamp")), natural(data.get("counts", {}).get("failed"))
        except (httpx.HTTPError, ValueError, AttributeError) as error:
            log("flink_checkpoint_observation_failed", logging.WARNING, error=type(error).__name__)
            return None, None

    async def _observe(self) -> Observation:
        cluster, jobs = await together([self.get("/overview"), self.get("/jobs/overview")])
        base = FlinkMetrics(task_managers=required_number(cluster["taskmanagers"]),
                            slots_total=required_number(cluster["slots-total"]),
                            slots_available=required_number(cluster["slots-available"]))
        active = [row for row in jobs["jobs"] if row["name"] == JOB_NAME and row["state"] not in TERMINAL]
        if len(active) != 1:
            if active:
                log("flink_ambiguous_jobs", logging.WARNING, count=len(active))
            return Observation(base, "unknown" if active else "stopped", monotonic())

        jid = identifier(active[0]["jid"])
        path = f"/jobs/{jid}"
        job = await self.get(path)
        if job["name"] != JOB_NAME or job["jid"] != jid or not isinstance(job["state"], str):
            raise FlinkObservationError("invalid_job")
        graph = self.graph(job)
        state = job["state"]
        completed_at, failed = await self.checkpoint_metrics(path)
        base = base.model_copy(update={
            "job_id": jid, "job_status": state, "parallelism": max((item[1] for item in graph.values()), default=None),
            "last_completed_checkpoint_at": completed_at, "failed_checkpoints_total": failed,
        })
        if state != "RUNNING":
            return Observation(base, pipeline_status(state), monotonic())

        selected = {}
        for operator in COUNTERS:
            matches = [(vertex, size) for vertex, (name, size) in graph.items() if name == operator]
            if len(matches) == 1 and 1 <= matches[0][1] <= 128:
                selected[operator] = matches[0]
        sources = [(vertex, size) for vertex, (name, size) in graph.items() if name.startswith(KAFKA_SOURCE)]
        source = sources[0] if len(sources) == 1 and 1 <= sources[0][1] <= 128 else None
        monitored = [*selected.values(), *([source] if source else [])]
        if not monitored:
            return Observation(base, "running", monotonic())

        def vertex_path(vertex: str) -> str:
            return f"{path}/vertices/{vertex}"

        async def executions() -> list[tuple[Attempt, ...]]:
            return await together([self.attempts(vertex_path(vid), size) for vid, size in monitored])

        before = await executions()
        samples = await together([
            self.subtask_metrics(f"{vertex_path(vertex)}/subtasks/{index}/metrics",
                                 tuple(f"{operator}.{counter}" for counter in COUNTERS[operator]))
            for operator, (vertex, size) in selected.items() for index in range(size)
        ])
        sampled_at = monotonic()
        pending = await self.pending_records(vertex_path(source[0]), source[1]) if source else None
        after = await executions()
        final = await self.get(path)
        run_started = required_number(job["timestamps"]["RUNNING"])
        if (before != after or final["state"] != "RUNNING" or self.graph(final) != graph
                or final["timestamps"]["RUNNING"] != run_started):
            raise FlinkObservationError("attempt_changed")
        updates = {"source_pending_records": pending}
        accepted = None
        for operator, counters in COUNTERS.items():
            if operator not in selected:
                continue
            for counter in counters:
                values = tuple(sample[counter] for sample in samples if counter in sample and sample[counter] is not None)
                if len(values) == selected[operator][1]:
                    updates[counter] = sum(values)
                    if counter == "accepted_total":
                        accepted = values
        attempts = tuple(sorted((vertex, attempts) for (vertex, _), attempts in zip(monitored, after, strict=True)))
        identity = (jid, run_started, max(size for _, size in graph.values()), attempts)
        return Observation(base.model_copy(update=updates), "running", sampled_at, identity, accepted)

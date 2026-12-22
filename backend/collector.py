"""Independent, bounded polling and source freshness tracking."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
import logging
from time import monotonic
from typing import Generic, TypeVar

import httpx
from pydantic import ValidationError
from psycopg import Error

from backend.config import Settings
from backend.diagnostics import ApiError, log, log_exception
from backend.flink import FlinkClient, FlinkObservationError, Observation, throughput
from backend.models import DatabaseMetrics, PipelineStatus, SourceStatus, StreamingMetrics
from backend.repository import Repository

T = TypeVar("T")


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(slots=True)
class Source(Generic[T]):
    value: T | None = None
    observed_at: datetime | None = None
    stored_at: float = 0
    failed: bool = True

    def status(self, now: float, stale: float, max_age: float) -> SourceStatus:
        age = now - self.stored_at
        if self.value is None or age >= max_age:
            return "unavailable"
        if self.failed or age >= stale:
            return "stale"
        return "ok"

    def update(self, value: T, observed_at: datetime, stored_at: float) -> None:
        self.value, self.observed_at, self.stored_at = value, observed_at, stored_at
        self.failed = False


class Collector:
    def __init__(self, settings: Settings, repository: Repository, flink: FlinkClient,
                 clock: Callable[[], datetime] = utc_now, elapsed: Callable[[], float] = monotonic) -> None:
        self.settings = settings
        self.repository = repository
        self.flink = flink
        self.clock = clock
        self.elapsed = elapsed
        self.flink_source: Source[Observation] = Source()
        self.database_source: Source[DatabaseMetrics] = Source()

    async def poll_flink(self) -> Observation:
        current = await self.flink.observe()
        previous = self.flink_source.value if self._status(self.flink_source) == "ok" else None
        current.metrics.accepted_per_second = throughput(previous, current)
        return current

    async def poll_database(self) -> DatabaseMetrics:
        row = await self.repository.latency(self.clock())
        if row.pop("clock_skew"):
            log("postgres_clock_skew", logging.WARNING, samples=row["latest_write_latency_samples"])
        return DatabaseMetrics(**row, latest_write_latency_window_s=self.settings.latency_window)

    def _status(self, source: Source[T]) -> SourceStatus:
        return source.status(self.elapsed(), self.settings.stale_timeout, self.settings.max_age)

    async def run(self, name: str, source: Source[T], poll: Callable[[], Awaitable[T]]) -> None:
        previous: SourceStatus | None = None
        while True:
            start = self.elapsed()
            try:
                value = await poll()
            except (ApiError, httpx.HTTPError, TimeoutError, FlinkObservationError, ValidationError, Error) as error:
                source.failed = True
                current = self._status(source)
                if previous != current:
                    log("metrics_poll_failed", logging.WARNING, source=name, error=type(error).__name__,
                        status_code=error.response.status_code if isinstance(error, httpx.HTTPStatusError) else None)
            except Exception as error:
                source.failed = True
                current = self._status(source)
                log_exception("metrics_internal_error", error, source=name)
            else:
                source.update(value, self.clock(), self.elapsed())
                current = self._status(source)
            if previous != current:
                log("metrics_source_state", source=name, previous=previous, status=current)
                previous = current
            await asyncio.sleep(max(0, self.settings.poll_interval - (self.elapsed() - start)))

    def pipeline(self) -> PipelineStatus:
        snapshot = self.flink_source.value
        return snapshot.pipeline if snapshot is not None and self._status(self.flink_source) == "ok" else "unknown"

    def snapshot(self) -> StreamingMetrics:
        flink, database = self.flink_source, self.database_source
        now = self.elapsed()
        flink_status = flink.status(now, self.settings.stale_timeout, self.settings.max_age)
        database_status = database.status(now, self.settings.stale_timeout, self.settings.max_age)
        return StreamingMetrics(
            as_of=self.clock(), flink_status=flink_status, database_status=database_status,
            flink_observed_at=flink.observed_at, database_observed_at=database.observed_at,
            **(flink.value.metrics.model_dump() if flink.value is not None and flink_status != "unavailable" else {}),
            **(database.value.model_dump() if database.value is not None and database_status != "unavailable" else {}),
        )

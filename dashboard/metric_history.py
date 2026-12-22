"""Bounded session history recorded at the timestamps of each source."""

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from backend.models import StreamingMetrics, utc_ms

HISTORY_LIMIT = 120
Number = int | float
COUNTERS = ("received_total", "accepted_total", "invalid_total", "duplicate_total", "too_late_total")


@dataclass(frozen=True)
class Point:
    observed_at: datetime
    values: tuple[Number | None, Number | None]
    break_before: bool = False


@dataclass
class SourceHistory:
    points: deque[Point] = field(default_factory=lambda: deque(maxlen=HISTORY_LIMIT))
    interrupted: bool = False

    def is_new(self, observed_at: datetime) -> bool:
        return not self.points or observed_at > self.points[-1].observed_at

    def add(
        self, observed_at: datetime, values: tuple[Number | None, Number | None], *, boundary: bool = False,
    ) -> None:
        self.points.append(Point(observed_at, values, boundary or self.interrupted))
        self.interrupted = False


@dataclass
class MetricHistory:
    flink: SourceHistory = field(default_factory=SourceHistory)
    database: SourceHistory = field(default_factory=SourceHistory)
    job: tuple[str | None, int | None, str | None] | None = None
    counters: dict[str, int] = field(default_factory=dict)

    def observe(self, snapshot: StreamingMetrics | None) -> None:
        if snapshot is None:
            self.flink.interrupted = self.database.interrupted = True
            return
        flink_time = snapshot.flink_observed_at
        if snapshot.flink_status != "ok" or flink_time is None:
            self.flink.interrupted = True
        elif self.flink.is_new(flink_time):
            job = (snapshot.job_id, snapshot.parallelism, snapshot.job_status)
            counters = {field: value for field in COUNTERS if (value := getattr(snapshot, field)) is not None}
            changed = self.job != job or any(value < self.counters.get(field, value)
                                             for field, value in counters.items())
            boundary = changed or (snapshot.job_id is not None and snapshot.accepted_per_second is None)
            self.flink.add(flink_time, (snapshot.accepted_per_second, snapshot.source_pending_records), boundary=boundary)
            self.job = job
            if boundary or self.flink.points[-1].break_before:
                self.counters.clear()
            self.counters.update(counters)

        db_time = snapshot.database_observed_at
        if snapshot.database_status != "ok" or db_time is None:
            self.database.interrupted = True
        elif self.database.is_new(db_time):
            self.database.add(db_time, (snapshot.latest_write_latency_p50_ms, snapshot.latest_write_latency_p95_ms))


def plot_values(
    history: SourceHistory, index: int, gap_after: timedelta,
) -> tuple[list[str], list[Number | None]]:
    x: list[str] = []
    y: list[Number | None] = []
    prior: datetime | None = None
    for point in history.points:
        stamp = utc_ms(point.observed_at)
        if prior is not None and (point.break_before or point.observed_at - prior >= gap_after):
            x.append(stamp)
            y.append(None)
        x.append(stamp)
        y.append(point.values[index])
        prior = point.observed_at
    return x, y

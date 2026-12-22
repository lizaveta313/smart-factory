"""Session-local observations and source freshness."""

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Generic, TypeVar

from backend.models import Liveness, Page, Readiness, SourceStatus, StreamingMetrics
from dashboard.api_client import ApiClient, ApiError, ApiResponse, Model
from dashboard.metric_history import MetricHistory

RETAIN_METRICS_FOR = timedelta(seconds=30)


class DisplayState(StrEnum):
    LOADING = "Loading"
    EMPTY = "Empty"
    AVAILABLE = "Available"
    STALE = "Stale"
    UNAVAILABLE = "Unavailable"
    ERROR = "Error"


def failure_state(error: ApiError) -> DisplayState:
    if error.kind in {"connection", "timeout", "transport", "unavailable"}:
        return DisplayState.UNAVAILABLE
    return DisplayState.ERROR


@dataclass
class Observation(Generic[Model]):
    response: ApiResponse[Model] | None = None
    error: ApiError | None = None
    last_success: datetime | None = None

    def poll(self, fetch: Callable[[], ApiResponse[Model]], clock: Callable[[], datetime]) -> None:
        try:
            self.response = fetch()
        except ApiError as error:
            self.error = error
        else:
            self.error = None
            if self.response.status_code == 200:
                self.last_success = clock()

    def status(self, now: datetime) -> DisplayState:
        if self.error:
            return failure_state(self.error)
        if self.response is None:
            return DisplayState.LOADING
        if self.response.status_code != 200:
            return DisplayState.UNAVAILABLE
        if self.aged(now):
            return DisplayState.STALE
        return DisplayState.AVAILABLE

    def aged(self, now: datetime) -> bool:
        return self.last_success is not None and now - self.last_success >= RETAIN_METRICS_FOR


@dataclass
class Monitor:
    liveness: Observation[Liveness] = field(default_factory=Observation)
    readiness: Observation[Readiness] = field(default_factory=Observation)
    metrics: Observation[StreamingMetrics] = field(default_factory=Observation)
    history: MetricHistory = field(default_factory=MetricHistory)
    last_attempt: datetime | None = None
    last_success: datetime | None = None

    def poll(self, api: ApiClient, clock: Callable[[], datetime] = lambda: datetime.now(UTC)) -> None:
        self.liveness.poll(api.liveness, clock)
        self.readiness.poll(api.readiness, clock)
        self.metrics.poll(api.streaming_metrics, clock)
        self.history.observe(self.metrics.response.data if self.metrics.response and self.metrics.error is None else None)
        self.last_attempt = clock()
        if all(observation.last_success is not None and observation.error is None
               and observation.response is not None and observation.response.status_code == 200
               for observation in (self.liveness, self.readiness, self.metrics)):
            self.last_success = self.last_attempt

    def should_poll(self, auto_refresh: bool, manual: bool) -> bool:
        return self.last_attempt is None or auto_refresh or manual

    def source(
        self, status: SourceStatus, observed: datetime | None, now: datetime,
    ) -> DisplayState:
        if status == "unavailable" or self.metrics.aged(now):
            return DisplayState.UNAVAILABLE
        if status == "stale" or self.metrics.error:
            return DisplayState.STALE
        return DisplayState.EMPTY if observed is None else DisplayState.AVAILABLE


Interval = tuple[datetime, datetime]
Row = TypeVar("Row")


@dataclass
class Batch(Generic[Row]):
    """The visible cursor batch belongs to one query scope in the current session."""

    bounds: Interval | None = None
    cursor: str | None = None
    browsing: bool = False
    observation: Observation[Page[Row]] = field(default_factory=Observation)
    attempted_at: datetime | None = None
    seen: deque[str] = field(default_factory=lambda: deque(maxlen=120))

    @property
    def next_cursor(self) -> str | None:
        return self.observation.response.data.next_cursor if self.observation.response else None

    def due(self, now: datetime, *, live: bool, manual: bool, cadence: timedelta) -> bool:
        return (self.attempted_at is None or manual
                or (live and not self.browsing and now - self.attempted_at >= cadence))

    def load(
        self, fetch: Callable[[], ApiResponse[Page[Row]]], now: datetime, *, bounds: Interval | None = None,
    ) -> None:
        def checked() -> ApiResponse[Page[Row]]:
            response = fetch()
            if response.data.next_cursor in self.seen:
                raise ApiError("pagination", status_code=response.status_code, request_id=response.request_id)
            return response

        self.attempted_at = now
        self.observation.poll(checked, lambda: datetime.now(UTC))
        if self.observation.error is None:
            self.bounds = bounds

    def advance(self) -> None:
        if self.next_cursor is not None:
            self.cursor = self.next_cursor
            self.browsing = True
            self.seen.append(self.cursor)
            self.reset_result()

    def first(self) -> None:
        self.cursor = None
        self.seen.clear()
        self.reset_result()

    def resume(self) -> None:
        self.browsing = False
        self.first()

    def reset_result(self) -> None:
        self.observation = Observation()
        self.attempted_at = None

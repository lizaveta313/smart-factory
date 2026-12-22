from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from heapq import heappop, heappush
import time
from typing import Protocol, runtime_checkable

from .config import Config
from .events import Measurement, Message
from .generator import PlannedEvent

SECOND = 1_000_000_000
DRAIN_NS = 12 * SECOND
REPORT_NS = 5 * SECOND


class Clock(Protocol):
    def now_ns(self) -> int: ...
    def utc_now(self) -> datetime: ...
    def wait_ns(self, duration_ns: int) -> None: ...


class LiveClock:
    def now_ns(self) -> int:
        return time.monotonic_ns()

    def utc_now(self) -> datetime:
        return datetime.now(UTC)

    def wait_ns(self, duration_ns: int) -> None:
        # Bound time to observe the stop signal, including when generation is idle.
        time.sleep(min(duration_ns, SECOND // 10) / SECOND)


@dataclass(slots=True)
class VirtualClock:
    start: datetime
    elapsed_ns: int = 0

    def now_ns(self) -> int:
        return self.elapsed_ns

    def utc_now(self) -> datetime:
        return self.start + timedelta(microseconds=self.elapsed_ns // 1000)

    def wait_ns(self, duration_ns: int) -> None:
        self.elapsed_ns += duration_ns


class Output(Protocol):
    def send(self, message: Message, timeout_seconds: float) -> None: ...


@runtime_checkable
class AsyncOutput(Output, Protocol):
    @property
    def accepting(self) -> bool: ...

    def poll(self) -> None: ...
    def finish(self) -> None: ...


@dataclass(slots=True)
class Metrics:
    generated: int = 0
    offered: int = 0
    emitted: int = 0
    anomalies: int = 0
    delayed: int = 0
    queue_size: int = 0
    queue_peak: int = 0
    unpublished: int = 0
    backpressure_count: int = 0

    def snapshot(self, generation_ns: int, elapsed_ns: int) -> dict[str, int | float]:
        return {
            "generated": self.generated,
            "offered": self.offered,
            "emitted": self.emitted,
            "anomalies": self.anomalies,
            "delayed": self.delayed,
            "queue_size": self.queue_size,
            "queue_peak": self.queue_peak,
            "unpublished": self.unpublished,
            "backpressure_count": self.backpressure_count,
            "elapsed_seconds": round(elapsed_ns / SECOND, 6),
            "generation_seconds": round(generation_ns / SECOND, 6),
            "drain_seconds": round((elapsed_ns - generation_ns) / SECOND, 6),
            "generation_per_second": round(self.generated * SECOND / generation_ns, 3) if generation_ns else 0.0,
            "output_per_second": round(self.emitted * SECOND / elapsed_ns, 3) if elapsed_ns else 0.0,
        }


Reporter = Callable[[str, dict[str, int | float]], None]


def run(
    config: Config,
    plans: Iterator[PlannedEvent],
    clock: Clock,
    output: Output,
    stop: Callable[[], bool],
    report: Reporter,
    *,
    limit: int | None = None,
    periodic: bool = True,
) -> Metrics:
    metrics = Metrics()
    asynchronous = output if isinstance(output, AsyncOutput) else None
    started = clock.now_ns()
    wall_offset_us = (config.start_time - clock.utc_now()) // timedelta(microseconds=1)
    origin = started + max(0, wall_offset_us) * 1000
    period_numerator = max(SECOND * config.rate.denominator, config.rate.numerator)
    period_denominator = config.rate.numerator
    slot = 0
    next_generation = origin
    next_report = started + REPORT_NS
    queue: list[tuple[int, int, Measurement]] = []
    generation_end: int | None = None
    blocked = False

    def emit(measurement: Measurement, deadline: int | None = None) -> None:
        # During draining, allow only the time remaining in the shutdown budget.
        message = measurement.publish(clock.utc_now())
        remaining_ns = SECOND if deadline is None else min(SECOND, deadline - clock.now_ns())
        if remaining_ns > 0:
            metrics.offered += 1
            output.send(message, remaining_ns / SECOND)
            metrics.emitted += 1

    try:
        while True:
            if asynchronous is not None:
                asynchronous.poll()
                if not asynchronous.accepting:
                    break
            now = clock.now_ns()
            if generation_end is None and (stop() or metrics.generated == limit):
                generation_end = now
                if asynchronous is not None:
                    report("draining", metrics.snapshot(now - started, now - started))
            deadline = None if generation_end is None else generation_end + DRAIN_NS
            if deadline is not None and (not queue or now >= deadline):
                break

            if periodic and now >= next_report:
                active = now if generation_end is None else generation_end
                report("progress", metrics.snapshot(active - started, now - started))
                next_report = now + REPORT_NS

            if queue and queue[0][0] <= now:
                _, _, measurement = heappop(queue)
                metrics.queue_size = len(queue)
                emit(measurement, deadline)
                continue

            if generation_end is None and now >= next_generation:
                if len(queue) < config.queue_capacity:
                    plan = next(plans)
                    metrics.generated += 1
                    metrics.anomalies += plan.anomalous
                    if plan.delay_ms is None:
                        emit(plan.measurement)
                    else:
                        metrics.delayed += 1
                        heappush(queue, (now + plan.delay_ms * 1_000_000, metrics.generated, plan.measurement))
                        metrics.queue_size = len(queue)
                        metrics.queue_peak = max(metrics.queue_peak, len(queue))

                    following = origin + (slot + 1) * period_numerator // period_denominator
                    if blocked or now >= following:
                        # Rebase after stalls or backpressure instead of making up missed work.
                        origin, slot = now, 0
                    slot += 1
                    next_generation = origin + slot * period_numerator // period_denominator
                    blocked = False
                    continue
                if not blocked:
                    metrics.backpressure_count += 1
                    blocked = True

            wakeups = []
            if periodic:
                wakeups.append(next_report)
            if queue:
                wakeups.append(queue[0][0])
            if deadline is not None:
                wakeups.append(deadline)
            elif not blocked:
                wakeups.append(next_generation)
            remaining = min(wakeups) - clock.now_ns()
            if remaining > 0:
                clock.wait_ns(remaining)
    finally:
        finished = clock.now_ns()
        active = finished if generation_end is None else generation_end
        metrics.unpublished = metrics.generated - metrics.emitted
        queue.clear()
        metrics.queue_size = 0
        try:
            if asynchronous is not None:
                if generation_end is None:
                    report("draining", metrics.snapshot(active - started, finished - started))
                asynchronous.finish()
        finally:
            report("finished", metrics.snapshot(active - started, finished - started))
    return metrics

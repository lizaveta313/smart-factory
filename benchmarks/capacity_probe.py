"""Measure the existing simulator inside its Linux container."""

from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
import os
from pathlib import Path
import platform
import resource
import signal
import sys
from time import monotonic_ns, process_time_ns
from unittest.mock import patch

from confluent_kafka.admin import AdminClient

from benchmarks.model import Schedule, percentile
from benchmarks.simulator import CohortOutput
from producer.config import Config
from producer.events import Measurement, Message
from producer.generator import PlannedEvent, generate
from producer.kafka_init import TOPICS, initialize
from producer.kafka_output import MAIN_TOPIC, KafkaOutput, KafkaSettings
from producer.output import log
from producer.scheduler import LiveClock, SECOND, run

PHASES = ("warmup", "measurement")
SAMPLE_LIMIT = 8192
BURST_NS = SECOND // 10


@dataclass
class Timing:
    count: int = 0
    total: int = 0
    maximum: int = 0
    samples: list[int] = field(default_factory=list)

    def add(self, value: int, sample: bool) -> None:
        self.count += 1
        self.total += value
        self.maximum = max(value, self.maximum)
        if sample and len(self.samples) < SAMPLE_LIMIT:
            self.samples.append(value)

    def result(self) -> dict:
        return {"observed": self.count, "samples": len(self.samples), "total_ns": self.total,
                "max_ns": self.maximum if self.count else None,
                "p50_ns": percentile(self.samples, .5),
                "p95_ns": percentile(self.samples, .95),
                "p99_ns": percentile(self.samples, .99) if len(self.samples) >= 100 else None}


class Pacing(LiveClock):
    """Observe the scheduler in a dedicated diagnostic process without changing its decisions."""

    def __init__(self, config: Config, start: int, end: int) -> None:
        self.wall_start = config.start_time
        self.measurement = start
        self.end = end
        self.period = SECOND // int(config.rate)
        self.stride = max(1, int(config.rate) // 100)
        self.first_now: int | None = None
        self.last_now: int = 0
        self.origin: int | None = None
        self.slot = 0
        self.rebases = self.skipped = self.rebase_shift = self.rebase_remainder = 0
        self.timing: dict[str, Timing] = {}
        self.sample_event = False
        self.observed_event = False
        self.events = 0
        self.sleep_count = 0
        self.callbacks = 0
        self.last_event: int | None = None
        self.bins = [0] * ((end - start + BURST_NS - 1) // BURST_NS)

    def now_ns(self) -> int:
        self.last_now = super().now_ns()
        if self.first_now is None:
            self.first_now = self.last_now
        return self.last_now

    def utc_now(self) -> datetime:
        current = super().utc_now()
        if self.origin is None and self.first_now is not None:
            self.origin = self.first_now + max(0, (self.wall_start - current) // timedelta(microseconds=1)) * 1000
        return current

    def in_measurement(self, ns: int) -> bool:
        return self.measurement <= ns < self.end

    def sampled(self, index: int) -> bool:
        batch, position = divmod(index, self.stride)
        return position == batch % self.stride

    def add(self, name: str, duration: int, sample: bool = True) -> None:
        if name not in self.timing:
            self.timing[name] = Timing()
        self.timing[name].add(duration, sample)

    def wait_ns(self, duration_ns: int) -> None:
        start = monotonic_ns()
        super().wait_ns(duration_ns)
        elapsed = monotonic_ns() - start
        if self.in_measurement(start):
            requested = min(duration_ns, SECOND // 10)
            sample = self.sampled(self.sleep_count)
            self.sleep_count += 1
            self.add("requested_sleep", requested, sample)
            self.add("actual_sleep", elapsed, sample)
            self.add("sleep_overshoot", max(0, elapsed - requested), sample)

    def deadline(self) -> bool:
        if self.origin is None:
            raise RuntimeError("scheduler clock origin was not observed")
        clock_now = self.last_now
        late = clock_now - (self.origin + self.slot * self.period)
        if late < 0:
            raise RuntimeError("scheduler recording diverged from the fixed-period deadline")
        self.observed_event = self.in_measurement(clock_now)
        self.sample_event = self.observed_event and self.sampled(self.events)
        if self.observed_event:
            self.events += 1
            self.add("scheduler_lateness", late, self.sample_event)
        if late >= self.period:
            if self.observed_event:
                skipped, remainder = divmod(late, self.period)
                self.rebases += 1
                self.skipped += skipped
                self.rebase_shift += late
                self.rebase_remainder += remainder
            self.origin, self.slot = clock_now, 0
        self.slot += 1
        return self.sample_event

    def event(self, ns: int) -> None:
        if not self.in_measurement(ns):
            return
        self.bins[(ns - self.measurement) // BURST_NS] += 1
        if self.last_event is not None:
            self.add("generation_gap", ns - self.last_event, self.sample_event)
        self.last_event = ns

    def report(self) -> dict:
        return {"rebases": self.rebases, "whole_slots_skipped_at_rebases": self.skipped,
                "rebase_shift_ns": self.rebase_shift, "rebase_fractional_ns": self.rebase_remainder,
                "observed_generation_deadlines": self.events,
                "generation_bins_100ms": {"samples": len(self.bins), "max_records": max(self.bins),
                                          "p99_records": percentile(self.bins, .99),
                                          "total_records": sum(self.bins)},
                "timings": {name: values.result() for name, values in self.timing.items()}}


class Sink:
    def __init__(self) -> None:
        self.phase = "warmup"
        self.total = dict.fromkeys(PHASES, 0)
        self.bytes = dict.fromkeys(PHASES, 0)

    def send(self, message: Message, _timeout_seconds: float) -> None:
        self.total[self.phase] += 1
        self.bytes[self.phase] += len(message.payload)


def peak_rss() -> int:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if platform.system() == "Darwin" else 1024)


def cpu_counters() -> dict[str, int]:
    path = Path("/sys/fs/cgroup/cpu.stat")
    return {key: int(count) for key, count in (line.split() for line in path.read_text().splitlines())} if path.exists() else {}


def aligned_start(now: datetime) -> datetime:
    # The wire format truncates to milliseconds. Keep phase boundaries representable on the wire.
    return now.replace(microsecond=0) + timedelta(seconds=3)


def unpaced(config: Config, count: int, diagnostics: bool) -> dict:
    sink = Sink()
    sink.phase = "measurement"
    source = generate(config)
    for _ in range(15000):
        next(source).measurement.publish(datetime.now(UTC))
    generation, serialization = Timing(), Timing()
    before = cpu_counters()
    cpu_start, wall_start = process_time_ns(), monotonic_ns()
    for i in range(count):
        sample = diagnostics and i % 64 == 0
        if sample:
            tick = monotonic_ns()
        item = next(source)
        if sample:
            generation.add(monotonic_ns() - tick, True)
        measurement = replace(item.measurement, event_time=datetime.now(UTC))
        if sample:
            tick = monotonic_ns()
        message = measurement.publish(datetime.now(UTC))
        if sample:
            serialization.add(monotonic_ns() - tick, True)
        sink.send(message, 1)
    elapsed = (monotonic_ns() - wall_start) / SECOND
    cpu = (process_time_ns() - cpu_start) / SECOND
    after = cpu_counters()
    return {"generated": sink.total["measurement"], "payload_bytes": sink.bytes["measurement"],
            "generation_rate": count / elapsed, "wall_seconds": elapsed, "cpu_seconds": cpu,
            "peak_rss_bytes": peak_rss(), "pacing": None,
            "generation": generation.result() if diagnostics else None,
            "serialization": serialization.result() if diagnostics else None,
            "cgroup_cpu_delta": {key: value - before[key] for key, value in after.items() if key in before}}


def paced(config: Config, profile: str, diagnostics: bool, warmup: int, measurement: int) -> tuple[dict, bool]:
    if config.late_probability or config.rate.denominator != 1 or SECOND % config.rate.numerator:
        raise ValueError("the capacity experiment requires zero injected lateness and an integer nanosecond period")
    schedule = Schedule(config.start_time, warmup, measurement)
    anchor = monotonic_ns() + round((schedule.start - datetime.now(UTC)).total_seconds() * SECOND)
    active_start = anchor + warmup * SECOND
    active_end = active_start + measurement * SECOND
    trace = Pacing(config, active_start, active_end) if diagnostics else None
    clock = trace or LiveClock()
    sink = CohortOutput(KafkaSettings.from_env(os.environ), schedule, False) if profile == "B" else Sink()
    if trace and isinstance(sink, CohortOutput):
        # Bind the original methods once. Only sampled calls take extra timestamps.
        for client in sink.clients.values():
            original = client.send
            def measured_send(message: Message, timeout_seconds: float, send=original) -> None:
                if trace.sample_event:
                    before = monotonic_ns()
                    send(message, timeout_seconds)
                    trace.add("kafka_enqueue", monotonic_ns() - before)
                else:
                    send(message, timeout_seconds)
            client.send = measured_send
    state: dict = {"stop": False, "initial_cpu": None, "final_cpu": None, "ack_at_stop": {}}
    generated = dict.fromkeys(PHASES, 0)
    anomalies = dict.fromkeys(PHASES, 0)
    wall_ns = dict.fromkeys(PHASES, 0)
    original_publish = Measurement.publish
    original_deliver = KafkaOutput._deliver

    def stop_signal(*_args: object) -> None:
        state["stop"] = True

    signal.signal(signal.SIGTERM, stop_signal)
    signal.signal(signal.SIGINT, stop_signal)

    def should_stop() -> bool:
        current = monotonic_ns()
        if state["initial_cpu"] is None and current >= active_start:
            state["initial_cpu"] = process_time_ns()
            if isinstance(sink, CohortOutput):
                state["ack_at_stop"]["warmup"] = sink.clients["warmup"].acknowledged
        return state["stop"] or current >= active_end

    def plans() -> Iterator[PlannedEvent]:
        source = generate(config)
        while True:
            sample = trace is not None and trace.deadline()
            if sample:
                before = monotonic_ns()
            plan = next(source)
            if sample and trace is not None:
                trace.add("generation", monotonic_ns() - before)
            actual = min(monotonic_ns(), active_end - 1000)
            event_time = schedule.start + timedelta(microseconds=max(0, actual - anchor) // 1000)
            phase = schedule.cohort(event_time)
            generated[phase] += 1
            anomalies[phase] += plan.anomalous
            sink.phase = phase
            if trace:
                trace.event(actual)
            yield replace(plan, measurement=replace(plan.measurement, event_time=event_time))

    def publish(item: Measurement, published_at: datetime) -> Message:
        if trace is None or not trace.sample_event:
            return original_publish(item, published_at)
        started = monotonic_ns()
        result = original_publish(item, published_at)
        trace.add("serialization", monotonic_ns() - started)
        return result

    def deliver(client: KafkaOutput, original: Message, error, result) -> None:
        if trace is not None and trace.in_measurement(monotonic_ns()):
            trace.callbacks += 1
            if trace.sampled(trace.callbacks):
                started = monotonic_ns()
                original_deliver(client, original, error, result)
                trace.add("delivery_callback", monotonic_ns() - started)
                return
        original_deliver(client, original, error, result)

    def report(kind: str, stats: dict[str, int | float]) -> None:
        current = monotonic_ns()
        if kind == "draining" or (kind == "finished" and state["final_cpu"] is None):
            state["final_cpu"] = process_time_ns()
            if isinstance(sink, CohortOutput):
                state["ack_at_stop"]["measurement"] = sink.clients["measurement"].acknowledged
            for name, start, end in (("warmup", anchor, active_start), ("measurement", active_start, active_end)):
                wall_ns[name] = max(0, min(current, end) - start)
        if kind in {"progress", "draining"}:
            log(kind, generated=generated, scheduler=stats)

    before = cpu_counters()
    if trace:
        with patch.object(Measurement, "publish", publish), patch.object(KafkaOutput, "_deliver", deliver):
            stats = run(config, plans(), clock, sink, should_stop, report)
    else:
        stats = run(config, plans(), clock, sink, should_stop, report)
    now = monotonic_ns()
    after = cpu_counters()
    okay = not state["stop"] and sum(generated.values()) == stats.emitted
    report_phases = {}
    for name, duration in zip(PHASES, (warmup, measurement), strict=True):
        count = generated[name]
        nominal = int(config.rate) * duration
        row = {"configured_rate": int(config.rate), "planned": nominal, "generated": count,
               "missed_nominal_slots": nominal - count, "generation_rate": count / duration, "anomalies": anomalies[name],
               "wall_seconds": wall_ns[name] / SECOND}
        if isinstance(sink, CohortOutput):
            client = sink.clients[name]
            full = max(1, now - (anchor if name == "warmup" else active_start)) / SECOND
            row.update(client.outcome(count, full), acknowledged_by_phase_stop=state["ack_at_stop"].get(name),
                       ack_rate_after_flush=client.acknowledged / duration)
            okay = okay and client.acknowledged == count and not client.fatal_client_error
        else:
            row.update(acknowledged_total=None, emitted=sink.total[name], payload_bytes=sink.bytes[name])
        report_phases[name] = row
    if state["initial_cpu"] is None or state["final_cpu"] is None:
        okay = False
    cpu = (state["final_cpu"] - state["initial_cpu"]) / SECOND if okay else None
    return ({"phases": report_phases, "schedule": {"start": schedule.start.isoformat(),
                                                  "measurement": schedule.measurement.isoformat(),
                                                  "end": schedule.end.isoformat()},
             "cpu_seconds": cpu, "peak_rss_bytes": peak_rss(),
             "cgroup_cpu_delta": {key: value - before[key] for key, value in after.items() if key in before},
             "late_queue_peak": stats.queue_peak, "scheduler_backpressure": stats.backpressure_count,
             "pacing": trace.report() if trace else None}, okay)


def main() -> int:
    if sys.argv[1:] == ["--init-kafka"]:
        settings = KafkaSettings.from_env(os.environ)
        initialize(AdminClient({"bootstrap.servers": settings.bootstrap}), {MAIN_TOPIC: TOPICS[MAIN_TOPIC]})
        return 0
    profile = os.environ["CAPACITY_PROFILE"]
    diagnostics = os.environ["CAPACITY_DIAGNOSTICS"] == "1"
    now = datetime.now(UTC)
    config = Config.from_env(os.environ, now, False)
    if profile != "A1":
        config = replace(config, start_time=aligned_start(now))
    log("capacity_started", run_id=str(config.run_id), observed_at=now.isoformat(), profile=profile,
        platform=platform.machine(), python=platform.python_version(), confluent_kafka=version("confluent-kafka"),
        kafka_settings=KafkaSettings.from_env(os.environ).producer_config() if profile == "B" else None)
    if profile == "A1":
        result, okay = unpaced(config, int(os.environ["CAPACITY_COUNT"]), diagnostics), True
    else:
        result, okay = paced(config, profile, diagnostics, int(os.environ["BENCH_WARMUP"]),
                             int(os.environ["BENCH_MEASUREMENT"]))
    log("capacity_finished", diagnostics=diagnostics, valid=okay, **result)
    return int(not okay)


if __name__ == "__main__":
    raise SystemExit(main())

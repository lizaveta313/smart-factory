"""Run the standard simulator scheduler with benchmark cohort accounting."""

from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import json
from importlib.metadata import version
import os
import signal
from struct import Struct
from time import monotonic_ns, time_ns
from typing import BinaryIO

from confluent_kafka import Message as KafkaMessage

from producer.config import Config
from producer.events import Message
from producer.generator import PlannedEvent, generate
from producer.kafka_output import Audit, KafkaOutput, KafkaSettings
from producer.output import log
from producer.scheduler import LiveClock, SECOND, run

from benchmarks.model import Schedule

# Fixed-width benchmark evidence contains coordinates and clock readings only.
ACK_RECORD = Struct("<qqbq")


class CohortOutput:
    def __init__(self, settings: KafkaSettings, schedule: Schedule, late: bool, audit: Audit | None = None) -> None:
        self.schedule = schedule
        self.late = late
        self.phase = "warmup"
        self.clients = {name: KafkaOutput(replace(settings, client_id=f"{settings.client_id}-{name}"), log, audit=audit)
                        for name in ("warmup", "measurement")}
        self.generated = dict.fromkeys(self.clients, 0)
        self.anomalies = dict.fromkeys(self.clients, 0)
        self.delayed = dict.fromkeys(self.clients, 0)
        self.active_ack = dict.fromkeys(self.clients, 0)

    @property
    def accepting(self) -> bool:
        return all(client.accepting for client in self.clients.values())

    def send(self, message: Message, timeout_seconds: float) -> None:
        phase = self.phase
        if self.late:
            phase = self.schedule.cohort(datetime.fromisoformat(json.loads(message.payload)["event_time"]))
        self.clients[phase].send(message, timeout_seconds)

    def poll(self) -> None:
        for output in self.clients.values():
            output.poll()

    def finish(self) -> None:
        try:
            self.clients["warmup"].finish()
        finally:
            self.clients["measurement"].finish()


def simulate(delivery_log: BinaryIO | None) -> int:
    clock = LiveClock()
    now = datetime.now(UTC)
    config = Config.from_env(os.environ, now, False)
    schedule = Schedule(config.start_time, int(os.environ["BENCH_WARMUP"]), int(os.environ["BENCH_MEASUREMENT"]))
    anchor = monotonic_ns() + round((schedule.start - now).total_seconds() * SECOND)
    active_end = anchor + (schedule.end - schedule.start) // timedelta(microseconds=1) * 1000
    measurement_start = anchor + schedule.warmup_seconds * SECOND
    audit = None
    if delivery_log is not None:
        def audit(_message: Message, result: KafkaMessage) -> None:
            delivery_log.write(ACK_RECORD.pack(time_ns(), monotonic_ns(), result.partition(), result.offset()))

    output = CohortOutput(KafkaSettings.from_env(os.environ), schedule, config.late_probability > 0,
                          audit)
    stopped = False
    generation_end = anchor
    warmup_ack_captured = False
    first: dict[str, int] = {}

    def stop_signal(*_args: object) -> None:
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGTERM, stop_signal)
    signal.signal(signal.SIGINT, stop_signal)

    def should_stop() -> bool:
        nonlocal warmup_ack_captured
        current = monotonic_ns()
        if not warmup_ack_captured and current >= measurement_start:
            output.active_ack["warmup"] = output.clients["warmup"].acknowledged
            warmup_ack_captured = True
        return stopped or current >= active_end

    def plans() -> Iterator[PlannedEvent]:
        for plan in generate(config):
            now_ns = min(monotonic_ns(), active_end - 1000)
            event_time = schedule.start + timedelta(microseconds=max(0, now_ns - anchor) // 1000)
            phase = schedule.cohort(event_time)
            first.setdefault(phase, now_ns)
            output.phase = phase
            output.generated[phase] += 1
            output.anomalies[phase] += plan.anomalous
            output.delayed[phase] += plan.delay_ms is not None
            yield replace(plan, measurement=replace(plan.measurement, event_time=event_time))

    def report(kind: str, stats: dict[str, int | float]) -> None:
        nonlocal generation_end
        sampled = monotonic_ns()
        if kind == "draining":
            generation_end = sampled
            if not warmup_ack_captured:
                output.active_ack["warmup"] = output.clients["warmup"].acknowledged
            output.active_ack["measurement"] = output.clients["measurement"].acknowledged
        effective_end = sampled if kind == "progress" else generation_end
        phases = {}
        for name, (start, end) in {"warmup": (anchor, measurement_start),
                                  "measurement": (measurement_start, active_end)}.items():
            client = output.clients[name]
            generation_seconds = max(0, min(effective_end, end) - start) / SECOND
            full_seconds = max(0, sampled - start) / SECOND
            denominator = full_seconds if kind == "finished" else generation_seconds
            active_acks = (client.acknowledged if kind == "progress"
                           and not (name == "warmup" and warmup_ack_captured) else output.active_ack[name])
            phases[name] = {
                **client.outcome(output.generated[name], denominator), "generated_total": output.generated[name],
                "anomalies_total": output.anomalies[name], "delayed_total": output.delayed[name],
                "configured_target_events_per_second": float(config.rate), "generation_seconds": generation_seconds,
                "generation_per_second": output.generated[name] / generation_seconds if generation_seconds else None,
                "first_event_delay_seconds": (first[name] - start) / SECOND if name in first else None,
                "acknowledged_by_cohort_stop": active_acks,
                "generation_acknowledged_per_second": active_acks / generation_seconds if generation_seconds else None,
                "full_elapsed_seconds": full_seconds,
            }
        log(kind, observed_at=datetime.now(UTC).isoformat(), phases=phases, scheduler=stats)

    log("started", run_id=str(config.run_id), confluent_kafka_version=version("confluent-kafka"), schedule_start=schedule.start.isoformat(),
        measurement_start=schedule.measurement.isoformat(), measurement_end=schedule.end.isoformat())
    run(config, plans(), clock, output, should_stop, report)
    return int(stopped or any(client.acknowledged != output.generated[name] or client.fatal_client_error
                              for name, client in output.clients.items()))


def main() -> int:
    if path := os.environ.get("BENCH_ACK_LOG"):
        with open(path, "xb", buffering=64 * 1024) as delivery_log:
            return simulate(delivery_log)
    return simulate(None)


if __name__ == "__main__":
    raise SystemExit(main())

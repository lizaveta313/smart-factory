"""Publish a deterministic historical backlog from the pinned simulator image."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from itertools import islice
import json
import os
import resource
from time import monotonic
from typing import Any

from confluent_kafka import Message, TIMESTAMP_LOG_APPEND_TIME

from benchmarks.model import PARTITIONS, Schedule, partition
from producer.config import Config
from producer.events import Message as Payload, utc_timestamp
from producer.generator import generate
from producer.kafka_output import KafkaOutput, KafkaSettings
from producer.output import log


def historical_schedule(now: datetime, warmup: int, measurement: int) -> Schedule:
    # Leave the last logical tail safely behind wall clock at the start of publication.
    end = int((now - timedelta(seconds=120)).timestamp()) // 10 * 10
    start = datetime.fromtimestamp(end - warmup - measurement, UTC)
    return Schedule(start, warmup, measurement)


def tail_timestamp(schedule: Schedule) -> datetime:
    return schedule.end + timedelta(seconds=65)


def logical_record(device: str, phase: str, event_ms: int, kind: str, readings: dict) -> bytes:
    return json.dumps([device, phase, event_ms, kind, readings], sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode() + b"\n"


def distance_ms(when: datetime, start: datetime) -> int:
    return (when - start) // timedelta(milliseconds=1)


def produce() -> dict[str, Any]:
    now = datetime.now(UTC)
    schedule = historical_schedule(now, int(os.environ["BENCH_WARMUP"]), int(os.environ["BENCH_MEASUREMENT"]))
    config = replace(Config.from_env(os.environ, now), start_time=schedule.start)
    if config.rate.denominator != 1 or config.late_probability:
        raise ValueError("the backlog requires integral logical rate and no delay injection")
    records = generate(config)
    next_offsets = dict.fromkeys(range(PARTITIONS), 0)
    hashes = [sha256() for _ in range(PARTITIONS)]
    devices = {}
    phase = "warmup"
    last_event_ms = dict.fromkeys(next_offsets, -1)
    ack_ts_ms: dict[int, list[int]] = {}
    event_ranges: dict[int, list[int]] = {}

    def audit(payload: Payload, ack: Message) -> None:
        p = devices[payload.device_id]
        if ack.partition() != p or ack.offset() != next_offsets[p] or ack.topic() != output.settings.topic:
            raise OSError("ACK does not extend the expected input partition fence")
        kind, stamp = ack.timestamp()
        if kind != TIMESTAMP_LOG_APPEND_TIME:
            raise OSError("expected Kafka LogAppendTime")
        values = ack_ts_ms.setdefault(p, [stamp, stamp])
        values[1] = stamp
        next_offsets[p] += 1

    settings = replace(KafkaSettings.from_env(os.environ), message_timeout_ms=30000)
    output = KafkaOutput(settings, log, audit=audit)
    phases = {}
    started = monotonic()
    generated = 0
    try:
        log("backlog_preparation_started", schedule_start=utc_timestamp(schedule.start),
            measurement_start=utc_timestamp(schedule.measurement), measurement_end=utc_timestamp(schedule.end))
        for phase, duration in (("warmup", schedule.warmup_seconds), ("measurement", schedule.measurement_seconds)):
            expected = duration * int(config.rate)
            prior = output.acknowledged
            phase_started = monotonic()
            for item in islice(records, expected):
                event = item.measurement
                if event.device_id not in devices:
                    devices[event.device_id] = partition(event.device_id)
                p = devices[event.device_id]
                stamp_ms = distance_ms(event.event_time, schedule.start)
                if stamp_ms < last_event_ms[p] or schedule.cohort(event.event_time) != phase:
                    raise ValueError("generator violated a logical input phase or partition order")
                last_event_ms[p] = stamp_ms
                event_ranges.setdefault(p, [stamp_ms, stamp_ms])[1] = stamp_ms
                hashes[p].update(logical_record(event.device_id, phase, stamp_ms, event.device_type, dict(event.readings)))
                output.send(event.publish(datetime.now(UTC)), timeout_seconds=5)
                output.poll()
                generated += 1
                if generated % 50000 == 0:
                    log("backlog_preparation_progress", generated=generated, acknowledged=output.acknowledged)
            if output.client.flush(25) or output.acknowledged - prior != expected or not output.accepting:
                raise RuntimeError("unconfirmed backlog delivery at a logical phase boundary")
            phases[phase] = {"generated_total": expected, "acknowledged_total": output.acknowledged - prior,
                             "offsets": dict(next_offsets), "publication_seconds": monotonic() - phase_started}
    finally:
        output.finish()
    return {"phases": phases, "schedule_start": utc_timestamp(schedule.start),
            "measurement_start": utc_timestamp(schedule.measurement), "measurement_end": utc_timestamp(schedule.end),
            "logical_sha256_by_partition": {p: digest.hexdigest() for p, digest in enumerate(hashes)},
            "append_time_ms_by_partition": ack_ts_ms, "relative_event_ms_by_partition": event_ranges,
            "publication_seconds": monotonic() - started, "delivery": output.outcome(generated, monotonic() - started),
            "publisher_peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024}


def main() -> int:
    try:
        outcome = produce()
    except (OSError, ValueError, TimeoutError, RuntimeError) as error:
        log("backlog_preparation_error", error=str(error))
        return 1
    log("backlog_preparation_finished", **outcome)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

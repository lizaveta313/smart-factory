"""Exercise Stage 5A on a real JobManager, TaskManager, and Kafka broker."""

from base64 import b64decode
from collections import Counter
from collections.abc import Iterator
from datetime import datetime, timedelta
from itertools import islice
import json
import os
import time
from uuid import uuid4

import pytest

from processor.config import OffsetRange
from processor.models import epoch_ms
from producer.config import Config
from producer.generator import generate
from scripts.kafka_check import Compose, coordinates, inspect_records

from .flink_support import BASE, REJECTED, TOPIC, ends, event, inject, isolated_stack, job, poll, read, report, verify_rejections

pytestmark = [pytest.mark.docker, pytest.mark.skipif(
    os.getenv("RUN_FLINK_DOCKER_TESTS") != "1", reason="set RUN_FLINK_DOCKER_TESTS=1 for isolated Flink tests",
)]


@pytest.fixture
def stack() -> Iterator[Compose]:
    with isolated_stack("stage5a") as project:
        yield project


def test_bounded_control_dataset(stack: Compose) -> None:
    inject(stack, [(0, None, b"excluded before")])
    start = ends(stack, TOPIC)
    first_rejected = ends(stack, REJECTED)
    valid = [(part, *event(part, 1000)) for part in range(5)]
    valid += [(0, *event(0, -1000, readings={"temperature_c": 300, "vibration_mm_s": 0.5, "power_kw": 3.001}))]
    invalid = [
        ((5, b"\x00", b"\xff"), "invalid_encoding", "Kafka value is not UTF-8"),
        ((5, None, b"{" + b" " * 5000), "invalid_json", "Invalid or unsupported JSON document"),
        ((5, b"motor-001", None), "invalid_schema", "Kafka value is null"),
        ((5, *event(0, schema_version=2)), "unsupported_schema_version", "Unsupported schema_version"),
        ((5, None, event(0)[1]), "key_mismatch", "Kafka key must match device_id"),
        ((5, b"motor-999", event(0, device_id="motor-999")[1]), "unknown_device", "Device is outside the configured catalog"),
        ((5, *event(0, device_type="compressor")), "invalid_profile", "device_type does not match the catalog"),
        ((5, *event(0, event_time="1999-02-31T12:00:00.000Z")), "invalid_timestamp", "Expected valid UTC timestamps with milliseconds and Z"),
        ((5, b"motor-001", b""), "invalid_json", "Invalid or unsupported JSON document"),
    ]
    inject(stack, valid + [row for row, _, _ in invalid])
    end = ends(stack, TOPIC)
    inject(stack, [(0, None, b"excluded after")])
    source = read(stack, TOPIC, start, end)
    expected = {(TOPIC, 5, start[5] + i): (reason, detail) for i, (_, reason, detail) in enumerate(invalid)}
    with job(stack, "--offset-range", OffsetRange.table_option(start), OffsetRange.table_option(end), "--trace-valid") as flink:
        flink.wait("FINISHED")
        traces = flink.trace()
        valid_source = {coordinates(row): row for row in source if coordinates(row) not in expected}
        assert len(traces) == len(valid_source) == len(valid)
        assert {coordinates(row) for row in traces} == valid_source.keys()
        for trace in traces:
            original = valid_source[coordinates(trace)]
            data = json.loads(b64decode(original["value_base64"]))
            assert original["timestamp_type"] == 2 and trace["kafka_timestamp_ms"] == original["timestamp_ms"]
            assert (trace["key_base64"], trace["value_base64"]) == (original["key_base64"], original["value_base64"])
            assert trace["event_time_ms"] == trace["assigned_timestamp_ms"] == epoch_ms(datetime.fromisoformat(data["event_time"]))
            assert trace["published_at_ms"] == epoch_ms(datetime.fromisoformat(data["published_at"]))
            assert trace["readings_milli"] == {name: round(value * 1000) for name, value in data["readings"].items()}
            assert all(trace[field] == data[field] for field in ("event_id", "device_id", "device_type", "schema_version"))
        rejected = verify_rejections(read(stack, REJECTED, first_rejected, ends(stack, REJECTED)), source, expected)
        assert len(traces) + len(rejected) == len(source)
        report("flink-bounded", job_id=flink.id, state=flink.state(), start=start, end=end,
               valid=len(traces), invalid=len(rejected), log_append_times_match=True,
               reasons=Counter(row["reason"] for row in rejected), sample_valid=traces[0],
               sample_rejected=next(row for row in rejected if row["payload_base64"] is None))


def test_unbounded_live_simulator_and_rejected_sink(stack: Compose) -> None:
    start, rejected_start = ends(stack, TOPIC), ends(stack, REJECTED)
    with job(stack, "--validation-only") as flink:
        flink.wait("RUNNING")
        run_id = str(uuid4())
        env = {"DEVICE_COUNT": "20", "EVENTS_PER_SECOND": "100", "ANOMALY_PROBABILITY": "0.01",
               "LATE_EVENT_PROBABILITY": "0.02", "LATE_DELAY_MIN_MS": "1000", "LATE_DELAY_MAX_MS": "12000",
               "LATE_QUEUE_CAPACITY": "4096", "RUN_ID": run_id, "RANDOM_SEED": "42", "START_TIME_UTC": ""}
        options = [arg for key, value in env.items() for arg in ("-e", f"{key}={value}")]
        simulation = stack.run("run", "--rm", "--no-deps", "-T", *options, "kafka-producer", "--sink", "kafka", "--count", "1000", timeout=70)
        stats, = [json.loads(line) for line in simulation.stderr.splitlines() if '"kind":"finished"' in line]
        end = ends(stack, TOPIC)
        records = read(stack, TOPIC, start, end)
        summary, events = inspect_records(records)
        assert stats["acknowledged_total"] == stats["generated_total"] == len(records) == 1000
        origin = min(datetime.fromisoformat(data["event_time"]) for data in events.values())
        delayed = [plan for plan in islice(generate(Config.from_env(env, origin)), 1000) if plan.delay_ms is not None]
        assert len(delayed) == stats["delayed_total"] > 0
        assert all(datetime.fromisoformat(events[str(plan.measurement.event_id)]["published_at"])
                   - plan.measurement.event_time >= timedelta(milliseconds=plan.delay_ms - 3) for plan in delayed)
        counts = flink.counters((1000, 1000, 0))
        assert all(row["validate-records.valid_total"] > 0 for row in counts)
        sink = flink.vertex("valid-discard-sink")
        sink_metric = "valid-discard-sink__Writer.numRecordsIn"
        sink_counts = poll(lambda: [flink.metrics(sink, subtask, (sink_metric,)) for subtask in range(2)],
                           lambda rows: sum(row.get(sink_metric, -1) for row in rows) == 1000,
                           "discard sink records")
        assert ends(stack, REJECTED) == rejected_start
        report("flink-live-control-1000", job_id=flink.id, run_id=run_id, seed=42, start=start, end=end,
               state=flink.state(), partitions=summary["partitions"], delayed=len(delayed), anomalies=stats["anomalies_total"],
               counters=counts, sink_metrics=sink_counts, graph=flink.rest()["plan"]["nodes"])
        ack = inject(stack, [(0, *event(0)), (1, b"motor-001", b"\xff"), (1, None, None)])
        final = flink.counters((1003, 1001, 2))
        reject_end = poll(lambda: ends(stack, REJECTED), lambda offsets: sum(offsets.values()) == 2, "two Kafka rejections")
        polled = read(stack, TOPIC, end, ends(stack, TOPIC))
        expected = {(TOPIC, 1, end[1]): ("invalid_encoding", "Kafka value is not UTF-8"),
                    (TOPIC, 1, end[1] + 1): ("invalid_schema", "Kafka value is null")}
        assert {coordinates(row) for row in ack} == {coordinates(row) for row in polled}
        verify_rejections(read(stack, REJECTED, rejected_start, reject_end), polled, expected)
        last_append = max(row["timestamp_ms"] for row in polled)
        checkpoint = poll(lambda: flink.rest("/checkpoints")["latest"]["completed"],
                          lambda item: item is not None and item["trigger_timestamp"] >= last_append,
                          "checkpoint triggered after injected records")
        final_sink = poll(lambda: [flink.metrics(sink, subtask, (sink_metric,)) for subtask in range(2)],
                          lambda rows: sum(row.get(sink_metric, -1) for row in rows) == 1001,
                          "discard sink continues after injection")
        reason_names = ("validate-records.reject_invalid_encoding_total", "validate-records.reject_invalid_schema_total")
        vertex = flink.vertex("validate-records")
        reasons = poll(lambda: [flink.metrics(vertex, i, reason_names) for i in range(2)],
                       lambda rows: all(sum(r.get(name, 0) for r in rows) == 1 for name in reason_names), "reason counters")
        assert flink.state() == "RUNNING"
        report("flink-live-injection", job_id=flink.id, state=flink.state(), counters=final,
               reasons=reasons, validation_vertex=vertex, checkpoint=checkpoint["id"],
               checkpoint_trigger_ms=checkpoint["trigger_timestamp"], last_append_ms=last_append,
               sink_metrics=final_sink, rejected=len(expected))


def test_unbounded_watermarks_and_idleness(stack: Compose) -> None:
    low = epoch_ms(BASE) - 5001
    with job(stack, "--trace-valid") as flink:
        flink.wait("RUNNING")
        probe = flink.vertex("valid-probe")
        source = flink.vertex("Timestamps/Watermarks")
        metric = "currentInputWatermark"

        def watermarks() -> list[int | None]:
            return [flink.metrics(probe, subtask, (metric,)).get(metric) for subtask in range(2)]

        def expect(mark: int, label: str, timeout: int = 12) -> list[int | None]:
            return poll(watermarks, lambda values: values == [mark] * 2, label, timeout=timeout)

        inject(stack, [(0, *event(0)), (1, *event(1))])
        baseline = expect(low, "initial watermark on both active inputs")
        initial = flink.counters((2, 2, 0))
        assert [row["validate-records.valid_total"] for row in initial] == [1, 1]
        stamp = "2099-01-02T03:04:05.123Z"
        inject(stack, [(0, *event(0, event_time=stamp, published_at=stamp))])
        flink.counters((3, 2, 1))
        metric_name = "Timestamps/Watermarks.currentOutputWatermark"

        def operator_watermarks() -> list[int | None]:
            return [flink.metrics(source, i, (metric_name,)).get(metric_name) for i in range(2)]

        invalid_unchanged = expect(low, "invalid future value does not advance downstream watermark")
        invalid_operator = operator_watermarks()
        assert invalid_operator == [low, low]
        validation = flink.vertex("validate-records")
        reason = "validate-records.reject_invalid_timestamp_total"
        poll(lambda: sum(flink.metrics(validation, i, (reason,)).get(reason, 0) for i in range(2)),
             lambda count: count == 1, "future record rejected by timestamp validation")
        inject(stack, [(0, *event(0, 1000)), (1, *event(1, 10000))])
        idle_start = time.monotonic()
        per_operator = poll(operator_watermarks, lambda values: set(values) == {low + 1000, low + 10000},
                            "per-input output watermarks", timeout=10)
        two_active = expect(low + 1000, "minimum of unequal active input watermarks", timeout=10)
        time.sleep(7)
        inject(stack, [(1, *event(1, 12000))])
        after_idle = expect(low + 12000, "watermark advances after the other input idles", timeout=22)
        idle_wait = round(time.monotonic() - idle_start, 2)
        time.sleep(17)
        all_idle = expect(low + 12000, "watermark remains stable with both inputs idle")
        inject(stack, [(0, *event(0, 13000))])
        resumed = expect(low + 13000, "first idle input resumes")
        inject(stack, [(1, *event(1, 17000))])
        flink.counters((8, 7, 1))
        both_active = expect(low + 13000, "minimum after both inputs resume")
        inject(stack, [(0, *event(0, 18000))])
        final = expect(low + 17000, "minimum advances after previous low input catches up")
        flink.counters((9, 8, 1))
        assert flink.state() == "RUNNING"
        report("flink-watermarks", job_id=flink.id, probe=probe, metric=metric, source_metric=metric_name,
               baseline=baseline, invalid_unchanged=invalid_unchanged, invalid_operator=invalid_operator,
               per_operator=per_operator, two_active=two_active, idle_wait_s=idle_wait,
               after_idle=after_idle, all_idle=all_idle, resumed=resumed, both_active=both_active, final=final)

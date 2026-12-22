"""Verify Stage 5B against Kafka, Flink, and an independent batch oracle."""

from base64 import b64decode
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
import json
import os
import re
import subprocess
import time
from uuid import uuid4

import pytest

from processor.config import OffsetRange
from processor.models import epoch_ms
from producer.catalog import build_catalog
from scripts.kafka_check import Compose, coordinates, inspect_records

from .flink_support import BASE, REJECTED, TOPIC, Flink, ends, event, inject, isolated_stack, job, poll, read, report, verify_rejections
from .stream_reference import Event, oracle_anomalies, oracle_windows

pytestmark = [pytest.mark.docker, pytest.mark.skipif(
    os.getenv("RUN_STREAM_PROCESSING_DOCKER_TESTS") != "1",
    reason="set RUN_STREAM_PROCESSING_DOCKER_TESTS=1 for isolated Stage 5B tests",
)]

ALIGNED = 10_000 - epoch_ms(BASE) % 10_000
BASE_MS = epoch_ms(BASE) + ALIGNED
LATE_DETAIL = "event_time is at or behind current watermark"
TIMER_METRICS = {"tumbling_windows_total", "sliding_windows_total", "base_buckets_removed_total", "event_time_timers_total"}


@pytest.fixture
def stack() -> Iterator[Compose]:
    with isolated_stack("stage5b", DEVICE_COUNT="26", FLINK_KAFKA_GROUP_ID=f"stage5b-test-{uuid4().hex}") as project:
        yield project


def traces(flink: Flink, channel: str) -> list[dict]:
    return flink.trace(f"stage5b-{channel}")


def check_rows(actual: list[dict], expected: list[dict], key_fields: tuple[str, ...]) -> None:
    def index(rows: list[dict]) -> dict[tuple, dict]:
        values = {tuple(row[field] for field in key_fields): row for row in rows}
        assert len(values) == len(rows), f"Duplicate keys on {key_fields}"
        return values

    assert index(actual) == index(expected)


def check_results(flink: Flink, events: list[Event], *, devices: set[str] | None = None) -> dict[str, list[dict]]:
    result = {}
    for channel in ("latest", "tumbling", "sliding", "anomaly"):
        result[channel] = [row for row in traces(flink, channel) if devices is None or row["device_id"] in devices]
    latest_keys = ("device_id", "event_id", "event_time")
    anomaly_rows = oracle_anomalies(events)
    anomalous = {(row["device_id"], row["event_id"], row["event_time"]) for row in anomaly_rows}
    expected_latest = [
        {name: event[name] for name in (*latest_keys, "published_at", "readings")}
        | {"has_anomaly": tuple(event[name] for name in latest_keys) in anomalous}
        for event in events
    ]
    check_rows(result["latest"], expected_latest, latest_keys)
    for size, name in ((10, "tumbling"), (60, "sliding")):
        check_rows(result[name], oracle_windows(events, size), ("device_id", "window_kind", "window_start"))
    anomalies = []
    for row in result["anomaly"]:
        assert datetime.fromisoformat(row["detected_at"]).tzinfo == UTC
        anomalies.append({field: value for field, value in row.items() if field != "detected_at"})
    check_rows(anomalies, anomaly_rows, (*latest_keys, "sensor"))
    return result


def test_bounded_windows_and_profiles(stack: Compose) -> None:
    start = ends(stack, TOPIC)
    rows = []
    for bucket, count in enumerate((5, 11, 0, 13, 9, 4, 0, 0, 15)):
        for i in range(count):
            position = 9999 if i == count - 1 else i * 620
            for dev, device in enumerate(build_catalog(5)):
                # Exercise exact limits, below/above limits, multiple sensors, and weighted averages.
                readings = {}
                for j, sensor in enumerate(device.sensors):
                    low, high = sensor.minimum, sensor.maximum
                    readings[sensor.name] = (
                        float(low), float(high), round(low - 0.001, 3), round(high + 0.001, 3),
                        round((low + high) / 2 + j * 0.001, 3),
                    )[i % 5]
                if i == 2:
                    readings["temperature_c"] = -10.001
                rows.append((0, *event(dev, ALIGNED + bucket * 10_000 + position, readings=readings)))
    for i in range(0, len(rows), 80):
        inject(stack, rows[i:i + 80])
    end = ends(stack, TOPIC)
    with job(stack, "--offset-range", OffsetRange.table_option(start), OffsetRange.table_option(end),
             "--trace-results") as flink:
        flink.wait("FINISHED")
        input_events = [json.loads(payload) for _, _, payload in rows]
        outcomes = traces(flink, "outcome")
        assert len(outcomes) == len(rows) >= 250 and {row["outcome"] for row in outcomes} == {"accepted"}
        results = check_results(flink, input_events)
        assert sum(row["event_count"] for row in results["tumbling"]) == len(rows)
        assert sum(row["event_count"] for row in results["sliding"]) == 6 * len(rows)
        assert sum(ends(stack, REJECTED).values()) == 0
        report("stage5b-bounded", job_id=flink.id, state=flink.state(), valid=len(rows), offsets=end,
               counts={name: len(items) for name, items in results.items()},
               examples={name: items[0] for name, items in results.items()})


def metric_id(name: str) -> str:
    operator = "window-metrics" if name in TIMER_METRICS else "process-telemetry"
    return f"{operator}.{name}"


def keyed_metrics(flink: Flink, *names: str) -> list[dict[str, int]]:
    result: list[dict[str, int]] = [{}, {}]
    for operator in ("process-telemetry", "window-metrics"):
        keys = tuple(metric_id(name) for name in names if metric_id(name).startswith(operator + "."))
        if keys:
            vertex = flink.vertex(operator)
            for subtask, row in enumerate(result):
                row.update(flink.metrics(vertex, subtask, keys))
    return result


def keyed_totals(rows: list[dict[str, int]], names: tuple[str, ...]) -> tuple[int, ...]:
    return tuple(sum(row.get(metric_id(name), 0) for row in rows) for name in names)


def expect_keyed(flink: Flink, **expected: int) -> list[dict[str, int]]:
    names = tuple(expected)
    return poll(lambda: keyed_metrics(flink, *names),
                lambda rows: keyed_totals(rows, names) == tuple(expected.values()), str(expected))


def expect_watermark(flink: Flink, timestamp: int) -> list[int | None]:
    vertex = flink.vertex("process-telemetry")
    metric = "currentInputWatermark"
    return poll(lambda: [flink.metrics(vertex, i, (metric,)).get(metric) for i in range(2)],
                lambda values: all(value is not None and value >= timestamp for value in values),
                f"watermark >= {timestamp}")


def expect_trace(flink: Flink, count: int, channel: str = "outcome") -> list[dict]:
    return poll(lambda: traces(flink, channel), lambda rows: len(rows) >= count, f"{count} {channel} traces")


def decoded(rows: list[tuple[int, bytes, bytes]]) -> list[Event]:
    return [json.loads(payload) for _, _, payload in rows]


def wait_until(target_ms: int, max_wait_seconds: float) -> None:
    remaining = (target_ms - time.time_ns() // 1_000_000) / 1000
    assert remaining <= max_wait_seconds, f"Unexpected clock difference for target {target_ms}: {remaining:.3f}s"
    time.sleep(max(0, remaining))


def await_results(flink: Flink, events: list[Event], devices: set[str]) -> None:
    for channel, size in (("tumbling", 10), ("sliding", 60)):
        count = len(oracle_windows(events, size))
        poll(lambda: [row for row in traces(flink, channel) if row["device_id"] in devices],
             lambda rows: len(rows) >= count, f"{count} {channel} results")


def test_unbounded_cutoff_and_timer_cleanup(stack: Compose) -> None:
    start, rejected_start = ends(stack, TOPIC), ends(stack, REJECTED)
    with job(stack, "--trace-results") as flink:
        flink.wait("RUNNING")
        motor_readings = {"temperature_c": -7.001, "vibration_mm_s": 0.499, "power_kw": 12.001}
        first = [(0, *event(0, ALIGNED + 1000, readings=motor_readings)), (1, *event(1, ALIGNED + 1000))]
        main_devices = {row["device_id"] for row in decoded(first)}
        inject(stack, first)
        assert await_watermark_exact(flink, BASE_MS - 4001) == [BASE_MS - 4001] * 2
        initial = expect_keyed(flink, accepted_total=2, base_buckets_created_total=2,
                               event_time_timers_total=0, base_buckets_removed_total=0)
        assert traces(flink, "tumbling") == traces(flink, "sliding") == []

        inject(stack, [(partition, *event(20 + partition, ALIGNED + 15_000)) for partition in range(2)])
        await_watermark_exact(flink, BASE_MS + 9999)
        first_boundary = expect_keyed(flink, tumbling_windows_total=2, sliding_windows_total=2,
                                     event_time_timers_total=2, base_buckets_removed_total=0)
        inject(stack, [(partition, *event(20 + partition, ALIGNED + 65_000)) for partition in range(2)])
        cutoff = BASE_MS + 59_999
        watermarks = await_watermark_exact(flink, cutoff)
        jump = expect_keyed(flink, accepted_total=6, tumbling_windows_total=4, sliding_windows_total=22,
                            event_time_timers_total=22, base_buckets_created_total=6, base_buckets_removed_total=2)
        below = (0, *event(0, ALIGNED + 59_998, readings=motor_readings))
        equal_key, equal_payload = event(0, ALIGNED + 59_999, readings=motor_readings)
        equal = (0, equal_key, equal_payload + b" " * 4096)
        plus = (0, *event(0, ALIGNED + 60_000))
        later = (0, *event(0, ALIGNED + 60_004, readings=motor_readings))
        test_rows = [below, equal, later, plus, first[0], equal]
        ack = inject(stack, test_rows + [(0, None, b"\xff")])
        classified = {coordinates(row): row for row in expect_trace(flink, 12)}
        observed = [classified[coordinates(row)] for row in ack[:-1]]
        assert [row["outcome"] for row in observed] == ["too_late", "too_late", "accepted", "accepted", "duplicate", "duplicate"]
        assert [row["timestamp_ms"] - row["watermark_ms"] for row in observed[:4]] == [-1, 0, 5, 1]
        validation = flink.counters((13, 12, 1))
        metrics = expect_keyed(flink, accepted_total=8, duplicate_total=2, too_late_total=2,
                               latest_updates_total=8, anomaly_events_total=2, anomaly_records_total=6)
        kafka_end = poll(lambda: ends(stack, REJECTED), lambda offsets: sum(offsets.values()) == 3, "merged Kafka rejects")
        source = read(stack, TOPIC, start, ends(stack, TOPIC))
        expected = {coordinates(row): ("too_late", LATE_DETAIL) for row in ack[:2]}
        expected[coordinates(ack[-1])] = ("invalid_encoding", "Kafka value is not UTF-8")
        rejects = verify_rejections(read(stack, REJECTED, rejected_start, kafka_end), source, expected)
        for row in rejects:
            if row["reason"] == "too_late":
                observation = classified[coordinates(row)]
                assert (row["event_id"], row["device_id"]) == (observation["event_id"], observation["device_id"])
        assert [row["truncated"] for row in sorted(rejects, key=lambda row: row["offset"])] == [False, True, False]

        inject(stack, [(partition, *event(20 + partition, ALIGNED + 125_000)) for partition in range(2)])
        await_watermark_exact(flink, BASE_MS + 119_999)
        cleaned = expect_keyed(flink, accepted_total=10, base_buckets_created_total=9, base_buckets_removed_total=7)
        timers = poll(lambda: [row for row in traces(flink, "timer") if row["device_id"] in main_devices],
                      lambda rows: len(rows) >= 18, "timer trace after accumulator cleanup")
        assert len(timers) == len({(row["device_id"], row["timer_ms"]) for row in timers}) == 18
        assert {(row["device_id"], row["removed_start_ms"], row["timer_ms"]) for row in timers if row["removed"]} == {
            ("motor-001", BASE_MS, BASE_MS + 59_999), ("pump-001", BASE_MS, BASE_MS + 59_999),
            ("motor-001", BASE_MS + 60_000, BASE_MS + 119_999),
        }
        accepted = decoded(first + [later, plus])
        await_results(flink, accepted, main_devices)
        results = check_results(flink, accepted, devices=main_devices)
        assert flink.state() == "RUNNING"
        report("stage5b-cutoff", job_id=flink.id, watermarks=watermarks, outcomes=observed, validation=validation,
               metrics=metrics, initial=initial, first_boundary=first_boundary, jump=jump, cleaned=cleaned,
               rejected=[{k: v for k, v in row.items() if k != "payload_base64"} for row in rejects],
               counts={name: len(items) for name, items in results.items()})


def await_watermark_exact(flink: Flink, timestamp: int) -> list[int | None]:
    watermarks = expect_watermark(flink, timestamp)
    assert watermarks == [timestamp] * 2
    return watermarks


def test_managed_dedup_ttl() -> None:
    ttl = 12_000
    with isolated_stack("stage5b", FLINK_DEDUP_TTL_MS=str(ttl)) as stack, job(stack, "--trace-results") as flink:
        flink.wait("RUNNING")
        abnormal = {"temperature_c": 81, "vibration_mm_s": 1, "power_kw": 10}
        original = (0, *event(0, ALIGNED + 1000, readings=abnormal))
        original_id = decoded([original])[0]["event_id"]
        same_id_other_key = (0, *event(1, ALIGNED + 1000, event_id=original_id))
        inject(stack, [original, same_id_other_key])
        initial = expect_trace(flink, 2)
        assert {row["outcome"] for row in initial} == {"accepted"}
        first_time = next(row["processing_time_ms"] for row in initial if row["device_id"] == "motor-001")
        changed_payload = (0, *event(0, ALIGNED + 1000, readings=abnormal | {"temperature_c": 82}))
        wait_until(first_time + 6000, 7)
        duplicate_ack, = inject(stack, [changed_payload])
        duplicate = next(row for row in expect_trace(flink, 3) if coordinates(row) == coordinates(duplicate_ack))
        assert duplicate["outcome"] == "duplicate"
        before_expiry = expect_keyed(flink, accepted_total=2, duplicate_total=1, latest_updates_total=2,
                                     anomaly_events_total=1, anomaly_records_total=1)
        wait_until(first_time + ttl + 500, 13)
        replay_ack, = inject(stack, [original])
        replay = next(row for row in expect_trace(flink, 4) if coordinates(row) == coordinates(replay_ack))
        assert replay["outcome"] == "accepted" and replay["timestamp_ms"] > replay["watermark_ms"]
        assert 0 < duplicate["processing_time_ms"] - first_time < ttl
        assert replay["processing_time_ms"] - first_time >= ttl
        assert replay["processing_time_ms"] - duplicate["processing_time_ms"] < ttl
        after_expiry = expect_keyed(flink, accepted_total=3, duplicate_total=1, latest_updates_total=3,
                                    anomaly_events_total=2, anomaly_records_total=2, too_late_total=0)
        inject(stack, [(partition, *event(10 + partition, ALIGNED + 65_000)) for partition in range(2)])
        await_watermark_exact(flink, BASE_MS + 59_999)
        events = decoded([original, same_id_other_key, original])
        devices = {row["device_id"] for row in events}
        await_results(flink, events, devices)
        for channel, size in (("tumbling", 10), ("sliding", 60)):
            actual = [row for row in traces(flink, channel) if row["device_id"] in devices]
            check_rows(actual, oracle_windows(events, size), ("device_id", "window_kind", "window_start"))
        actual = [row for row in traces(flink, "latest") if row["device_id"] in devices]
        assert len(actual) == 3 and sum(row["readings"].get("temperature_c") == 81 for row in actual) == 2
        anomalies = traces(flink, "anomaly")
        assert len(anomalies) == 2 and all(row["value"] == 81 for row in anomalies)
        assert sum(ends(stack, REJECTED).values()) == 0
        report("stage5b-ttl", job_id=flink.id, ttl_ms=ttl, first_ms=first_time, duplicate=duplicate, replay=replay,
               before_expiry=before_expiry, after_expiry=after_expiry, cross_key_accepted=True)


def sample_resources(stack: Compose, delay: float = 0) -> dict:
    time.sleep(delay)
    sample_ms = time.time_ns() // 1_000_000
    try:
        ids = stack.run("ps", "-q", "kafka", "jobmanager", "taskmanager", timeout=10).stdout.split()
        assert len(ids) == 3
        result = subprocess.run(("docker", "stats", "--no-stream", "--format", "{{json .}}", *ids),
                                capture_output=True, text=True, timeout=15)
    except (subprocess.TimeoutExpired, RuntimeError) as error:
        return {"timestamp_ms": sample_ms, "error": str(error)}
    if result.returncode:
        return {"timestamp_ms": sample_ms, "error": result.stderr.strip()}
    return {"timestamp_ms": sample_ms, "containers": [json.loads(line) for line in result.stdout.splitlines()]}


def test_live_simulator_full_window_reconciliation(stack: Compose) -> None:
    start, rejected_start = ends(stack, TOPIC), ends(stack, REJECTED)
    with job(stack, "--trace-results") as flink:
        flink.wait("RUNNING")
        run_id = str(uuid4())
        settings = {
            "DEVICE_COUNT": "20", "EVENTS_PER_SECOND": "100", "RANDOM_SEED": "42", "RUN_ID": run_id,
            "ANOMALY_PROBABILITY": "0.01", "LATE_EVENT_PROBABILITY": "0.02", "START_TIME_UTC": "",
            "LATE_DELAY_MIN_MS": "1000", "LATE_DELAY_MAX_MS": "12000", "LATE_QUEUE_CAPACITY": "4096",
        }
        options = [arg for key, value in settings.items() for arg in ("-e", f"{key}={value}")]
        with ThreadPoolExecutor(max_workers=1) as executor:
            samples = executor.submit(sample_resources, stack, 5)
            simulated = stack.run("run", "--rm", "--no-deps", "-T", *options,
                                  "kafka-producer", "--sink", "kafka", "--count", "1000", timeout=70)
            resources_during_production = samples.result(timeout=30)
        stats, = [json.loads(line) for line in simulated.stderr.splitlines() if '"kind":"finished"' in line]
        end = ends(stack, TOPIC)
        source = read(stack, TOPIC, start, end)
        summary, _ = inspect_records(source)
        assert stats["acknowledged_total"] == stats["generated_total"] == len(source) == 1000
        by_coordinate = {coordinates(row): json.loads(b64decode(row["value_base64"])) for row in source}
        outcomes = expect_trace(flink, len(source))
        assert len(outcomes) == len(source) and {coordinates(row) for row in outcomes} == by_coordinate.keys()
        accepted, expected_rejects = [], {}
        for outcome in outcomes:
            coord = coordinates(outcome)
            data = by_coordinate[coord]
            assert outcome["event_id"] == data["event_id"] and outcome["device_id"] == data["device_id"]
            assert outcome["timestamp_ms"] == epoch_ms(datetime.fromisoformat(data["event_time"]))
            if outcome["timestamp_ms"] > outcome["watermark_ms"]:
                assert outcome["outcome"] == "accepted"
                accepted.append(data)
            else:
                assert outcome["outcome"] == "too_late"
                expected_rejects[coord] = ("too_late", LATE_DETAIL)
        expected_anomalies = oracle_anomalies(accepted)
        anomaly_events = len({row["event_id"] for row in expected_anomalies})
        validation = flink.counters((1000, 1000, 0))
        metrics = expect_keyed(flink, duplicate_total=0, too_late_total=len(expected_rejects), accepted_total=len(accepted),
                               latest_updates_total=len(accepted), anomaly_events_total=anomaly_events,
                               anomaly_records_total=len(expected_anomalies))
        assert all(row.get("process-telemetry.accepted_total", 0) > 0 for row in metrics)
        rejected_end = poll(lambda: ends(stack, REJECTED),
                            lambda offsets: sum(offsets[p] - rejected_start[p] for p in offsets) == len(expected_rejects),
                            "Kafka rejections for the simulator cohort")
        verify_rejections(read(stack, REJECTED, rejected_start, rejected_end), source, expected_rejects)

        # Publish one current-time record per partition, using six devices outside the simulator cohort.
        last_main_timer = max(epoch_ms(datetime.fromisoformat(row["window_end"])) - 1
                              for row in oracle_windows(accepted, 60))
        tail_ms = last_main_timer + 5001
        wait_until(tail_ms, 75)
        tail_ms = max(tail_ms, time.time_ns() // 1_000_000)
        tail_ack = inject(stack, [(partition, *event(20 + partition, tail_ms - epoch_ms(BASE))) for partition in range(6)])
        observed_watermarks = expect_watermark(flink, last_main_timer)
        final_validation = flink.counters((1006, 1006, 0))
        devices = set(summary["devices"])
        await_results(flink, accepted, devices)
        results = check_results(flink, accepted, devices=devices)
        final_metrics = expect_keyed(flink, accepted_total=len(accepted) + 6, too_late_total=len(expected_rejects),
                                     latest_updates_total=len(accepted) + 6, tumbling_windows_total=len(results["tumbling"]),
                                     sliding_windows_total=len(results["sliding"]), event_time_timers_total=len(results["sliding"]),
                                     base_buckets_created_total=len(results["tumbling"]) + 6,
                                     base_buckets_removed_total=len(results["tumbling"]))
        assert sum(row["event_count"] for row in results["tumbling"]) == len(accepted)
        assert sum(row["event_count"] for row in results["sliding"]) == 6 * len(accepted)
        all_outcomes = expect_trace(flink, 1006)
        assert {coordinates(row) for row in all_outcomes if row["device_id"] not in devices} == {
            coordinates(row) for row in tail_ack
        }
        assert ends(stack, REJECTED) == rejected_end
        checkpoint = poll(lambda: flink.rest("/checkpoints"),
                          lambda data: data["latest"]["completed"] is not None
                          and data["latest"]["completed"]["trigger_timestamp"] >= tail_ms,
                          "completed checkpoint triggered after the tail publication")
        times = [row["processing_time_ms"] for row in outcomes]
        elapsed_ms = max(times) - min(times)
        assert elapsed_ms > 0 and flink.state() == "RUNNING"
        report("stage5b-live", job_id=flink.id, state=flink.state(), run_id=run_id, producer=stats,
               start=start, end=end, partitions=summary["partitions"], validation=validation, metrics=metrics,
               final_validation=final_validation, final_metrics=final_metrics, rejected=len(expected_rejects),
               counts={name: len(items) for name, items in results.items()}, watermark=observed_watermarks,
               target_watermark=last_main_timer, tail_offsets=tail_ack, processing_span_ms=elapsed_ms,
               accepted_per_second_observed=round(len(accepted) * 1000 / elapsed_ms, 2),
               checkpoint_counts=checkpoint["counts"], latest_checkpoint=checkpoint["latest"]["completed"],
               latest_failed_checkpoint=checkpoint["latest"]["failed"],
               resources_during_production=resources_during_production, resources_after_drain=sample_resources(stack),
               graph=flink.rest()["plan"]["nodes"])


def test_production_launcher_and_discard_sinks(stack: Compose) -> None:
    command = ("bash", "scripts/flinkctl.sh", "--env-file", str(stack.env_file), "-p", stack.project,
               "--", "fresh", "--technical-sinks")
    env = os.environ | stack.settings | {"COMPOSE_PROJECT_NAME": stack.project}
    first = subprocess.run(command, env=env, capture_output=True, text=True, timeout=110)
    match = re.search(r"Job has been submitted with JobID ([a-f0-9]{32})", first.stdout)
    assert first.returncode == 0 and match is not None, (first.stdout, first.stderr)
    with job(stack, job_id=match[1]) as flink:
        flink.wait("RUNNING")
        second = subprocess.run(command, env=env, capture_output=True, text=True, timeout=75)
        assert second.returncode != 0 and "active job named smart-factory-streaming already exists" in second.stderr
        motor = {"temperature_c": 81, "vibration_mm_s": 1, "power_kw": 8}
        inject(stack, [(0, *event(0, ALIGNED + 1000, readings=motor)), (1, *event(1, ALIGNED + 1000))])
        await_watermark_exact(flink, BASE_MS - 4001)
        inject(stack, [(partition, *event(20 + partition, ALIGNED + 65_000)) for partition in range(2)])
        await_watermark_exact(flink, BASE_MS + 59_999)
        sink_counts = {}
        for name, expected in (("latest", 4), ("anomaly", 1), ("tumbling", 2), ("sliding", 12)):
            operator = f"{name}-discard-sink"
            vertex = flink.vertex(operator)
            metric = f"{operator}__Writer.numRecordsIn"
            counts = poll(lambda: [flink.metrics(vertex, i, (metric,)) for i in range(2)],
                          lambda observed: sum(row.get(metric, 0) for row in observed) == expected, operator)
            sink_counts[name] = counts
        assert traces(flink, "latest") == traces(flink, "outcome") == []
        report("stage5b-launcher", job_id=flink.id, state=flink.state(), duplicate_submission_blocked=True,
               sink_metrics=sink_counts, graph=flink.rest()["plan"]["nodes"])

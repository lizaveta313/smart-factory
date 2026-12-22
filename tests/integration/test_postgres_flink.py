"""Verify the real Flink JDBC graph with deterministic input, recovery and replay."""

from base64 import b64decode
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import NAMESPACE_URL, uuid4, uuid5

import pytest

from processor.config import OffsetRange
from processor.models import epoch_ms
from producer.catalog import build_catalog
from scripts.kafka_check import coordinates

from .flink_support import BASE, TOPIC, ends, event, inject, job, poll, read
from .postgres_support import actual_analytics, compare_analytics, db_command, decode, expected_analytics, rows, scalar, stage6_stack
from .recovery_support import ALIGNED, MANUAL_INTERVAL, Recovery, Record, batch, tail

pytestmark = [pytest.mark.docker, pytest.mark.skipif(
    os.getenv("RUN_POSTGRES_DOCKER_TESTS") != "1", reason="set RUN_POSTGRES_DOCKER_TESTS=1",
)]
MANUAL = {"FLINK_CHECKPOINT_INTERVAL_MS": MANUAL_INTERVAL, "FLINK_CHECKPOINT_MIN_PAUSE_MS": MANUAL_INTERVAL}


def bounded_records() -> list[Record]:
    data = []
    for interval, count in enumerate((5, 11, 0, 13, 9, 4, 0, 0, 15)):
        for i in [1, 0, *range(2, count)] if count else []:
            position = 9999 if i == count - 1 else i * 620
            for index, device in enumerate(build_catalog(5)):
                readings = {sensor.name: (
                    sensor.minimum, sensor.maximum, round(sensor.minimum - 0.001, 3),
                    round(sensor.maximum + 0.001, 3), round((sensor.minimum + sensor.maximum) / 2, 3),
                )[i % 5] for sensor in device.sensors}
                if i == 2:
                    readings["temperature_c"] = -10.001
                data.append((0, *event(index, ALIGNED + interval * 10000 + position, readings=readings)))
    return data


def await_analytics(test: Recovery, source: list[dict]) -> dict[str, list[dict]]:
    expected = expected_analytics(source)
    devices = {event["device_id"] for event in source}
    actual = poll(lambda: actual_analytics(test.stack, devices),
                  lambda observed: all(len(observed[name]) == len(data) for name, data in expected.items()),
                  "JDBC output row counts", timeout=50)
    compare_analytics(actual, expected)
    return actual


def await_latest(test: Recovery, events: list[dict]) -> None:
    expected = expected_analytics(events)["equipment_latest"]
    current = {row["device_id"]: row["event_id"] for row in expected}
    poll(lambda: {row["device_id"]: row["event_id"] for row in rows(test.stack, "SELECT device_id,event_id FROM equipment_latest")},
         lambda observed: all(observed.get(device) == event for device, event in current.items()), "latest JDBC versions")


def test_bounded_jdbc_types_windows_and_replay(tmp_path: Path) -> None:
    with stage6_stack(tmp_path, JDBC_BATCH_SIZE="500", JDBC_BATCH_INTERVAL_MS="5000") as test:
        stack = test.stack
        db_command(stack)
        start = ends(stack, TOPIC)
        source = bounded_records()
        stamp = ALIGNED + 8 * 10_000 + 9999
        ids = ["00000000-0000-5000-8000-000000000001", "ffffffff-ffff-5fff-bfff-ffffffffffff"]
        high = (0, *event(0, stamp, event_id=ids[1], readings={"temperature_c": -21.001, "vibration_mm_s": 1.0, "power_kw": 4}))
        low = (0, *event(0, stamp, event_id=ids[0]))
        late_arrival = (0, *event(0, stamp - 1, event_id=str(uuid5(NAMESPACE_URL, "latest-out-of-order"))))
        early = "0001-01-01T00:00:00.001Z"
        source[0:0] = [(0, None, b"\xff"), (0, *event(5, 0, event_time=early, published_at=early))]
        source += [high, low, late_arrival, high, high]
        for offset in range(0, len(source), 80):
            inject(stack, source[offset:offset + 80])
        end = ends(stack, TOPIC)
        args = ("--offset-range", OffsetRange.table_option(start), OffsetRange.table_option(end), "--trace-results")
        expected_events = decode(source[2:-2])
        with job(stack, *args) as flink:
            flink.wait("FINISHED")
            outcomes = Counter(row["outcome"] for row in flink.trace("stage5b-outcome"))
            assert outcomes == {"accepted": len(expected_events) + 1, "duplicate": 2}
            assert scalar(stack, "SELECT event_time FROM equipment_latest WHERE device_id='motor-002'") == "0001-01-01 00:00:00.001+00"
            assert scalar(stack, """
                SELECT extract(epoch FROM min(window_start))::bigint FROM window_aggregates WHERE device_id='motor-002'
            """) == "-62135596850"
            initial = await_analytics(test, expected_events)
            actual_latest = {row["device_id"]: row for row in initial["equipment_latest"]}
            assert actual_latest["motor-001"]["event_id"] == ids[1] and actual_latest["motor-001"]["has_anomaly"]
            test.evidence.update(first_job=flink.id, outcomes=outcomes, validation_input=len(source))
        with job(stack, *args) as flink:
            flink.wait("FINISHED")
            assert await_analytics(test, expected_events) == initial
            assert scalar(stack, "SELECT count(*) FROM window_result_conflicts") == "0"
            test.evidence.update(replay_job=flink.id, verified_rows={name: len(data) for name, data in initial.items()},
                                 maximum_latest=actual_latest["motor-001"])


def test_restored_watermark_reopens_cleaned_window(tmp_path: Path) -> None:
    with stage6_stack(tmp_path, **MANUAL) as test:
        stack = test.stack
        db_command(stack)
        first = test.start()
        original = [(0, *event(0, ALIGNED + time_ms)) for time_ms in (1000, 2000)]
        test.outcomes(inject(stack, original))
        test.outcomes(inject(stack, tail()))
        poll(lambda: test.trace("timer"), lambda data: any(row["device_id"] == "motor-001" and row["removed"] for row in data),
             "cleanup of the original base accumulator")
        persisted = await_analytics(test, decode(original))
        snapshot = test.cli("stop", first)
        assert snapshot["state"] == "FINISHED"
        restore = test.start(snapshot=snapshot["path"])
        restored_state = test.api.checkpoints(restore)["latest"]["restored"]
        assert test.vertex(first)["id"] == test.vertex(restore)["id"]
        prior, _ = test.traces()
        reopened = [(0, *event(0, ALIGNED + 3000, readings={"temperature_c": -12, "vibration_mm_s": 1, "power_kw": 8}))]
        reopened_outcome, = test.outcomes(inject(stack, reopened), prior)
        assert reopened_outcome["outcome"] == "accepted"
        assert reopened_outcome["watermark_ms"] < reopened_outcome["timestamp_ms"]
        test.outcomes(inject(stack, tail(100_000)), prior)
        variants = poll(lambda: rows(stack,
            "SELECT * FROM window_result_conflicts WHERE device_id='motor-001' ORDER BY window_kind,window_start"),
            lambda data: len(data) == 7, "one conflict per historical tumbling or sliding window")
        assert all(conflict["incoming_event_count"] == 1 for conflict in variants)
        after = poll(lambda: actual_analytics(stack, {"motor-001"}),
                     lambda data: len(data["anomalies"]) == 1, "reopened event anomaly commit")
        assert after["window_aggregates"] == persisted["window_aggregates"]
        assert after["equipment_latest"][0]["event_id"] == decode(reopened)[0]["event_id"]
        old = [(0, *event(0, ALIGNED + 4000, readings={"temperature_c": -40, "vibration_mm_s": 1, "power_kw": 8}))]
        test.watermark(restore, epoch_ms(datetime.fromisoformat(decode(old)[0]["event_time"])))
        assert test.outcomes(inject(stack, old), prior)[0]["outcome"] == "too_late"
        assert actual_analytics(stack, {"motor-001"}) == after and len(after["anomalies"]) == 1
        assert max(row["attempt"] for row in test.attempts(restore)) == 0
        test.evidence.update(snapshot=snapshot, restored_state=restored_state, accepted_after_restore=reopened_outcome,
                             canonical=next(row for row in persisted["window_aggregates"] if row["window_kind"] == "tumbling_10s"),
                             conflict=next(row for row in variants if row["window_kind"] == "tumbling_10s"),
                             conflict_count=len(variants), checkpoint=test.checkpoint(restore))


def test_taskmanager_recovery_and_rescaling(tmp_path: Path) -> None:
    with stage6_stack(tmp_path, FLINK_TASK_SLOTS="4", **MANUAL) as test:
        stack = test.stack
        db_command(stack)
        running = test.start()
        a, b, c, d = (batch(delta, count=5) for delta in (1000, 2000, 3000, 4000))
        c, d = c[1:], d[1:]
        phase_a = inject(stack, a)
        test.outcomes(phase_a)
        await_latest(test, decode(a))
        checkpoint = test.checkpoint(running)
        cut = ends(stack, TOPIC)
        test.group_offsets({partition: offset for partition, offset in cut.items() if offset})
        phase_b = inject(stack, b)
        test.outcomes(phase_b)
        await_latest(test, decode(b))
        expected_motor = expected_analytics([row for row in decode(a + b) if row["device_id"] == "motor-001"])
        initial_b = poll(lambda: actual_analytics(stack, {"motor-001"}),
                         lambda output: len(output["anomalies"]) == len(expected_motor["anomalies"]),
                         "B anomaly commits for motor-001")
        before, _ = test.traces()
        failed_at = time.monotonic()
        stack.run("kill", "-s", "SIGKILL", "taskmanager")
        poll(lambda: test.api.request("overview"), lambda value: value["taskmanagers"] == 0, "TaskManager removal", timeout=75)
        phase_c = inject(stack, c)
        stack.run("start", "taskmanager")
        test.api.wait_state(running, "RUNNING")
        seconds = round(time.monotonic() - failed_at, 3)
        restored = test.api.checkpoints(running)["latest"]["restored"]
        assert restored["id"] == checkpoint["id"] and min(item["attempt"] for item in test.attempts(running)) >= 1
        replayed = test.outcomes(phase_b + phase_c, before)
        assert {item["outcome"] for item in replayed} == {"accepted"}
        assert {coordinates(item) for item in test.trace("outcome", before)} == {
            coordinates(item) for item in phase_b + phase_c
        }
        phase_d = test.outcomes(inject(stack, d + [a[0]]), before)
        assert [outcome["outcome"] for outcome in phase_d] == ["accepted"] * len(d) + ["duplicate"]
        test.outcomes(inject(stack, tail()), before)
        actual = await_analytics(test, decode(a + b + c + d))
        assert [row for row in actual["equipment_latest"] if row["device_id"] == "motor-001"] == initial_b["equipment_latest"]
        assert [row for row in actual["anomalies"] if row["device_id"] == "motor-001"] == initial_b["anomalies"]
        assert scalar(stack, "SELECT count(*) FROM window_result_conflicts") == "0"
        checkpoint_after = test.checkpoint(running)
        assert checkpoint_after["id"] > checkpoint["id"]
        snapshot = test.cli("stop", running)["path"]
        rescaled = test.start(4, snapshot=snapshot)
        restored_rescaled = test.api.checkpoints(rescaled)["latest"]["restored"]
        assert test.vertex(rescaled)["id"] == test.vertex(running)["id"]
        assert test.vertex(rescaled)["parallelism"] == 4 and test.vertex(rescaled)["maxParallelism"] == 128
        after, _ = test.traces()
        added = batch(101_000, count=5)
        test.outcomes(inject(stack, added), after)
        test.outcomes(inject(stack, tail(181_000)), after)
        final = await_analytics(test, decode(a + b + c + d + added))
        test.evidence.update(checkpoint_cut=cut, checkpoint_before=checkpoint, checkpoint_after=checkpoint_after,
                             restored=restored, taskmanager_recovery_s=seconds, replayed=len(replayed),
                             replay_preserved_motor=initial_b, rescaled_restored=restored_rescaled,
                             checkpoint_rescaled=test.checkpoint(rescaled), reconciled={name: len(data) for name, data in final.items()})


def test_restore_from_stage5_technical_graph(tmp_path: Path) -> None:
    with stage6_stack(tmp_path, **MANUAL) as test:
        stack = test.stack
        db_command(stack)
        technical = Recovery(stack, test.directory, stage="stage5c")
        old = technical.start()
        a = batch(1000, count=5)
        technical.outcomes(inject(stack, a))
        technical.checkpoint(old)
        snapshot = technical.cli("stop", old)["path"]
        assert scalar(stack, "SELECT count(*) FROM equipment_latest") == "0"
        new = test.start(snapshot=snapshot)
        assert technical.vertex(old)["id"] == test.vertex(new)["id"]
        assert test.api.checkpoints(new)["latest"]["restored"]["external_path"]
        assert scalar(stack, "SELECT count(*) FROM equipment_latest") == "0"
        prior, _ = test.traces()
        b = batch(2000, count=3)
        outcomes = test.outcomes(inject(stack, b + [a[0]]), prior)
        assert [row["outcome"] for row in outcomes] == ["accepted"] * len(b) + ["duplicate"]
        test.outcomes(inject(stack, tail()), prior)
        expected = expected_analytics(decode(a + b))
        post_start = expected_analytics(decode(b))
        expected["equipment_latest"] = post_start["equipment_latest"]
        expected["anomalies"] = post_start["anomalies"]
        devices = {row["device_id"] for row in decode(a)}
        actual = poll(lambda: actual_analytics(stack, devices),
                      lambda data: all(len(data[name]) == len(items) for name, items in expected.items()), "post-cut rows")
        counts = compare_analytics(actual, expected)
        test.evidence.update(technical_job=old, technical_snapshot=snapshot,
                             restored=test.api.checkpoints(new)["latest"]["restored"], counts=counts)


def test_postgres_outage_recovers_jdbc(tmp_path: Path) -> None:
    with stage6_stack(tmp_path, **MANUAL) as test:
        stack = test.stack
        db_command(stack)
        active = test.start()
        a, b = batch(1000, count=5), batch(2000, count=5)
        test.outcomes(inject(stack, a))
        await_latest(test, decode(a))
        before_failure = test.checkpoint(active)
        fault = time.monotonic()
        stack.run("stop", "postgres")
        offsets = inject(stack, b)

        def db_failures() -> list[str]:
            log = stack.run("logs", "--no-color", "--tail=260", "taskmanager").stdout
            return [line for line in log.splitlines() if "JDBC executeBatch error" in line or "SocketTimeoutException" in line]

        errors = poll(db_failures, bool, "JDBC batch error in TaskManager logs", timeout=40)
        error_time = round(time.monotonic() - fault, 3)
        if test.api.job(active)["state"] == "RUNNING":
            # The async flush error is propagated by the next sink invocation or checkpoint.
            test.api.request(f"jobs/{active}/checkpoints", "POST", {"checkpointType": "FULL"})
        exception = poll(
            lambda: test.api.request(f"jobs/{active}/exceptions"),
            lambda data: "SQLException" in json.dumps(data) or "PSQLException" in json.dumps(data),
            "JDBC error propagated to Flink", timeout=65,
        )
        stack.run("up", "-d", "--wait", "--wait-timeout", "65", "postgres", timeout=75)
        state = poll(lambda: test.api.job(active),
                     lambda data: (data["state"] == "RUNNING" and all(
                         node["tasks"].get("RUNNING", 0) == node["parallelism"] for node in data["vertices"]
                     )) or data["state"] == "FAILED", "JDBC recovery or exhausted restart budget", timeout=100)
        automatic = state["state"] == "RUNNING"
        if not automatic:
            active = test.start(snapshot=before_failure["external_path"])
        restored = test.api.checkpoints(active)["latest"]["restored"]
        assert restored["id"] == before_failure["id"]
        await_latest(test, decode(b))
        recovered_at = round(time.monotonic() - fault, 3)
        test.watermark(active, epoch_ms(datetime.fromisoformat(decode(b)[0]["event_time"])) - 5001)
        prior, _ = test.traces()
        test.outcomes(inject(stack, tail()), prior)
        output = await_analytics(test, decode(a + b))
        test.evidence.update(fault_to_visible_error_s=error_time, fault_to_reconciled_latest_s=recovered_at,
                             automatic=automatic, checkpoint_before=before_failure, pg_exception=exception,
                             jdbc_error_log_samples=errors + db_failures(), restored=restored, outage_records=offsets,
                             checkpoint_after=test.checkpoint(active), rows={name: len(items) for name, items in output.items()})


def test_live_simulator_postgres_reconciliation(tmp_path: Path) -> None:
    with stage6_stack(tmp_path) as test:
        stack = test.stack
        db_command(stack)
        active = test.start()
        start = ends(stack, TOPIC)
        run_id = str(uuid4())
        settings = {
            "DEVICE_COUNT": "20", "EVENTS_PER_SECOND": "100", "RANDOM_SEED": "42", "RUN_ID": run_id,
            "ANOMALY_PROBABILITY": "0.01", "LATE_EVENT_PROBABILITY": "0.02", "START_TIME_UTC": "",
            "LATE_DELAY_MIN_MS": "1000", "LATE_DELAY_MAX_MS": "12000",
        }
        options = [arg for key, value in settings.items() for arg in ("-e", f"{key}={value}")]
        containers = stack.run("ps", "-q", "kafka", "jobmanager", "taskmanager", "postgres").stdout.split()
        with ThreadPoolExecutor(max_workers=1) as pool:
            producer = pool.submit(stack.run, "run", "--rm", "--no-deps", "-T", *options, "kafka-producer",
                                   "--sink", "kafka", "--count", "1000", timeout=70)
            time.sleep(3)
            resources = subprocess.run(("docker", "stats", "--no-stream", "--format", "{{json .}}", *containers),
                                       text=True, capture_output=True, timeout=16, check=False)
            result = producer.result(timeout=70)
        stats, = [json.loads(line) for line in result.stderr.splitlines() if '"kind":"finished"' in line]
        end = ends(stack, TOPIC)
        records = read(stack, TOPIC, start, end)
        assert len(records) == stats["generated_total"] == stats["acknowledged_total"] == 1000
        by_coord = {coordinates(row): json.loads(b64decode(row["value_base64"])) for row in records}
        outcomes = test.outcomes(records)
        expected = []
        for outcome in outcomes:
            source = by_coord[coordinates(outcome)]
            event_ms = epoch_ms(datetime.fromisoformat(source["event_time"]))
            assert outcome["event_id"] == source["event_id"] and outcome["timestamp_ms"] == event_ms
            if event_ms > outcome["watermark_ms"]:
                assert outcome["outcome"] == "accepted"
                expected.append(source)
            else:
                assert outcome["outcome"] == "too_late"
        oracle = expected_analytics(expected)
        assert oracle["anomalies"]
        await_latest(test, expected)
        def subtask_metrics(operator: str, *names: str) -> list[dict[str, str]]:
            vertex = test.vertex(active, operator)
            return [test.api.metrics(f"jobs/{active}/vertices/{vertex['id']}/subtasks/{i}", names)
                    for i in range(vertex["parallelism"])]

        validation = poll(lambda: subtask_metrics("validate-records", "received_total", "valid_total", "invalid_total"),
                          lambda data: sum(int(row.get("validate-records.received_total", "0")) for row in data) == 1000,
                          "validation metrics for the live cohort")
        assert sum(int(row.get("validate-records.valid_total", "0")) for row in validation) == 1000
        assert sum(int(row.get("validate-records.invalid_total", "0")) for row in validation) == 0
        last_end_ms = max(epoch_ms(datetime.fromisoformat(row["window_end"])) for row in oracle["window_aggregates"])
        when = last_end_ms + 5000
        delay = (when - time.time_ns() // 1_000_000) / 1000
        assert delay <= 75
        time.sleep(max(delay, 0))
        when = max(time.time_ns() // 1_000_000, when)
        acks = inject(stack, [(partition, *event(20 + partition, when - epoch_ms(BASE))) for partition in range(6)])
        assert {outcome["outcome"] for outcome in test.outcomes(acks)} == {"accepted"}
        test.watermark(active, last_end_ms - 1)
        output = await_analytics(test, expected)
        assert len(output["equipment_latest"]) == 20
        assert sum(row["event_count"] for row in output["window_aggregates"] if row["window_kind"] == "tumbling_10s") == len(expected)
        conflicts = int(scalar(stack, "SELECT count(*) FROM window_result_conflicts"))
        assert conflicts == 0
        checkpoint = poll(lambda: test.api.checkpoints(active)["latest"]["completed"],
                          lambda data: data is not None and data["trigger_timestamp"] >= when,
                          "periodic checkpoint after the tail publication")
        sizes = rows(stack, """
            SELECT relname,pg_table_size(relid) AS table_bytes,pg_indexes_size(relid) AS index_bytes
            FROM pg_stat_user_tables ORDER BY relname
        """)
        min_publish = min(row["published_at"] for row in expected)
        lo = min(row["first_persisted_at"] for row in output["equipment_latest"])
        hi = max(row["first_persisted_at"] for row in output["equipment_latest"])
        cohort_ids = ", ".join(f"'{device.device_id}'" for device in build_catalog(20))
        latency, = rows(stack, f"""
            SELECT count(*) AS samples,min(published_at) AS from_ts,max(published_at) AS to_ts,
                   round(min(ms),3) AS min_ms,round(avg(ms),3) AS avg_ms,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) AS median_ms,
                   CASE WHEN count(*) >= 20 THEN percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) END AS p95_ms,
                   round(max(ms),3) AS max_ms
            FROM (SELECT published_at,extract(epoch FROM first_persisted_at-published_at)*1000 AS ms
                  FROM equipment_latest WHERE published_at >= '{min_publish}'
                  AND first_persisted_at BETWEEN '{lo}' AND '{hi}'
                  AND device_id IN ({cohort_ids})) AS recent
        """)
        cohort = [row for row in output["equipment_latest"] if row["published_at"] >= min_publish]
        assert latency["samples"] == len(cohort) == 20
        jdbc_metrics = {}
        for label in ("latest", "windows", "anomalies"):
            names = ("numRecordsIn", "numRecordsOut", "busyTimeMsPerSecond", "backPressuredTimeMsPerSecond")
            jdbc_metrics[label] = subtask_metrics(f"{label}-postgres-sink", *names)
        test.evidence.update(run_id=run_id, producer=stats, offsets={"start": start, "end": end}, tail_offsets=acks,
                             classification=Counter(row["outcome"] for row in outcomes), validation=validation,
                             conflicts=conflicts, latest_candidates=len(expected),
                             counts={name: len(values) for name, values in output.items()},
                             windows=Counter(row["window_kind"] for row in output["window_aggregates"]),
                             checkpoint=checkpoint, table_sizes=sizes, jdbc_input_metrics=jdbc_metrics, latency=latency,
                             resources=[json.loads(line) for line in resources.stdout.splitlines()])

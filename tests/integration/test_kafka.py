from base64 import b64decode
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from itertools import islice
import json
import os
from pathlib import Path
import subprocess
import time
from typing import Any
from urllib.request import urlopen
from uuid import uuid4

import pytest

from producer.catalog import build_catalog
from producer.config import Config
from producer.generator import generate
from scripts.kafka_check import Compose, coordinates, inspect_records, validate_payload

pytestmark = [pytest.mark.docker, pytest.mark.skipif(
    os.getenv("RUN_KAFKA_DOCKER_TESTS") != "1", reason="set RUN_KAFKA_DOCKER_TESTS=1 to start an isolated Compose project",
)]


@pytest.fixture(scope="module")
def stack() -> Iterator[Compose]:
    compose = Compose(f"stage4-test-{uuid4().hex[:12]}", settings={
        "COMPOSE_PROFILES": "", "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092", "KAFKA_TOPIC": "sensor-events",
        "FLINK_UI_PORT": "0", "FLINK_TASKMANAGERS": "1", "FLINK_PARALLELISM": "2", "FLINK_TASK_SLOTS": "2",
    })
    try:
        compose.run("build", "kafka-init", "jobmanager", timeout=900)
        compose.run("up", "-d", "--wait", "--wait-timeout", "150", "kafka", timeout=165)
        yield compose
    finally:
        # Only this fixture owns the generated project and its volumes.
        compose.run("down", "--volumes", "--remove-orphans", "--rmi", "local", timeout=85)


def json_lines(lines: str) -> list[dict[str, Any]]:
    return [json.loads(line) for line in lines.splitlines() if line.startswith("{")]


def final(lines: str) -> dict[str, Any]:
    stats, = [line for line in json_lines(lines) if line.get("kind") == "finished"]
    generated = stats["generated_total"]
    assert stats["enqueued_total"] <= stats["offered_total"] <= generated
    assert stats["enqueued_total"] == sum(stats[f"{name}_total"] for name in ("acknowledged", "failed", "unknown", "pending"))
    assert stats["pending_total"] == 0
    assert generated == stats["enqueued_total"] + stats["unsent_total"]
    return stats


def report(check: str, **fields: object) -> None:
    print(json.dumps({"check": check, **fields}, sort_keys=True), flush=True)


def initialize(stack: Compose, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return stack.run("run", "--rm", "--no-deps", "-T", "kafka-init", timeout=50, check=check)


def test_topic_initialization(stack: Compose) -> None:
    first = json_lines(initialize(stack).stderr)
    second = json_lines(initialize(stack).stderr)
    assert {r["topic"] for r in first if r["kind"] == "topic_created"} == {"sensor-events", "sensor-events-rejected"}
    assert all(r["kind"] == "topic_configuration" for r in second)
    assert {r["topic"]: (r["partitions"], r["replication_factors"], r["config"]) for r in second} == {
        "sensor-events": (6, [1] * 6, {"min.insync.replicas": "1", "cleanup.policy": "delete",
                                       "retention.ms": "86400000", "retention.bytes": "268435456",
                                       "message.timestamp.type": "LogAppendTime"}),
        "sensor-events-rejected": (3, [1] * 3, {"min.insync.replicas": "1", "cleanup.policy": "delete",
                                                "retention.ms": "259200000", "retention.bytes": "67108864"}),
    }
    report("kafka-topic-contract", first=first, repeated=second)

    def retention(value: int) -> None:
        stack.run("exec", "-T", "kafka", "/opt/kafka/bin/kafka-configs.sh", "--bootstrap-server", "kafka:9092",
                  "--entity-type", "topics", "--entity-name", "sensor-events", "--alter", "--add-config", f"retention.ms={value}")

    try:
        retention(123456)
        mismatch = initialize(stack, check=False)
        assert mismatch.returncode == 1 and "expected 86400000, got 123456" in mismatch.stderr
        repeated_mismatch = initialize(stack, check=False)
        assert repeated_mismatch.returncode == 1 and "expected 86400000, got 123456" in repeated_mismatch.stderr
        blocked = stack.run("run", "--rm", "-T", "kafka-producer", "--sink", "kafka", "--count", "1",
                            timeout=55, check=False)
        assert blocked.returncode != 0 and '"kind":"started"' not in blocked.stderr
        assert not blocked.stdout
        report("kafka-topic-mismatch", exit_code=mismatch.returncode, producer_blocked=True, log=json_lines(mismatch.stderr))
    finally:
        retention(86400000)
    initialize(stack)


def exact_records(stack: Compose, start: dict[str, int], end: dict[str, int]) -> list[dict[str, Any]]:
    return stack.records(json.dumps(start), json.dumps(end))


def verify_acknowledgements(audit: str, records: list[dict[str, Any]]) -> None:
    expected = json_lines(audit)
    ack_index = {coordinates(row): (row["key"].encode(), row["payload"].encode()) for row in expected}
    read_index = {coordinates(row): (b64decode(row["key_base64"]), b64decode(row["value_base64"])) for row in records}
    assert len(ack_index) == len(expected) == len(records) == len(read_index)
    assert read_index == ack_index


def flink_smoke(stack: Compose, start: dict[str, int], end: dict[str, int], records: list[dict[str, Any]]) -> None:
    stack.run("up", "-d", "--no-build", "--wait", "--wait-timeout", "150", "jobmanager", "taskmanager", timeout=165)

    def offset_list(offsets: dict[str, int]) -> str:
        return ";".join(f"partition:{p},offset:{offset}" for p, offset in sorted(offsets.items()))

    group = f"stage4-raw-{uuid4().hex}"
    result = stack.run("exec", "-T", "jobmanager", "flink", "run", "-m", "jobmanager:8081", "-py",
                       "/opt/flink/probes/kafka_smoke_job.py", group, offset_list(start), offset_list(end), timeout=120)
    output = json_lines(result.stdout)
    job_id, = [row["job_id"] for row in output if row["check"] == "raw-kafka-job"]
    actual = [row for row in output if row["check"] == "raw-kafka-record"]

    def index(rows: list[dict[str, Any]]) -> dict:
        return {coordinates(row): (row["key_base64"], row["value_base64"], row["timestamp_ms"]) for row in rows}

    assert len(actual) == len(records)
    assert index(actual) == index(records)
    addr = stack.run("port", "jobmanager", "8081").stdout.strip()
    deadline = time.monotonic() + 15
    while True:
        with urlopen(f"http://{addr}/jobs/{job_id}", timeout=4) as response:
            state = json.load(response)["state"]
        if state == "FINISHED":
            break
        assert state not in {"FAILED", "CANCELED"} and time.monotonic() < deadline, state
        time.sleep(0.25)
    report("pyflink-raw", job_id=job_id, state=state, group=group, records=len(actual))


def test_live_control_and_flink_raw_source(stack: Compose) -> None:
    initialize(stack)
    run_id = str(uuid4())
    settings = {
        "DEVICE_COUNT": "20", "EVENTS_PER_SECOND": "100", "ANOMALY_PROBABILITY": "0.01", "RANDOM_SEED": "42",
        "RUN_ID": run_id, "START_TIME_UTC": "", "LATE_EVENT_PROBABILITY": "0.02", "LATE_DELAY_MIN_MS": "1000",
        "LATE_DELAY_MAX_MS": "12000", "LATE_QUEUE_CAPACITY": "4096", "KAFKA_QUEUE_MAX_MESSAGES": "4096",
        "KAFKA_QUEUE_MAX_KBYTES": "4096", "KAFKA_MESSAGE_TIMEOUT_MS": "5000", "KAFKA_LINGER_MS": "10",
        "KAFKA_FLUSH_TIMEOUT_SECONDS": "6",
    }
    start = stack.offsets()
    env_args = [arg for key, value in settings.items() for arg in ("-e", f"{key}={value}")]
    result = stack.run("run", "--rm", "-T", *env_args, "kafka-producer", "--sink", "kafka", "--count", "1000", "--audit-acks", timeout=60)
    end = stack.offsets()
    stats = final(result.stderr)
    records = exact_records(stack, start, end)
    summary, events = inspect_records(records)
    verify_acknowledgements(result.stdout, records)
    assert stats["generated_total"] == stats["offered_total"] == stats["enqueued_total"] == stats["acknowledged_total"] == len(records) == 1000
    assert stats["acknowledged_payload_bytes"] == summary["value_bytes"]
    assert summary["devices"] == {device.device_id: 50 for device in build_catalog(20)}
    assert sum(summary["out_of_order"].values()) > 0

    origin = min(datetime.fromisoformat(event["event_time"]) for event in events.values())
    config = Config.from_env(settings, origin)
    delayed = anomalies = 0
    publish_lags = []
    devices = {device.device_id: device for device in build_catalog(20)}
    for plan in islice(generate(config), 1000):
        event = events[str(plan.measurement.event_id)]
        published = datetime.fromisoformat(event["published_at"])
        assert validate_payload(plan.measurement.publish(published).payload) == event
        assert plan.anomalous == any(
            not sensor.minimum <= float(event["readings"][sensor.name]) <= sensor.maximum
            for sensor in devices[event["device_id"]].sensors
        )
        anomalies += plan.anomalous
        if plan.delay_ms is not None:
            lag_ms = (published - datetime.fromisoformat(event["event_time"])) // timedelta(milliseconds=1)
            assert lag_ms >= plan.delay_ms - 3
            publish_lags.append(lag_ms)
            delayed += 1
    assert anomalies == stats["anomalies_total"] > 0 and delayed == stats["delayed_total"] > 0
    append_lags = []
    for record in records:
        assert record["timestamp_type"] == 2  # LogAppendTime
        timestamp = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=record["timestamp_ms"])
        published_at = datetime.fromisoformat(json.loads(b64decode(record["value_base64"]))["published_at"])
        append_lags.append((timestamp - published_at) // timedelta(milliseconds=1))
        assert append_lags[-1] >= -2000
    report("kafka-live-control", project=stack.project, run_id=run_id, seed=42, start_time_utc=origin.isoformat(),
           start=start, end=end, stats=stats, summary=summary,
           append_lag_ms=[min(append_lags), max(append_lags)], delayed_publish_lag_ms=[min(publish_lags), max(publish_lags)],
           exact_ack_match=True)
    flink_smoke(stack, start, end, records)


def test_unavailable_broker_and_full_queue(stack: Compose) -> None:
    initialize(stack)
    start = stack.offsets()
    stack.run("pause", "kafka")
    try:
        result = stack.run(
            "run", "--rm", "--no-deps", "-T", "-e", "LATE_EVENT_PROBABILITY=0", "-e", "EVENTS_PER_SECOND=100",
            "-e", "KAFKA_QUEUE_MAX_MESSAGES=8", "-e", "KAFKA_MESSAGE_TIMEOUT_MS=5000",
            "-e", "KAFKA_FLUSH_TIMEOUT_SECONDS=1", "kafka-producer", "--sink", "kafka", "--count", "1000",
            timeout=20, check=False,
        )
        stats = final(result.stderr)
        assert result.returncode != 0 and stats["total_seconds"] < 4
        assert stats["enqueued_total"] == stats["unknown_total"] == stats["kafka_queue_peak"] == 8
        assert stats["unsent_total"] == stats["kafka_backpressure_count"] == 1
        assert stats["acknowledged_total"] == 0
        report("kafka-unavailable", exit_code=result.returncode, stats=stats)

        timeout = stack.run(
            "run", "--rm", "--no-deps", "-T", "-e", "LATE_EVENT_PROBABILITY=0", "-e", "EVENTS_PER_SECOND=100",
            "-e", "KAFKA_QUEUE_MAX_MESSAGES=4096", "-e", "KAFKA_MESSAGE_TIMEOUT_MS=1500",
            "-e", "KAFKA_FLUSH_TIMEOUT_SECONDS=3", "kafka-producer", "--sink", "kafka", "--count", "20",
            timeout=20, check=False,
        )
        stats = final(timeout.stderr)
        assert timeout.returncode != 0 and '"code":"_MSG_TIMED_OUT"' in timeout.stderr and stats["total_seconds"] < 5
        assert stats["enqueued_total"] == stats["callback_errors_total"] == stats["unknown_total"] == 20
        assert stats["acknowledged_total"] == stats["failed_total"] == stats["unsent_total"] == 0
        report("kafka-delivery-timeout", exit_code=timeout.returncode, stats=stats)
    finally:
        stack.run("unpause", "kafka")
    assert stack.offsets() == start


def docker(*args: str, timeout: int = 15) -> subprocess.CompletedProcess[str]:
    return subprocess.run(("docker", *args), text=True, capture_output=True, check=True, timeout=timeout)


def wait_for_progress(name: str, after: float = 0) -> dict[str, Any]:
    deadline = time.monotonic() + 13
    while time.monotonic() < deadline:
        logs = docker("logs", name).stderr
        progress = [row for row in json_lines(logs) if row.get("kind") == "progress" and row["total_seconds"] > after]
        if progress:
            return progress[-1]
        assert '"kind":"finished"' not in logs, logs
        time.sleep(0.2)
    raise AssertionError(f"Kafka producer {name} did not report progress")


def test_connection_recovers_before_delivery_deadline(stack: Compose, tmp_path: Path) -> None:
    initialize(stack)
    start = stack.offsets()
    name = f"{stack.project}-recovery"
    audit_path = "/tmp/recovery-acks.jsonl"
    # Keep the ACK burst outside Docker's stdout pipe, which the diagnostic writer never waits on.
    stack.run("run", "-d", "--no-deps", "--name", name, "--entrypoint", "sh",
              "-e", "LATE_EVENT_PROBABILITY=0", "-e", "EVENTS_PER_SECOND=100",
              "-e", "KAFKA_QUEUE_MAX_MESSAGES=4096", "-e", "KAFKA_MESSAGE_TIMEOUT_MS=30000",
              "-e", "KAFKA_FLUSH_TIMEOUT_SECONDS=25", "kafka-producer",
              "-c", 'exec python3 -m producer "$@" > "$0"', audit_path,
              "--sink", "kafka", "--count", "1400", "--audit-acks")
    before = wait_for_progress(name)
    assert before["acknowledged_total"] > 0
    stopped_at = time.monotonic()
    stack.run("stop", "-t", "3", "kafka")
    try:
        during = wait_for_progress(name, after=before["total_seconds"])
        assert during["pending_total"] > 0
    finally:
        stack.run("start", "kafka")
    restart_seconds = time.monotonic() - stopped_at
    assert docker("wait", name, timeout=45).stdout.strip() == "0"
    logs = docker("logs", name)
    stats = final(logs.stderr)
    records = exact_records(stack, start, stack.offsets())
    assert stats["acknowledged_total"] == len(records) == 1400
    audit = tmp_path / "recovery-acks.jsonl"
    docker("cp", f"{name}:{audit_path}", str(audit))
    verify_acknowledgements(audit.read_text(encoding="utf-8"), records)
    report("kafka-connection-recovery", before_ack=before["acknowledged_total"],
           during_pending=during["pending_total"], restart_seconds=round(restart_seconds, 3),
           stats=stats, exact_ack_match=True)


@pytest.mark.parametrize("signal", ["TERM", "INT"])
def test_signal_gracefully_stops_and_drains(stack: Compose, signal: str) -> None:
    initialize(stack)
    start = stack.offsets()
    name = f"{stack.project}-{signal.lower()}"
    stack.run("run", "-d", "--no-deps", "--name", name, "-e", "LATE_EVENT_PROBABILITY=0.2", "-e", "EVENTS_PER_SECOND=30",
              "-e", "RANDOM_SEED=42", "-e", "LATE_DELAY_MIN_MS=1200", "-e", "LATE_DELAY_MAX_MS=1200", "kafka-producer")
    progress = wait_for_progress(name)
    assert progress["queue_size"] > 0
    started = time.monotonic()
    docker("kill", "--signal", signal, name)
    assert docker("wait", name).stdout.strip() == "0"
    response_seconds = time.monotonic() - started
    logs = docker("logs", name)
    stats = final(logs.stderr)
    end = stack.offsets()
    summary, _ = inspect_records(exact_records(stack, start, end))
    assert stats["generated_total"] == stats["acknowledged_total"] == summary["unique_event_ids"] > 0
    assert stats["drain_seconds"] > 0 and response_seconds < 14
    report("kafka-signal", signal=signal, response_seconds=round(response_seconds, 3), stats=stats)

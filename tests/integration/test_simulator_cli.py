from collections import Counter
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from itertools import islice
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import time
from uuid import uuid4

from jsonschema import Draft202012Validator
import pytest

from producer.catalog import CONTRACTS, build_catalog, load_profiles
from producer.config import Config, DEMO_START
from producer.events import utc_timestamp
from producer.generator import generate
from scripts.kafka_check import SCHEMA, VALIDATOR, validate_payload

ROOT = CONTRACTS.parent
ENV_KEYS = (
    "DEVICE_COUNT", "EVENTS_PER_SECOND", "ANOMALY_PROBABILITY", "RANDOM_SEED", "RUN_ID",
    "START_TIME_UTC", "LATE_EVENT_PROBABILITY", "LATE_DELAY_MIN_MS", "LATE_DELAY_MAX_MS", "LATE_QUEUE_CAPACITY",
)


def environment(**overrides: str) -> dict[str, str]:
    return {key: value for key, value in os.environ.items() if key not in ENV_KEYS} | overrides


def cli(*args: str, **settings: str) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [sys.executable, "-m", "producer", *args], cwd=ROOT, env=environment(**settings),
        capture_output=True, timeout=30,
    )


def test_schema_checks_formats_and_absolute_limits() -> None:
    Draft202012Validator.check_schema(SCHEMA)
    schema_types = SCHEMA["properties"]["device_type"]["enum"]
    assert schema_types == [profile.device_type for profile in load_profiles()]
    result = cli("--virtual-time", "--count", "1")
    assert result.returncode == 0, result.stderr
    event = validate_payload(result.stdout)
    for changes in (
        {"event_id": "not-a-uuid"},
        {"event_time": "2026-02-29T09:00:00.000Z"},
        {"published_at": "2026-12-09T09:00:00+00:00"},
        {"readings": {"temperature_c": 301}},
        {"delay_ms": 1000},
    ):
        assert not VALIDATOR.is_valid(event | changes)


def test_cli_errors_and_help(tmp_path: Path) -> None:
    assert b"--virtual-time" in cli("--help").stdout
    assert cli("--virtual-time").returncode == 2
    assert cli("--count", "0").returncode == 2
    bad = cli("--count", "1", EVENTS_PER_SECOND="nan")
    assert bad.returncode == 2 and not bad.stdout
    assert json.loads(bad.stderr)["message"].startswith("EVENTS_PER_SECOND")
    target = tmp_path / "existing.jsonl"
    target.write_bytes(b"keep")
    failed = cli("--count", "1", "--output", str(target))
    assert failed.returncode == 2 and target.read_bytes() == b"keep"


def test_control_sample_10000(tmp_path: Path) -> None:
    path = tmp_path / "control.jsonl"
    result = cli("--virtual-time", "--count", "10000", "--output", str(path))
    replay = cli("--virtual-time", "--count", "10000")
    assert result.returncode == replay.returncode == 0, (result.stderr, replay.stderr)
    assert not result.stdout
    data = path.read_bytes()
    assert data == replay.stdout
    assert data.endswith(b"\n")
    stats = json.loads(result.stderr.splitlines()[-1])
    assert stats == json.loads(replay.stderr.splitlines()[-1])
    settings = Config.from_env({}, DEMO_START, virtual=True)
    devices = {device.device_id: device for device in build_catalog(20)}
    plans = {
        str(plan.measurement.event_id): plan for plan in islice(generate(settings), 10000)
    }
    per_device: Counter[str] = Counter()
    out_of_order = 0
    latest_event_time = ""
    last_published = ""
    anomalies = 0
    delays = []
    for line in data.splitlines():
        event = validate_payload(line)
        plan = plans.pop(event["event_id"])
        device = devices[event["device_id"]]
        assert event["device_type"] == device.device_type
        assert event["event_time"] == utc_timestamp(plan.measurement.event_time)
        assert event["readings"] == {key: Decimal(str(value)) for key, value in plan.measurement.readings}
        assert event["readings"].keys() == {sensor.name for sensor in device.sensors}
        is_anomaly = any(not Decimal(str(sensor.minimum)) <= event["readings"][sensor.name] <= Decimal(str(sensor.maximum))
                         for sensor in device.sensors)
        assert is_anomaly == plan.anomalous
        anomalies += is_anomaly
        per_device[device.device_id] += 1
        measured = datetime.fromisoformat(event["event_time"])
        published = datetime.fromisoformat(event["published_at"])
        lag_ms = (published - measured) // datetime.resolution // 1000
        assert lag_ms == (plan.delay_ms or 0)
        if plan.delay_ms is not None:
            delays.append(lag_ms)
        assert event["published_at"] >= last_published
        last_published = event["published_at"]
        out_of_order += event["event_time"] < latest_event_time
        latest_event_time = max(event["event_time"], latest_event_time)
    assert per_device == dict.fromkeys(devices, 500)
    assert not plans
    assert stats["generated"] == stats["offered"] == stats["emitted"] == 10000
    assert stats["unpublished"] == stats["backpressure_count"] == stats["queue_size"] == 0
    assert stats["anomalies"] == anomalies > 0
    assert stats["delayed"] == len(delays) > 0
    assert settings.late_min_ms <= min(delays) <= max(delays) <= settings.late_max_ms
    assert out_of_order > 0
    print(json.dumps({
        "bytes": len(data), "sha256": sha256(data).hexdigest(),
        "per_device": dict(per_device), "out_of_order": out_of_order,
        "delay_min_ms": min(delays), "delay_max_ms": max(delays), **stats,
    }))


def test_sigterm_stops_continuous_generation() -> None:
    process = subprocess.Popen(
        [sys.executable, "-m", "producer"], cwd=ROOT,
        env=environment(EVENTS_PER_SECOND="20", LATE_EVENT_PROBABILITY="0"),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    try:
        assert process.stdout is not None
        assert select.select([process.stdout], [], [], 5)[0], "CLI did not start producing events"
        first = process.stdout.readline()
        start = time.monotonic()
        process.terminate()
        remaining, logs = process.communicate(timeout=5)
        assert time.monotonic() - start < 3
        assert process.returncode == 0
        final = json.loads(logs.splitlines()[-1])
        assert final["unpublished"] == 0
        assert final["emitted"] == 1 + len(remaining.splitlines())
        validate_payload(first)
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


@pytest.mark.docker
@pytest.mark.skipif(os.environ.get("RUN_SIMULATOR_DOCKER_TESTS") != "1", reason="requires a running Docker daemon")
def test_simulator_in_docker() -> None:
    project = f"stage3-test-{uuid4().hex[:12]}"

    def compose(*args: str, timeout: int = 60) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(
            ["docker", "compose", "--env-file", ".env.example", "-p", project, *args], cwd=ROOT,
            env=environment(COMPOSE_PROJECT_NAME=project, COMPOSE_PROFILES=""), capture_output=True, timeout=timeout,
        )

    try:
        build = compose("build", "producer", timeout=600)
        assert build.returncode == 0, build.stderr.decode()
        probe = compose("run", "--rm", "--no-deps", "-T", "producer")
        assert probe.returncode == 0, probe.stderr.decode()
        assert probe.stdout.strip() == b"2.13.2"
        result = compose("run", "--rm", "--no-deps", "-T", "producer", "--virtual-time", "--count", "100")
        assert result.returncode == 0, result.stderr.decode()
        assert result.stdout == cli("--virtual-time", "--count", "100").stdout
        lines = result.stdout.splitlines()
        assert len(lines) == 100
        assert len({validate_payload(line)["device_type"] for line in lines}) == 5
    finally:
        cleanup = compose("--profile", "tooling", "down", "--remove-orphans")
        assert cleanup.returncode == 0, cleanup.stderr.decode()

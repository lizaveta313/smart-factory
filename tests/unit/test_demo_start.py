"""Check orchestration order and failures without a Docker daemon."""

import json
import os
from pathlib import Path
import subprocess

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "start_demo.sh"
RUNNING_JOB = "cafecafecafecafecafecafecafecafe"
SNAPSHOT = "file:///var/lib/flink/savepoints/savepoint-1"
DOCKER = """#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

args = sys.argv[1:]
with Path(os.environ["DEMO_TEST_LOG"]).open("a") as log:
    print(json.dumps(args), file=log)
if args[:1] == ["info"] and os.environ.get("DEMO_TEST_FAILURE") == "engine":
    sys.exit(15)
if "config" in args and os.environ.get("DEMO_TEST_FAILURE") == "config":
    sys.exit(17)
if "config" in args and "--environment" in args:
    print("POSTGRES_USER=smart_factory")
    print("POSTGRES_WRITER_USER=factory_writer")
    print("POSTGRES_READER_USER=" + os.environ.get("DEMO_TEST_READER_USER", "factory_reader"))
    print("POSTGRES_READER_PASSWORD=" + os.environ.get("DEMO_TEST_READER_PASSWORD", "test-only"))
if "exec" in args and "python" in args and args[-1].startswith("\\nfrom processor.config"):
    print(os.environ.get("DEMO_TEST_ACTIVE", ""))
if "exec" in args and "backend" in args and os.environ.get("DEMO_TEST_FAILURE") == "readiness":
    sys.exit(19)
if "exec" in args and "dashboard" in args and os.environ.get("DEMO_TEST_FAILURE") == "dashboard":
    sys.exit(21)
if "port" in args:
    print("127.0.0.1:" + args[-1])
"""


@pytest.fixture
def run_demo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    docker = tmp_path / "docker"
    docker.write_text(DOCKER)
    docker.chmod(0o755)
    log = tmp_path / "calls.jsonl"
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    monkeypatch.setenv("DEMO_TEST_LOG", str(log))

    def run(*args: str) -> tuple[subprocess.CompletedProcess[str], list[list[str]]]:
        result = subprocess.run(
            ["bash", str(SCRIPT), *args], cwd=tmp_path, text=True, capture_output=True, timeout=15,
        )
        calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        return result, calls

    return run


def test_starts_dependencies_before_job_and_simulator(run_demo) -> None:
    result, calls = run_demo()
    assert result.returncode == 0, result.stderr
    infrastructure = next(i for i, call in enumerate(calls) if call[-4:] ==
                          ["kafka", "postgres", "jobmanager", "taskmanager"])
    kafka_init = next(i for i, call in enumerate(calls) if call[-1] == "kafka-init")
    database_init = next(i for i, call in enumerate(calls) if call[-1] == "database-init")
    submit = next(i for i, call in enumerate(calls) if call[-1] == "fresh")
    readiness = next(i for i, call in enumerate(calls) if "exec" in call and "backend" in call)
    dashboard = next(i for i, call in enumerate(calls) if "exec" in call and "dashboard" in call)
    producer = next(i for i, call in enumerate(calls) if call[-1] == "kafka-producer")
    assert infrastructure < kafka_init < database_init < submit < readiness < dashboard < producer
    assert "http://127.0.0.1:8501" in result.stdout
    assert all("down" not in call and "--volumes" not in call for call in calls)


def test_reuses_active_job(run_demo, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEMO_TEST_ACTIVE", RUNNING_JOB)
    result, calls = run_demo()
    assert result.returncode == 0, result.stderr
    assert RUNNING_JOB in result.stdout
    assert all("processor.submit" not in call for call in calls)


def test_restores_only_when_requested(run_demo) -> None:
    result, calls = run_demo("--restore", SNAPSHOT)
    assert result.returncode == 0, result.stderr
    assert any(call[-2:] == ["restore", SNAPSHOT] for call in calls)
    assert all(call[-1] != "fresh" for call in calls)


def test_refuses_restore_over_active_job(run_demo, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEMO_TEST_ACTIVE", RUNNING_JOB)
    result, calls = run_demo("--restore", SNAPSHOT)
    assert result.returncode != 0
    assert "already active" in result.stderr
    assert all("processor.submit" not in call and "kafka-producer" not in call for call in calls)


@pytest.mark.parametrize(("failure", "message", "code"), [
    ("engine", "checking Docker Engine", 15),
    ("config", "checking Docker Engine", 17),
    ("readiness", "waiting for FastAPI readiness", 19),
    ("dashboard", "checking FastAPI from the Dashboard network", 21),
])
def test_failure_stops_before_producer(run_demo, monkeypatch: pytest.MonkeyPatch,
                                      failure: str, message: str, code: int) -> None:
    monkeypatch.setenv("DEMO_TEST_FAILURE", failure)
    result, calls = run_demo()
    assert result.returncode == code
    assert message in result.stderr
    assert all("kafka-producer" not in call for call in calls)


@pytest.mark.parametrize(("user", "password"), [
    ("", ""), ("factory_reader", ""), ("", "test-only"),
    ("smart_factory", "test-only"), ("factory_writer", "test-only"),
])
def test_reader_configuration_required_before_start(run_demo, monkeypatch: pytest.MonkeyPatch,
                                                    user: str, password: str) -> None:
    monkeypatch.setenv("DEMO_TEST_READER_USER", user)
    monkeypatch.setenv("DEMO_TEST_READER_PASSWORD", password)
    result, calls = run_demo()
    assert result.returncode != 0
    assert "checking the dedicated PostgreSQL reader configuration" in result.stderr
    assert "test-only" not in result.stderr
    assert all("up" not in call and "run" not in call and "exec" not in call for call in calls)

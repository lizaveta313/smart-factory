#!/usr/bin/env python3
"""Exercise the Stage 2 services using isolated test data in this Compose project."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.error import URLError
from urllib.request import urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ("docker", "compose", "--profile", "apps", "--profile", "tooling")
SERVICES = ("kafka", "postgres", "jobmanager", "taskmanager", "backend", "dashboard")
KAFKA = ("--bootstrap-server", "kafka:9092")
WAIT_FLAGS = ("--wait", "--wait-timeout", "180")


class SmokeError(RuntimeError):
    pass


def report(check: str, **details: object) -> None:
    print(json.dumps({"check": check, **details}, ensure_ascii=False), flush=True)


def require(condition: bool, message: str) -> None:
    if not condition:
        raise SmokeError(message)


def compose(
    *args: str,
    timeout: int = 45,
    input_data: str | None = None,
    env: dict[str, str] | None = None,
    stream: bool = False,
) -> str:
    try:
        result = subprocess.run(
            (*COMPOSE, *args),
            cwd=ROOT,
            input=input_data,
            text=True,
            capture_output=not stream,
            timeout=timeout,
            env=env,
        )
    except FileNotFoundError as error:
        raise SmokeError("Docker CLI is unavailable") from error
    except subprocess.TimeoutExpired as error:
        raise SmokeError(f"Compose {' '.join(args[:2])} timed out after {timeout}s") from error
    if result.returncode:
        # Keep Compose configuration (which contains the local password) out of diagnostics.
        diagnostic = (result.stderr or "").strip() if not stream else ""
        raise SmokeError(f"Compose {' '.join(args[:2])} failed ({result.returncode}): {diagnostic}")
    return result.stdout or ""


def kafka(tool: str, *args: str, input_data: str | None = None) -> str:
    return compose("exec", "-T", "kafka", f"/opt/kafka/bin/{tool}.sh", *KAFKA, *args, input_data=input_data)


def sql(query: str) -> str:
    return compose(
        "exec", "-T", "postgres", "sh", "-ec",
        'export PGCONNECT_TIMEOUT=4 PGOPTIONS="-c statement_timeout=10000" PGPASSWORD="$POSTGRES_PASSWORD"; '
        'exec psql -h postgres -U "$POSTGRES_USER" -d "$POSTGRES_DB" -XAt -v ON_ERROR_STOP=1',
        input_data=query + "\n",
    ).strip()


def http(url: str) -> bytes:
    with urlopen(url, timeout=5) as response:
        return response.read()


def kafka_value(topic: str) -> str:
    return kafka(
        "kafka-console-consumer", "--topic", topic, "--partition", "0", "--offset", "earliest",
        "--max-messages", "1", "--timeout-ms", "12000",
    ).strip()


def assert_slots(url: str, managers: int, slots: int) -> None:
    deadline = time.monotonic() + 60
    while True:
        overview = json.loads(http(url + "/overview"))
        actual = (overview["taskmanagers"], overview["slots-total"], overview["slots-available"])
        if actual == (managers, slots, slots):
            report("flink-slots", taskmanagers=actual[0], total=actual[1], available=actual[2])
            return
        if time.monotonic() >= deadline:
            raise SmokeError(f"Unexpected TaskManager or free slots count: {actual}")
        time.sleep(2)


def check_finished(url: str, run_id: str) -> None:
    expected = {f"stage2-python-{run_id}", f"stage2-connectors-{run_id}"}
    deadline = time.monotonic() + 20
    while True:
        jobs = {job["name"]: job for job in json.loads(http(url + "/jobs/overview"))["jobs"]}
        if all(jobs.get(name, {}).get("state") == "FINISHED" for name in expected):
            for name in sorted(expected):
                report("flink-job", name=name, job_id=jobs[name]["jid"], state="FINISHED")
            return
        if time.monotonic() >= deadline:
            states = {name: jobs.get(name, {}).get("state") for name in expected}
            raise SmokeError(f"Flink jobs did not finish: {states}")
        time.sleep(1)


def check_stack(restart: bool) -> None:
    config = json.loads(compose("config", "--format", "json"))
    services = config["services"]
    url = {
        service: f"http://127.0.0.1:{services[service]['ports'][0]['published']}"
        for service in ("jobmanager", "backend", "dashboard")
    }
    jm = url["jobmanager"]
    managers = int(services["taskmanager"]["scale"])
    flink_env = services["taskmanager"]["environment"]
    slots = managers * int(flink_env["FLINK_TASK_SLOTS"])
    require(slots >= int(flink_env["FLINK_PARALLELISM"]), "Configured parallelism exceeds total slots")
    assert_slots(jm, managers, slots)
    require(json.loads(http(url["backend"] + "/health/live")) == {"status": "ok"}, "Wrong API response")
    require(http(url["dashboard"] + "/_stcore/health").strip() == b"ok", "Streamlit health failed")
    require(b"<title>Streamlit</title>" in http(url["dashboard"]), "Streamlit index failed")
    report("api-and-ui", status="ok")

    run_id = uuid4().hex
    name = f"stage2_{run_id}"
    marker = f"/var/lib/flink/savepoints/{name}"
    value = f"smoke-{run_id}"
    created: list[str] = []
    try:
        require(sql("SELECT 1; SHOW TimeZone;") == "1\nUTC", "PostgreSQL SELECT 1 or UTC check failed")
        kafka(
            "kafka-topics", "--create", "--topic", name, "--partitions", "1", "--replication-factor", "1",
            "--config", "retention.ms=3600000",
        )
        created.append("topic")
        require(name in kafka("kafka-topics", "--list").splitlines(), "Topic missing from Kafka")
        kafka(
            "kafka-console-producer", "--topic", name, "--sync",
            "--producer-property", "acks=all", "--producer-property", "delivery.timeout.ms=20000",
            "--producer-property", "request.timeout.ms=8000", input_data=value + "\n",
        )
        require(kafka_value(name) == value, "Kafka message did not match")
        report("kafka-cli-roundtrip", topic=name, status="ok")

        sql(f"CREATE TABLE {name} (payload text NOT NULL);")
        created.append("table")
        sql(f"INSERT INTO {name} VALUES ('psql');")
        require(sql(f"SELECT payload FROM {name};") == "psql", "PostgreSQL insert/read failed")
        report("postgres-roundtrip", table=name, timezone="UTC", status="ok")

        env = os.environ | {key: services["postgres"]["environment"][key] for key in
                            ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD")}
        compose(
            "exec", "-T", "-e", "POSTGRES_DB", "-e", "POSTGRES_USER", "-e", "POSTGRES_PASSWORD",
            "jobmanager", "flink", "run", "-m", "jobmanager:8081", "-py",
            "/opt/flink/probes/smoke_job.py", name, name,
            timeout=240, env=env, stream=True,
        )
        check_finished(jm, run_id)
        expected = f"psql\n{value}"
        query = f"SELECT payload FROM {name} ORDER BY payload;"
        require(sql(query) == expected, "Flink JDBC sink did not store the Kafka record")
        report("flink-connectors-roundtrip", status="ok")

        if restart:
            compose("exec", "-T", "jobmanager", "sh", "-ec", 'cat > "$1"', "sh", marker, input_data=value)
            created.append("marker")
            require(compose("exec", "-T", "taskmanager", "cat", marker) == value, "Flink state volume is not shared")
            compose("restart", "--no-deps", *SERVICES[:4], timeout=150, stream=True)
            compose("up", "-d", "--no-build", *WAIT_FLAGS, *SERVICES, timeout=210, stream=True)
            assert_slots(jm, managers, slots)
            require(kafka_value(name) == value, "Kafka message lost after restart")
            require(sql(query) == expected, "PostgreSQL rows lost after restart")
            require(compose("exec", "-T", "taskmanager", "cat", marker) == value, "Flink volume marker lost")
            report("persistence-after-restart", kafka=True, postgres=True, flink_volume=True)
    finally:
        cleanup = {
            "topic": lambda: kafka("kafka-topics", "--delete", "--if-exists", "--topic", name),
            "table": lambda: sql(f"DROP TABLE IF EXISTS {name};"),
            "marker": lambda: compose("exec", "-T", "jobmanager", "rm", "-f", marker),
        }
        failures = []
        for obj in reversed(created):
            try:
                cleanup[obj]()
            except SmokeError as error:
                failures.append(obj)
                report("cleanup", object=obj, name=name, error=str(error))
        if failures and sys.exc_info()[0] is None:
            raise SmokeError(f"Smoke object cleanup failed: {', '.join(failures)}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restart", action="store_true", help="Restart the four infrastructure services and verify persistence")
    parser.add_argument("--build", action="store_true", help="Build and check all four project images before testing")
    args = parser.parse_args()
    try:
        compose("config", "--quiet")
        report("compose-config", status="ok")
        if args.build:
            compose("build", "jobmanager", "producer", "backend", "dashboard", timeout=900, stream=True)
        compose("up", "-d", "--no-build", *WAIT_FLAGS, *SERVICES, timeout=210, stream=True)
        producer = compose("run", "--rm", "--no-deps", "producer")
        require(producer.strip() == "2.13.2", "Producer dependency probe failed")
        report("producer-dependency", confluent_kafka=producer.strip())
        check_stack(args.restart)
    except (SmokeError, URLError, TimeoutError, ValueError, KeyError) as error:
        report("smoke", status="failed", message=str(error))
        return 1
    report("smoke", status="passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())

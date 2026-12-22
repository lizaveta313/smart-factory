"""Helpers for isolated Flink and Kafka test projects."""

from base64 import b64decode, b64encode
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import re
import time
from typing import Any, TypeVar
from urllib.request import urlopen
from uuid import NAMESPACE_URL, uuid4, uuid5

from jsonschema import Draft202012Validator, FormatChecker

from producer.catalog import CONTRACTS, build_catalog
from scripts.kafka_check import Compose, coordinates

T = TypeVar("T")
TOPIC = "sensor-events"
REJECTED = "sensor-events-rejected"
APP = "/opt/factory/processor/streaming_job.py"
BASE = datetime(2024, 1, 2, 3, 4, 5, 123000, tzinfo=UTC)
COUNTERS = ("received_total", "valid_total", "invalid_total")
PUBLISH = """
from base64 import b64decode
from functools import partial
import json
import sys
from confluent_kafka import Producer

def decode(value):
    return b64decode(value) if value is not None else None

def ack(index, error, message):
    if error is not None:
        raise RuntimeError(error)
    print(json.dumps({"index": index, "topic": message.topic(),
                      "partition": message.partition(), "offset": message.offset()}))

producer = Producer({"bootstrap.servers": "kafka:9092", "acks": "all", "enable.idempotence": True, "message.timeout.ms": 8000})
for index, (partition, key, payload) in enumerate(json.loads(sys.argv[1])):
    producer.produce("sensor-events", key=decode(key), value=decode(payload), partition=partition,
                     on_delivery=partial(ack, index))
if producer.flush(10):
    raise RuntimeError("Kafka injection did not flush")
"""


def report(check: str, **fields: object) -> None:
    print(json.dumps({"check": check, **fields}, sort_keys=True), flush=True)


@contextmanager
def isolated_stack(
    stage: str, *, startup_logs: Path | None = None, postgres: bool = False, **settings: str,
) -> Iterator[Compose]:
    stack = Compose(f"{stage}-test-{uuid4().hex[:12]}", settings={
        "COMPOSE_PROFILES": "", "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092", "KAFKA_TOPIC": TOPIC,
        "KAFKA_REJECTED_TOPIC": REJECTED, "FLINK_UI_PORT": "0", "FLINK_TASKMANAGERS": "1",
        "FLINK_TASK_SLOTS": "2", "FLINK_PARALLELISM": "2", "FLINK_MAX_PARALLELISM": "128",
        "FLINK_OUT_OF_ORDER_MS": "5000", "FLINK_WATERMARK_INTERVAL_MS": "200", "FLINK_IDLE_TIMEOUT_MS": "15000",
        "FLINK_CHECKPOINT_INTERVAL_MS": "5000", "FLINK_DEDUP_TTL_MS": "120000", "DEVICE_COUNT": "20", **settings,
    })
    try:
        try:
            profiles = ("--profile", "persistence") if postgres else ()
            stack.run(*profiles, "build", "jobmanager", "kafka-init", *(("database-init",) if postgres else ()), timeout=900)
            services = ("kafka", "jobmanager", "taskmanager") + (("postgres",) if postgres else ())
            stack.run("up", "-d", "--wait", "--wait-timeout", "150", *services, timeout=165)
            stack.run("run", "--rm", "--no-deps", "-T", "kafka-init", timeout=50)
        except Exception as error:
            if startup_logs is not None:
                directory = startup_logs / stack.project
                directory.mkdir(parents=True, exist_ok=True)
                logs = stack.run("--profile", "persistence", "logs", "--no-color", timeout=30, check=False)
                (directory / "startup.log").write_text(f"{error}\n{logs.stdout}{logs.stderr}")
            raise
        yield stack
    finally:
        stack.run("--profile", "persistence", "down", "--volumes", "--remove-orphans", "--rmi", "local", timeout=85)


def poll(check: Callable[[], T], condition: Callable[[T], bool], label: str, timeout: float = 35) -> T:
    deadline = time.monotonic() + timeout
    while True:
        value = check()
        if condition(value):
            return value
        assert time.monotonic() < deadline, f"Timed out waiting for {label}. Last observation: {value!r}"
        time.sleep(0.35)


class Flink:
    def __init__(self, stack: Compose, arguments: tuple[str, ...], job_id: str | None = None) -> None:
        self.stack = stack
        self.address = stack.run("port", "jobmanager", "8081").stdout.strip()
        if job_id is not None:
            self.id = job_id
            return
        self.group = f"{stack.project.split('-', 1)[0]}-test-{uuid4().hex}"
        result = stack.run("exec", "-T", "-e", f"FLINK_KAFKA_GROUP_ID={self.group}", "jobmanager",
                           "flink", "run", "-d", "-m", "jobmanager:8081", "-py", APP, *arguments, timeout=100)
        match = re.search(r"Job has been submitted with JobID ([a-f0-9]{32})", result.stdout)
        assert match is not None, result.stdout
        self.id = match[1]

    def rest(self, endpoint: str = "") -> Any:
        with urlopen(f"http://{self.address}/jobs/{self.id}{endpoint}", timeout=5) as response:
            return json.load(response)

    def state(self) -> str:
        status = self.rest()["state"]
        assert status not in {"FAILED", "FAILING", "RESTARTING"}, self.rest("/exceptions")
        return status

    def wait(self, state: str) -> None:
        poll(self.state, lambda actual: actual == state, state, timeout=70)

    def vertex(self, name: str) -> str:
        vertex, = [v for v in self.rest()["vertices"] if name in v["name"]]
        assert vertex["parallelism"] == 2 and vertex["maxParallelism"] == 128
        return vertex["id"]

    def metrics(self, vertex: str, subtask: int, names: tuple[str, ...] = ()) -> dict[str, int]:
        query = "?get=" + ",".join(names) if names else ""
        data = self.rest(f"/vertices/{vertex}/subtasks/{subtask}/metrics{query}")
        return {entry["id"]: int(entry.get("value", 0)) for entry in data}

    def counters(self, totals: tuple[int, int, int]) -> list[dict[str, int]]:
        vertex = self.vertex("validate-records")
        names = tuple(f"validate-records.{name}" for name in COUNTERS)
        return poll(
            lambda: [self.metrics(vertex, subtask, names) for subtask in range(2)],
            lambda rows: all(names[0] in row for row in rows)
            and tuple(sum(row.get(name, 0) for row in rows) for name in names) == totals,
            f"validation counters {totals}",
        )

    def trace(self, channel: str = "stage5a-valid") -> list[dict]:
        logs = self.stack.run("logs", "--no-color", "taskmanager").stdout
        prefix = re.escape(channel)
        return [json.loads(match[1]) for line in logs.splitlines()
                if (match := re.search(rf"{prefix}(?::\d+)?>(\s*\{{.*\}})$", line))]


@contextmanager
def job(stack: Compose, *arguments: str, job_id: str | None = None) -> Iterator[Flink]:
    flink = Flink(stack, arguments, job_id)
    try:
        yield flink
    except Exception:
        report("flink-debug", job_id=flink.id, details=flink.rest(), exceptions=flink.rest("/exceptions"),
               taskmanager=stack.run("logs", "--no-color", "--tail=55", "taskmanager").stdout)
        raise
    finally:
        if flink.rest()["state"] not in {"FINISHED", "FAILED", "CANCELED"}:
            stack.run("exec", "-T", "jobmanager", "flink", "cancel", "-m", "jobmanager:8081", flink.id, timeout=35)
            poll(lambda: flink.rest()["state"], lambda status: status == "CANCELED", "cancellation")


def encode(data: bytes | None) -> str | None:
    return b64encode(data).decode("ascii") if data is not None else None


def inject(stack: Compose, rows: list[tuple[int, bytes | None, bytes | None]]) -> list[dict]:
    # Delivery callbacks from different partitions can arrive in any order.
    wire = json.dumps([(partition, encode(key), encode(value)) for partition, key, value in rows])
    result = stack.run("run", "--rm", "--no-deps", "-T", "--entrypoint", "python3", "producer",
                       "-c", PUBLISH, wire, timeout=25)
    callbacks = [json.loads(line) for line in result.stdout.splitlines()]
    actual = sorted(callbacks, key=lambda row: row["index"])
    assert [row.pop("index") for row in actual] == list(range(len(rows)))
    return actual


def kafka(stack: Compose, topic: str, *args: str) -> str:
    return stack.run("run", "--rm", "--no-deps", "-T", "--entrypoint", "python3",
                     "producer", "-m", "producer.kafka_read", "--topic", topic, "--timeout", "10", *args, timeout=25).stdout


def ends(stack: Compose, topic: str) -> dict[int, int]:
    return {int(partition): marks[1] for partition, marks in json.loads(kafka(stack, topic, "offsets")).items()}


def read(stack: Compose, topic: str, start: dict[int, int], end: dict[int, int]) -> list[dict]:
    return [json.loads(line) for line in kafka(stack, topic, "read", json.dumps(start), json.dumps(end)).splitlines()]


def event(index: int, delta_ms: int = 0, **changes: object) -> tuple[bytes, bytes]:
    device = build_catalog(max(20, index + 1))[index]
    when = BASE + timedelta(milliseconds=delta_ms)
    stamp = when.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    data = {
        "schema_version": 1, "event_id": str(uuid5(NAMESPACE_URL, f"{device.device_id}:{delta_ms}")),
        "device_id": device.device_id, "device_type": device.device_type, "event_time": stamp, "published_at": stamp,
        "readings": {sensor.name: sensor.minimum for sensor in device.sensors},
    } | changes
    return device.device_id.encode(), json.dumps(data, separators=(",", ":")).encode()


def verify_rejections(records: list[dict], source: list[dict], expected: dict[tuple, tuple[str, str]]) -> list[dict]:
    schema = Draft202012Validator(json.loads((CONTRACTS / "rejected-event-v1.schema.json").read_text()),
                                  format_checker=FormatChecker())
    indexed_source = {coordinates(row): row for row in source}
    actual = []
    for record in records:
        assert record["key_base64"] is None
        data = json.loads(b64decode(record["value_base64"]))
        schema.validate(data)
        coord = coordinates(data)
        assert (data["reason"], data["detail"]) == expected[coord]
        original = indexed_source[coord]["value_base64"]
        payload = b64decode(original) if original is not None else None
        assert data["payload_base64"] == (None if payload is None else encode(payload[:4096]))
        assert data["payload_size_bytes"] == len(payload or b"")
        assert data["truncated"] == (len(payload or b"") > 4096)
        actual.append(data)
    assert len(actual) == len(expected) and {coordinates(row) for row in actual} == expected.keys()
    return actual

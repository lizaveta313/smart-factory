"""Isolated PostgreSQL fixtures and row-by-row comparisons against the stream oracle."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
import json
import os
from pathlib import Path
from subprocess import CompletedProcess
from uuid import uuid4

from scripts.kafka_check import Compose

from .flink_support import isolated_stack
from .recovery_support import Recovery, Record
from .stream_reference import Event, oracle_anomalies, oracle_windows

WINDOW_KEY = ("device_id", "window_kind", "window_start")
ANOMALY_KEY = ("device_id", "event_id", "sensor")
TABLES = {
    "equipment_latest": (("device_id",), ("event_time", "published_at"), "first_persisted_at"),
    "window_aggregates": (WINDOW_KEY, ("window_start", "window_end"), "computed_at"),
    "anomalies": (ANOMALY_KEY, ("event_time",), "detected_at"),
}


@contextmanager
def stage6_stack(path: Path, **settings: str) -> Iterator[Recovery]:
    directory = Path(os.environ.get("POSTGRES_ARTIFACT_DIR", str(path)))
    with isolated_stack("stage6", postgres=True, startup_logs=directory, **({
        "POSTGRES_HOST": "postgres", "POSTGRES_PORT": "5432", "POSTGRES_USER": "smart_factory",
        "POSTGRES_DB": "smart_factory", "POSTGRES_PASSWORD": "local-development-only",
        "POSTGRES_WRITER_USER": "", "POSTGRES_WRITER_PASSWORD": "", "DEVICE_COUNT": "26",
        "FLINK_KAFKA_GROUP_ID": f"stage6-test-{uuid4().hex}",
    } | settings)) as stack:
        test = Recovery(stack, directory / stack.project, stage="stage6")
        try:
            yield test
        except Exception as error:
            test.evidence["test_error"] = str(error)
            test.directory.mkdir(parents=True, exist_ok=True)
            result = stack.run("--profile", "persistence", "logs", "--no-color", "postgres", "database-init", check=False)
            (test.directory / "postgres.log").write_text(result.stdout + result.stderr)
            raise
        finally:
            test.save()


def db_command(stack: Compose, action: str = "init", *extra: str, check: bool = True) -> CompletedProcess[str]:
    return stack.run("--profile", "persistence", "run", "--rm", "--no-deps", "-T",
                     "database-init", action, *extra, check=check)


def psql(stack: Compose, query: str, *, check: bool = True) -> CompletedProcess[str]:
    return stack.run("exec", "-T", "postgres", "psql", "-XAt", "-U", "smart_factory", "-d", "smart_factory",
                     "-v", "ON_ERROR_STOP=1", "-c", query, check=check)


def scalar(stack: Compose, query: str) -> str:
    return psql(stack, query).stdout.strip()


def rows(stack: Compose, select: str) -> list[dict]:
    return json.loads(scalar(stack, f"SELECT coalesce(jsonb_agg(t), '[]') FROM ({select}) AS t"))


def decode(records: list[Record]) -> list[Event]:
    return [json.loads(payload) for _, _, payload in records]


def actual_analytics(stack: Compose, devices: set[str]) -> dict[str, list[dict]]:
    tables = {}
    for table, (keys, timestamps, persistence) in TABLES.items():
        data = rows(stack, f"SELECT * FROM public.{table} ORDER BY {', '.join(keys)}")
        selected = [row for row in data if row["device_id"] in devices]
        for row in selected:
            for column in timestamps:
                row[column] = datetime.fromisoformat(row[column]).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            assert datetime.fromisoformat(row[persistence]).utcoffset().total_seconds() == 0
        tables[table] = selected
    return tables


def expected_analytics(events: list[Event]) -> dict[str, list[dict]]:
    anomalous = oracle_anomalies(events)
    keys = {(value["device_id"], value["event_id"]) for value in anomalous}
    latest: dict[str, dict] = {}
    for event in events:
        device = event["device_id"]
        old = latest.get(device)
        if old is None or (event["event_time"], event["event_id"]) > (old["event_time"], old["event_id"]):
            latest[device] = {field: event[field] for field in (
                "device_id", "event_id", "event_time", "published_at", "readings",
            )} | {"has_anomaly": (device, event["event_id"]) in keys}
    return {
        "equipment_latest": list(latest.values()), "window_aggregates": oracle_windows(events, 10) + oracle_windows(events, 60),
        "anomalies": anomalous,
    }


def compare_analytics(actual: dict[str, list[dict]], expected: dict[str, list[dict]]) -> dict[str, int]:
    for table, (keys, _, persistence) in TABLES.items():
        observed = {tuple(row[key] for key in keys): {k: v for k, v in row.items() if k != persistence}
                    for row in actual[table]}
        wanted = {tuple(row[key] for key in keys): row for row in expected[table]}
        assert len(observed) == len(actual[table]) and len(wanted) == len(expected[table])
        assert observed == wanted, table
    return {table: len(data) for table, data in actual.items()}

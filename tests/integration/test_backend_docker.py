"""HTTP contract, delivery and dependency recovery on isolated Compose stacks."""

from base64 import b64decode
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
import json
from math import ceil
import os
from pathlib import Path
from statistics import median
from time import perf_counter, sleep
from uuid import uuid4

import httpx
import pytest

from backend.models import UNITS, Sensor, utc_ms
from backend.pagination import decode
from processor.control import TERMINAL
from processor.models import epoch_ms
from producer.catalog import build_catalog
from scripts.kafka_check import Compose, coordinates
from .flink_support import BASE, REJECTED, TOPIC, ends, event, inject, isolated_stack, poll, read
from .postgres_support import actual_analytics, compare_analytics, db_command, expected_analytics, psql, rows, scalar
from .recovery_support import Recovery

pytestmark = [pytest.mark.docker, pytest.mark.skipif(os.getenv("RUN_BACKEND_DOCKER_TESTS") != "1",
                                                    reason="set RUN_BACKEND_DOCKER_TESTS=1")]
SETTINGS = {"COMPOSE_PROFILES": "", "BACKEND_PORT": "0", "POSTGRES_HOST": "postgres", "POSTGRES_PORT": "5432",
            "POSTGRES_DB": "smart_factory", "POSTGRES_USER": "smart_factory", "POSTGRES_PASSWORD": "local-development-only",
            "POSTGRES_WRITER_USER": "", "POSTGRES_WRITER_PASSWORD": "", "POSTGRES_READER_USER": "api_test_reader",
            "POSTGRES_READER_PASSWORD": "stage7-dedicated-reader-example", "BACKEND_METRICS_POLL_SECONDS": "2",
            "BACKEND_METRICS_STALE_SECONDS": "8", "BACKEND_METRICS_MAX_AGE_SECONDS": "20",
            "POSTGRES_POOL_TIMEOUT_SECONDS": "0.7", "POSTGRES_STATEMENT_TIMEOUT_MS": "1200",
            "JDBC_BATCH_SIZE": "100", "JDBC_BATCH_INTERVAL_MS": "700"}
PERIOD = {"from": "2024-01-02T03:04:00Z", "to": "2024-01-02T03:05:00Z"}
API_PATHS = ("overview", "equipment", "aggregates", "anomalies", "streaming/metrics")


@contextmanager
def start_api(stack: Compose, *, ready: bool = True) -> Iterator[httpx.Client]:
    stack.run("--profile", "apps", "up", "-d", "--build", "--wait", "--wait-timeout", "45", "backend", timeout=300)
    address = stack.run("port", "backend", "8000").stdout.strip()
    with httpx.Client(base_url="http://" + address, timeout=7, trust_env=False) as client:
        if ready:
            poll(lambda: client.get("/health/ready").status_code, lambda status: status == 200, "API readiness")
        yield client


def data(api: httpx.Client, path: str, **filters) -> dict:
    response = api.get("/api/v1/" + path, params=filters)
    assert response.status_code == 200, (response.request.url, response.status_code, response.text)
    assert response.headers["content-type"] == "application/json"
    return response.json()


def pages(api: httpx.Client, path: str, limit: int, **filters) -> list[dict]:
    result = []
    for _ in range(600):
        page = data(api, path, limit=limit, **filters)
        result.extend(page["items"])
        assert len(page["items"]) <= limit
        if page["next_cursor"] is None:
            return result
        filters["cursor"] = page["next_cursor"]
    raise AssertionError("pagination did not terminate")


def evidence_dir(tmp_path: Path, stack: Compose) -> Path:
    directory = Path(os.environ.get("BACKEND_ARTIFACT_DIR", str(tmp_path))) / stack.project
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def save_compose(stack: Compose, directory: Path) -> None:
    logs = stack.run("--profile", "apps", "--profile", "persistence", "logs", "--no-color", timeout=30, check=False)
    (directory / "backend-compose.log").write_text(logs.stdout + logs.stderr)


def check_reader(stack: Compose) -> dict[str, int]:
    results = {}
    for action, command in {
        "default_read_only": "SHOW default_transaction_read_only",
        "read_catalog": "SELECT count(*) FROM equipment",
        "insert": "INSERT INTO equipment VALUES ('denied', 'compressor', 'Denied', 1)",
        "update": "UPDATE equipment SET display_name = 'Denied' WHERE false",
        "delete": "DELETE FROM equipment WHERE false", "truncate": "TRUNCATE anomalies",
        "create": "CREATE TABLE public.api_denied (id integer)",
        "call": "CALL public.persist_final_window('motor-001','tumbling_10s',now(),now(),1,'{}')",
        "conflicts": "SELECT count(*) FROM window_result_conflicts",
    }.items():
        # Verify ACLs independently of default_transaction_read_only.
        sql = command if action == "default_read_only" else "BEGIN READ WRITE; " + command + "; ROLLBACK;"
        result = stack.run("exec", "-T", "-e", "PGPASSWORD=" + SETTINGS["POSTGRES_READER_PASSWORD"], "postgres",
                           "psql", "-XAt", "-h", "postgres", "-U", SETTINGS["POSTGRES_READER_USER"],
                           "-d", "smart_factory", "-v", "ON_ERROR_STOP=1", "-c", sql, check=False)
        if action in {"default_read_only", "read_catalog"}:
            assert result.returncode == 0
            if action == "default_read_only":
                assert result.stdout.strip() == "on"
        else:
            assert result.returncode != 0 and "permission denied" in result.stderr, result.stderr
        results[action] = result.returncode
    return results


FIXTURE = """
INSERT INTO equipment (device_id,device_type,display_name,profile_version)
SELECT 'extra-' || lpad(i::text, 3, '0'), 'conveyor', 'Extra ' || i, 1 FROM generate_series(1,501) i;
INSERT INTO equipment_latest (device_id,event_id,event_time,published_at,first_persisted_at,readings,has_anomaly) VALUES
    ('motor-001','00000000-0000-4000-8000-000000000001',now(),now()-interval '1 second',now(),'{"temperature_c":50}',false),
    ('pump-001','00000000-0000-4000-8000-000000000002',now(),now()-interval '1 second',now(),'{"pressure_bar":180}',true),
    ('compressor-001','00000000-0000-4000-8000-000000000003',now()-interval '2 minutes',now(),now(),'{"temperature_c":60}',false);
CALL persist_final_window('motor-001','tumbling_10s','2024-01-02T03:03:50Z','2024-01-02T03:04:00Z',2,
    '{"temperature_c":{"count":2,"avg":72.2,"min":58,"max":86.4},"power_kw":{"count":2,"avg":10,"min":10,"max":10}}');
CALL persist_final_window('motor-001','tumbling_10s','2024-01-02T03:03:50Z','2024-01-02T03:04:00Z',1,
    '{"temperature_c":{"count":1,"avg":72.2,"min":72.2,"max":72.2}}');
CALL persist_final_window('pump-001','tumbling_10s','2024-01-02T03:04:10Z','2024-01-02T03:04:20Z',3,
    '{"pressure_bar":{"count":3,"avg":90,"min":90,"max":90}}');
CALL persist_final_window('motor-001','tumbling_10s','2024-01-02T03:04:50Z','2024-01-02T03:05:00Z',9,
    '{"temperature_c":{"count":9,"avg":70,"min":70,"max":70}}');
CALL persist_final_window('motor-001','sliding_60s_10s','2024-01-02T03:03:10Z','2024-01-02T03:04:10Z',7,
    '{"temperature_c":{"count":7,"avg":75,"min":75,"max":75}}');
CALL persist_final_window('motor-001','sliding_60s_10s','0001-12-31 23:59:50 BC','0001-01-01 00:00:50+00',1,
    '{"temperature_c":{"count":1,"avg":75,"min":75,"max":75}}');
INSERT INTO anomalies VALUES
    ('motor-001','ffffffff-ffff-4fff-bfff-ffffffffffff','temperature_c','2024-01-02T03:04:30.123457Z',80,70,'above',1,now()),
    ('pump-001','00000000-0000-4000-8000-000000000002','pressure_bar','2024-01-02T03:04:30.123456Z',190,180,'above',2,now()),
    ('motor-001','00000000-0000-4000-8000-000000000001','temperature_c','2024-01-02T03:04:30.123456Z',40,45,'below',2,now()),
    ('motor-001','00000000-0000-4000-8000-000000000001','power_kw','2024-01-02T03:04:30.123456Z',15,10,'above',2,now()),
    ('motor-001','ffffffff-ffff-4fff-bfff-ffffffffffff','power_kw','2024-01-02T03:04:30.123456Z',5,10,'below',2,now()),
    ('motor-001','00000000-0000-4000-8000-000000000003','temperature_c','2024-01-02T03:04:00Z',80,70,'above',1,now()),
    ('motor-001','00000000-0000-4000-8000-000000000004','temperature_c','2024-01-02T03:05:00Z',80,70,'above',1,now());
ANALYZE equipment; ANALYZE window_aggregates; ANALYZE anomalies;
"""

EXPLAIN = """
import asyncio, json, os
from datetime import UTC, datetime
from backend.config import Settings
from backend.main import create_pool
from backend.pagination import AggregateQuery, AnomalyQuery, EquipmentQuery, IntervalQuery
from backend.repository import Repository

class Explain(Repository):
    async def rows(self, query, params, operation):
        rows = await super().rows('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + query, params, operation)
        print(json.dumps({operation: rows[0]['QUERY PLAN'][0]}))
        return rows

async def main():
    settings = Settings.from_env(os.environ)
    pool = await create_pool(settings)
    try:
        repo = Explain(settings, pool)
        start = datetime(2024, 1, 2, 3, 4, tzinfo=UTC)
        end = datetime(2024, 1, 2, 3, 5, tzinfo=UTC)
        for device in (None, 'motor-001'):
            await repo.equipment(end, EquipmentQuery(device_type='electric_motor'), device_id=device)
            await repo.overview(end, IntervalQuery(device_id=device), start, end)
            await repo.aggregates(AggregateQuery(device_id=device, sensor='temperature_c'), start, end, None)
            await repo.anomalies(AnomalyQuery(device_id=device), start, end, None)
    finally:
        await pool.close()

asyncio.run(main())
"""


def test_backend_postgres_contract(tmp_path: Path) -> None:
    stack = Compose(f"stage7-sql-{uuid4().hex[:12]}", settings=SETTINGS | {"DEVICE_COUNT": "20"})
    directory = evidence_dir(tmp_path, stack)
    try:
        stack.run("up", "-d", "--wait", "postgres", timeout=90)
        with start_api(stack, ready=False) as api:
            assert api.get("/health/live").json() == {"status": "ok"}
            assert api.get("/health/ready").status_code == 503
            stack.run("--profile", "persistence", "build", "database-init", timeout=300)
            db_command(stack)
            db_command(stack)
            poll(lambda: api.get("/health/ready").status_code, lambda code: code == 200, "schema installed")
            privileges = check_reader(stack)
            psql(stack, f"REVOKE SELECT ON public.anomalies FROM {SETTINGS['POSTGRES_READER_USER']}")
            assert api.get("/health/ready").json() == {"status": "unavailable", "database": "schema_not_ready"}
            assert api.get("/api/v1/anomalies").status_code == 503
            db_command(stack)
            assert api.get("/health/ready").status_code == 200
            assert data(api, "aggregates", **PERIOD) == {"items": [], "next_cursor": None}
            psql(stack, FIXTURE)
            catalog = data(api, "equipment", limit=500)
            after = data(api, "equipment", limit=500, cursor=catalog["next_cursor"])
            expected = rows(stack, "SELECT device_id FROM equipment ORDER BY device_id")
            assert [{"device_id": item["device_id"]} for item in catalog["items"] + after["items"]] == expected
            assert len(catalog["items"]) == 500 and after["next_cursor"] is None
            assert len({item["as_of"] for item in catalog["items"] + after["items"]}) == 1
            assert {item["device_id"] for item in data(api, "equipment", status="normal")["items"]} == {"motor-001"}
            assert data(api, "equipment", device_type="hydraulic_pump", status="warning")["items"][0]["device_id"] == "pump-001"
            assert data(api, "equipment/compressor-001")["status"] == "inactive"
            assert data(api, "equipment/cooling-001")["latest"] is None
            assert api.get("/api/v1/equipment/unknown").status_code == 404
            assert api.get("/api/v1/equipment/Invalid").status_code == 422
            start_page = data(api, "equipment", limit=1, device_type="electric_motor")
            token = decode(start_page["next_cursor"])
            boundary = (token.as_of - timedelta(seconds=30)).isoformat()
            psql(stack, f"UPDATE equipment_latest SET event_time='{boundary}',device_id='motor-002' WHERE device_id='motor-001'")
            item = data(api, "equipment", limit=1, device_type="electric_motor", cursor=start_page["next_cursor"])["items"][0]
            assert item["device_id"] == "motor-002" and item["status"] == "normal" and item["as_of"] == start_page["items"][0]["as_of"]
            assert api.get("/api/v1/equipment", params={"cursor": start_page["next_cursor"]}).status_code == 422
            psql(stack, "INSERT INTO equipment VALUES ('a-before-cursor','electric_motor','Earlier',1)")
            continuation = pages(api, "equipment", 500, device_type="electric_motor", cursor=start_page["next_cursor"])
            assert "a-before-cursor" not in {item["device_id"] for item in continuation}
            assert data(api, "equipment", device_type="electric_motor", limit=1)["items"][0]["device_id"] == "a-before-cursor"
            overview = data(api, "overview", **PERIOD)
            assert (overview["known_devices"], overview["finalized_events"], overview["anomaly_count"]) == (522, 5, 6)
            assert data(api, "overview", device_type="electric_motor", device_id="pump-001", **PERIOD)["known_devices"] == 0
            assert data(api, "overview", device_id="motor-001", **PERIOD)["finalized_events"] == 2
            windows = pages(api, "aggregates", 1, **PERIOD)
            assert [(r["device_id"], r["event_count"]) for r in windows] == [("motor-001", 2), ("pump-001", 3)]
            assert scalar(stack, "SELECT count(*) FROM window_result_conflicts") == "1"
            filtered, = data(api, "aggregates", sensor="temperature_c", device_type="electric_motor", **PERIOD)["items"]
            assert set(filtered["stats"]) == {"temperature_c"} and filtered["event_count"] == 2
            assert data(api, "aggregates", sensor="humidity_pct", device_id="motor-001", **PERIOD)["items"] == []
            assert data(api, "aggregates", window_kind="sliding_60s_10s", **PERIOD)["items"][0]["event_count"] == 7
            anomalies = pages(api, "anomalies", 1, **PERIOD)
            anomaly_sql = rows(stack, "SELECT device_id,event_id,sensor,event_time,threshold,profile_version FROM anomalies "
                               "WHERE event_time >= '2024-01-02T03:04:00Z' AND event_time < '2024-01-02T03:05:00Z' "
                               "ORDER BY event_time DESC, device_id,event_id,sensor")
            for row in anomaly_sql:
                row["event_time"] = utc_ms(datetime.fromisoformat(row["event_time"]))
            assert [{key: row[key] for key in anomaly_sql[0]} for row in anomalies] == anomaly_sql
            assert len(anomalies) == 6 and {r["unit"] for r in anomalies} == {"°C", "kW", "bar"}
            below, = data(api, "anomalies", device_id="motor-001", device_type="electric_motor", sensor="temperature_c",
                          direction="below", **PERIOD)["items"]
            assert below["threshold"] == 45 and below["profile_version"] == 2
            first = data(api, "anomalies", limit=1, **PERIOD)
            assert data(api, "anomalies", limit=500, cursor=first["next_cursor"])["items"] == anomalies[1:]
            for path, query in [("anomalies", {"to": "2024-01-02T03:04:59Z"}), ("aggregates", {}), ("anomalies", {"direction": "above"})]:
                assert api.get("/api/v1/" + path, params={"cursor": first["next_cursor"], **query}).status_code == 422
            old = api.get("/api/v1/aggregates", params={"from": "0001-01-01T00:00:00Z", "to": "0001-01-01T00:01:00Z",
                                                         "window_kind": "sliding_60s_10s"})
            assert old.status_code == 500 and old.json()["error"]["code"] == "timestamp_out_of_range"
            psql(stack, "UPDATE equipment_latest SET published_at=first_persisted_at+interval '1 millisecond'")
            skew = poll(lambda: data(api, "streaming/metrics"), lambda value: value["latest_write_latency_samples"] == 3
                        and value["latest_write_latency_p50_ms"] is None, "clock skew sample")
            assert skew["latest_write_latency_p95_ms"] is None
            plans = stack.run("exec", "-T", "backend", "python", "-c", EXPLAIN, timeout=30).stdout
            (directory / "query-plans.jsonl").write_text(plans)
            stack.run("stop", "postgres")
            start = perf_counter()
            assert api.get("/health/ready").status_code == 503
            ready_degraded_ms = (perf_counter() - start) * 1000
            assert ready_degraded_ms < 3500
            assert api.get("/health/live").status_code == 200
            wait = perf_counter()
            stack.run("stop", "backend", timeout=18)
            shutdown_ms = (perf_counter() - wait) * 1000
            shutdown = stack.run("--profile", "apps", "logs", "--no-color", "backend").stdout
            assert "Application shutdown complete." in shutdown
            assert shutdown_ms < 15_000
            (directory / "sql-contract.json").write_text(json.dumps({"reader_exit_codes": privileges, "overview": overview,
                "catalog_rows": len(expected), "window_rows": len(windows), "anomaly_rows": len(anomalies),
                "clock_skew": skew, "degraded_readiness_ms": ready_degraded_ms, "graceful_shutdown_ms": shutdown_ms}, indent=2))
    finally:
        save_compose(stack, directory)
        stack.run("--profile", "apps", "--profile", "persistence", "down", "--volumes", "--rmi", "local", timeout=85)


def measure(api: httpx.Client, period: dict[str, str]) -> dict:
    def request(path: str) -> tuple[str, float]:
        start = perf_counter()
        data(api, path, **(period if path in {"overview", "aggregates", "anomalies"} else {}))
        return path, (perf_counter() - start) * 1000

    result = {}
    for workers in (1, 8):
        with ThreadPoolExecutor(max_workers=workers) as pool:
            samples = list(pool.map(request, API_PATHS * 20))
        summary = {}
        for path in API_PATHS:
            times = sorted(ms for item, ms in samples if item == path)
            summary[path] = {"n": len(times), "median_ms": round(median(times), 3),
                             "p95_ms": round(times[ceil(0.95 * len(times)) - 1], 3)}
        result[str(workers)] = summary
    return result


def reconcile_http(api: httpx.Client, pg: dict[str, list[dict]], population: set[str], period: dict[str, str]) -> dict:
    equipment = pages(api, "equipment", 7)
    observed = {item["device_id"]: item["latest"] for item in equipment if item["device_id"] in population}
    for row in pg["equipment_latest"]:
        latest = {key: value for key, value in row.items() if key != "device_id"}
        latest["first_persisted_at"] = utc_ms(datetime.fromisoformat(latest["first_persisted_at"]))
        assert observed[row["device_id"]] == latest
    assert data(api, "equipment/motor-001")["latest"] == observed["motor-001"]
    for kind in ("tumbling_10s", "sliding_60s_10s"):
        wanted = sorted([{k: v for k, v in row.items() if k != "computed_at"} for row in pg["window_aggregates"]
                         if row["window_kind"] == kind], key=lambda row: (row["window_end"], row["device_id"]))
        actual = pages(api, "aggregates", 13, window_kind=kind, **period)
        assert actual == wanted
    wanted = {(row["device_id"], row["event_id"], row["sensor"]): row for row in pg["anomalies"]}
    actual = pages(api, "anomalies", 3, **period)
    for row in actual:
        expected = wanted.pop((row["device_id"], row["event_id"], row["sensor"]))
        unit = UNITS[Sensor(row["sensor"])]
        assert row == expected | {"detected_at": utc_ms(datetime.fromisoformat(expected["detected_at"])), "unit": unit}
    assert not wanted
    overview = data(api, "overview", **period)
    assert overview["known_devices"] == 26 and overview["pipeline_status"] == "running"
    assert overview["finalized_events"] == sum(row["event_count"] for row in pg["window_aggregates"]
                                               if row["window_kind"] == "tumbling_10s")
    assert overview["anomaly_count"] == len(pg["anomalies"])
    return overview


def verify_dependencies(test: Recovery, api: httpx.Client) -> dict:
    stack = test.stack
    timing = perf_counter()
    stack.run("stop", "postgres")
    assert api.get("/health/live").status_code == 200 and api.get("/health/ready").status_code == 503
    assert api.get("/api/v1/equipment").status_code == 503
    db_down = poll(lambda: data(api, "streaming/metrics"), lambda value: value["database_status"] != "ok", "PostgreSQL outage")
    assert db_down["flink_status"] == "ok"
    after_db = perf_counter()
    stack.run("stop", "jobmanager")
    both_down = poll(lambda: data(api, "streaming/metrics"),
                     lambda value: value["flink_status"] != "ok" and value["database_status"] != "ok", "both metrics sources down")
    assert api.get("/health/live").status_code == 200 and api.get("/health/ready").status_code == 503
    degraded = perf_counter()
    stack.run("up", "-d", "--wait", "--wait-timeout", "65", "postgres", timeout=75)
    poll(lambda: api.get("/health/ready").status_code, lambda code: code == 200, "PostgreSQL recovery", timeout=40)
    assert data(api, "overview")["pipeline_status"] == "unknown"
    flink_down = poll(lambda: data(api, "streaming/metrics"),
                      lambda value: value["database_status"] == "ok" and value["flink_status"] != "ok", "only Flink unavailable")
    assert api.get("/api/v1/equipment").status_code == 200
    stack.run("start", "jobmanager")
    restored = poll(lambda: data(api, "streaming/metrics"),
                    lambda value: value["database_status"] == value["flink_status"] == "ok", "both sources recovered", timeout=55)
    return {"postgres_down": db_down, "both_down": both_down, "flink_down": flink_down, "recovered": restored,
            "postgres_outage_observed_s": round(after_db - timing, 3), "flink_outage_observed_s": round(degraded - after_db, 3)}


def compare_flink(test: Recovery, api: httpx.Client, job_id: str, count: int, accepted: int) -> dict:
    sample = poll(lambda: data(api, "streaming/metrics"), lambda value: value["received_total"] == count
                  and value["accepted_total"] == accepted and value["accepted_per_second"] is not None, "Flink counters")
    assert sample["job_id"] == job_id and sample["job_status"] == "RUNNING" and sample["parallelism"] == 2
    cluster = test.api.request("overview")
    assert (sample["task_managers"], sample["slots_total"], sample["slots_available"]) == (
        cluster["taskmanagers"], cluster["slots-total"], cluster["slots-available"])
    for operator, counters in {"validate-records": ("received_total", "invalid_total"),
                               "process-telemetry": ("accepted_total", "duplicate_total", "too_late_total")}.items():
        ids = tuple(f"{operator}.{name}" for name in counters)
        vertex = test.vertex(job_id, operator)
        metrics = [test.api.metrics(f"jobs/{job_id}/vertices/{vertex['id']}/subtasks/{i}", counters)
                   for i in range(vertex["parallelism"])]
        for counter, metric_id in zip(counters, ids, strict=True):
            value = sum(int(row[metric_id]) for row in metrics) if all(metric_id in row for row in metrics) else None
            assert sample[counter] == value
    source = test.vertex(job_id, "Source: factory_raw_kafka")
    pending = [test.api.metrics(f"jobs/{job_id}/vertices/{source['id']}/subtasks/{index}", ("pendingRecords",))
               for index in range(source["parallelism"])]
    test.evidence["source_pending_by_subtask"] = pending
    assert all(len(metrics) == 1 for metrics in pending), pending
    expected_pending = sum(int(value) for metrics in pending for value in metrics.values())
    assert expected_pending >= 0
    sample = poll(lambda: data(api, "streaming/metrics"),
                  lambda value: value["source_pending_records"] == expected_pending, "Kafka pending records")
    checkpoints = test.api.checkpoints(job_id)
    checkpoint = [row for row in checkpoints["history"] if row["status"] == "COMPLETED"]
    assert sample["last_completed_checkpoint_at"] in {
        utc_ms(datetime.fromtimestamp(row["latest_ack_timestamp"] / 1000, UTC)) for row in checkpoint}
    assert sample["failed_checkpoints_total"] == checkpoints["counts"]["failed"]
    return sample


def test_backend_live_flink_and_recovery(tmp_path: Path) -> None:
    root = Path(os.environ.get("BACKEND_ARTIFACT_DIR", str(tmp_path)))
    # The existing JDBC trace mode accepts the Stage 6 test-group namespace.
    group = f"stage6-test-{uuid4().hex}"
    with isolated_stack("stage7", postgres=True, startup_logs=root, **(SETTINGS | {"DEVICE_COUNT": "26",
                        "FLINK_KAFKA_GROUP_ID": group})) as stack:
        directory = evidence_dir(tmp_path, stack)
        test = Recovery(stack, directory, stage="stage6")
        try:
            db_command(stack)
            with start_api(stack) as api:
                live_scenario(test, api)
        finally:
            save_compose(stack, directory)
            test.save()


def live_scenario(test: Recovery, api: httpx.Client) -> None:
    stack = test.stack
    assert api.get("/health/live").status_code == api.get("/health/ready").status_code == 200
    assert api.get("/docs").status_code == 200 and len(api.get("/openapi.json").json()["paths"]) == 8
    job_id = test.start()
    poll(lambda: data(api, "streaming/metrics"), lambda value: value["job_id"] == job_id, "job selection")
    start = ends(stack, TOPIC)
    run_id = str(uuid4())
    config = {"DEVICE_COUNT": "20", "EVENTS_PER_SECOND": "100", "RANDOM_SEED": "42", "RUN_ID": run_id,
              "ANOMALY_PROBABILITY": "0.01", "LATE_EVENT_PROBABILITY": "0.02", "START_TIME_UTC": ""}
    options = [arg for key, value in config.items() for arg in ("-e", f"{key}={value}")]
    with ThreadPoolExecutor(max_workers=1) as pool:
        producer = pool.submit(stack.run, "run", "--rm", "--no-deps", "-T", *options, "kafka-producer", "--sink",
                               "kafka", "--count", "1000", timeout=65)
        live_rates = {}
        while not producer.done():
            snap = data(api, "streaming/metrics")
            if snap["flink_status"] == "ok" and snap["accepted_per_second"] is not None:
                live_rates[snap["flink_observed_at"]] = snap["accepted_per_second"]
            sleep(0.35)
        result = producer.result()
    stats, = [json.loads(line) for line in result.stderr.splitlines() if '"kind":"finished"' in line]
    end = ends(stack, TOPIC)
    records = read(stack, TOPIC, start, end)
    assert len(records) == stats["acknowledged_total"] == stats["generated_total"] == 1000
    test.evidence.update(run_id=run_id, producer=stats, offsets={"start": start, "end": end}, live_rates=live_rates)
    assert any(rate > 0 for rate in live_rates.values()), live_rates
    by_coord = {coordinates(row): json.loads(b64decode(row["value_base64"])) for row in records}
    outcomes = test.outcomes(records)
    counts = Counter(row["outcome"] for row in outcomes)
    test.evidence["outcomes"] = counts
    main = [by_coord[coordinates(row)] for row in outcomes if row["outcome"] == "accepted"]
    for outcome in outcomes:
        timestamp = datetime.fromisoformat(by_coord[coordinates(outcome)]["event_time"])
        expected = "accepted" if epoch_ms(timestamp) > outcome["watermark_ms"] else "too_late"
        assert outcome["outcome"] == expected
    oracle = expected_analytics(main)
    population = {device.device_id for device in build_catalog(20)}
    current = poll(lambda: data(api, "equipment")["items"], lambda items: sum(
        item["device_id"] in population and item["latest"] is not None for item in items) == 20, "live latest")
    live_statuses = Counter(item["status"] for item in current if item["device_id"] in population)
    assert live_statuses["normal"] + live_statuses["warning"] == 20
    latency_sample = poll(lambda: data(api, "streaming/metrics"),
                          lambda item: item["latest_write_latency_samples"] == 20, "live latency sample")
    sample_end = datetime.fromisoformat(latency_sample["database_observed_at"])
    sample_start = sample_end - timedelta(seconds=latency_sample["latest_write_latency_window_s"])
    independent, = rows(stack, f"""
       SELECT count(*) AS samples, percentile_cont(0.5) WITHIN GROUP (ORDER BY delay) AS p50,
              percentile_cont(0.95) WITHIN GROUP (ORDER BY delay) AS p95
       FROM (SELECT extract(epoch FROM first_persisted_at - published_at) * 1000 AS delay FROM equipment_latest
             WHERE published_at >= '{sample_start.isoformat()}' AND published_at < '{sample_end.isoformat()}'
               AND first_persisted_at >= '{sample_start.isoformat()}' AND first_persisted_at < '{sample_end.isoformat()}') delays
    """)
    assert independent["samples"] == 20
    for p in ("p50", "p95"):
        assert latency_sample[f"latest_write_latency_{p}_ms"] == pytest.approx(independent[p])
    test.evidence.update(live_statuses=live_statuses, latency=independent)
    metrics = compare_flink(test, api, job_id, 1000, counts["accepted"])
    test.collect("before_restart", job_id)
    last_end = max(datetime.fromisoformat(row["window_end"]) for row in oracle["window_aggregates"])
    now = poll(lambda: datetime.now(UTC), lambda observed: observed >= last_end + timedelta(seconds=5),
               "tail wall clock", timeout=75)
    prior, _ = test.traces()
    tail = inject(stack, [(partition, *event(20 + partition, epoch_ms(now) - epoch_ms(BASE))) for partition in range(6)])
    test.evidence["tail_offsets"] = tail
    assert {row["outcome"] for row in test.outcomes(tail, prior)} == {"accepted"}
    test.watermark(job_id, epoch_ms(last_end) - 1)
    pg = poll(lambda: actual_analytics(stack, population), lambda value: all(
        len(value[table]) == len(expected) for table, expected in oracle.items()), "canonical SQL rows", timeout=45)
    reconciled = compare_analytics(pg, oracle)
    period = {"from": utc_ms(min(datetime.fromisoformat(row["event_time"]) for row in main) - timedelta(minutes=1)),
              "to": utc_ms(last_end + timedelta(seconds=1))}
    overview = reconcile_http(api, pg, population, period)
    dlq = read(stack, REJECTED, {i: 0 for i in range(3)}, ends(stack, REJECTED))
    assert len(dlq) == counts["too_late"]
    throughputs = measure(api, period)
    connections = int(scalar(stack, "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'smart-factory-api'"))
    assert 1 <= connections <= 8
    burst = [data(api, "streaming/metrics")["flink_observed_at"] for _ in range(20)]
    assert all(burst) and len(set(burst)) < len(burst)
    test.evidence.update(cached_observations_in_20_requests=len(set(burst)), active_pool_connections=connections,
                         dlq_rows=len(dlq), db_rows=reconciled,
                         windows=Counter(row["window_kind"] for row in pg["window_aggregates"]), overview=overview,
                         sample=metrics, http=throughputs)

    def recovery_state() -> dict:
        job = test.api.job(job_id)
        assert job["jid"] == job_id
        assert job["state"] not in TERMINAL, test.api.request(f"jobs/{job_id}/exceptions")
        attempts = {}
        for operator in ("process-telemetry", "Source: factory_raw_kafka"):
            vertex, = [v for v in job["vertices"] if operator in v["name"]]
            subtasks = test.api.request(f"jobs/{job_id}/vertices/{vertex['id']}")["subtasks"]
            attempts[operator] = {row["subtask"]: {key: row.get(key) for key in ("attempt", "status", "taskmanager-id")}
                                  for row in subtasks}
        checkpoints = test.api.checkpoints(job_id)
        return {"job_id": job_id, "state": job["state"], "attempts": attempts,
                "all_running": job["state"] == "RUNNING" and all(
                    v["tasks"].get("RUNNING", 0) == v["parallelism"] for v in job["vertices"]),
                "completed": checkpoints["latest"]["completed"], "restored": checkpoints["latest"]["restored"],
                "restore_count": checkpoints["counts"]["restored"]}

    expected_offsets = ends(stack, TOPIC)
    test.evidence["checkpointed_offsets_before_restart"] = test.group_offsets(expected_offsets)
    before = recovery_state()
    test.evidence["recovery_before"] = before
    assert before["all_running"] and before["completed"] and before["completed"]["state_size"] > 0, before
    assert all(set(rows) == {0, 1} and all(row["status"] == "RUNNING" for row in rows.values())
               for rows in before["attempts"].values()), before
    before_attempts = tuple(row["attempt"] for row in before["attempts"]["process-telemetry"].values())
    stack.run("kill", "-s", "SIGKILL", "taskmanager")
    poll(lambda: test.api.request("overview"), lambda status: status["taskmanagers"] == 0, "TaskManager removal", timeout=65)
    stack.run("start", "taskmanager")

    def recovered(current: dict) -> bool:
        test.evidence["recovery_after"] = current
        restored = current["restored"]
        return (current["all_running"] and current["restore_count"] > before["restore_count"]
                and restored is not None and not restored["is_savepoint"]
                and restored["id"] >= before["completed"]["id"]
                and all(current["attempts"][operator].keys() == previous.keys() and all(
                    current["attempts"][operator][index]["status"] == "RUNNING"
                    and current["attempts"][operator][index]["attempt"] > row["attempt"]
                    for index, row in previous.items()) for operator, previous in before["attempts"].items()))

    # ResourceManager removal can be visible while the job REST view still reports the old RUNNING attempts.
    # Use the same recovery deadline as FlinkRest.wait_state and require evidence of a checkpoint restore.
    recovery = poll(recovery_state, recovered, "same job with new running attempts restored from checkpoint",
                    timeout=test.api.timeout)
    after_attempts = tuple(row["attempt"] for row in recovery["attempts"]["process-telemetry"].values())
    assert max(after_attempts) > max(before_attempts)
    after_restart = poll(lambda: data(api, "streaming/metrics"), lambda value: value["job_id"] == job_id
                         and value["job_status"] == "RUNNING" and value["flink_status"] == "ok"
                         and value["accepted_per_second"] is None, "new attempts reset rate")
    test.collect("after_restart", job_id)
    test.evidence.update(attempts_before=before_attempts, attempts_after=after_attempts, restarted=after_restart)
    test.evidence["recovered_offsets"] = test.group_offsets(expected_offsets)
    assert ends(stack, TOPIC) == expected_offsets
    recovered_dlq = read(stack, REJECTED, {i: 0 for i in range(3)}, ends(stack, REJECTED))
    assert sorted(recovered_dlq, key=coordinates) == sorted(dlq, key=coordinates)
    test.evidence["recovered_db_rows"] = compare_analytics(actual_analytics(stack, population), oracle)
    snapshot = test.cli("stop", job_id)["path"]
    poll(lambda: data(api, "overview")["pipeline_status"], lambda status: status == "stopped", "stopped job")
    stack.run("up", "-d", "--no-deps", "--scale", "taskmanager=2", "taskmanager", timeout=60)
    poll(lambda: test.api.request("overview"), lambda cluster: cluster["slots-available"] >= 4,
         "four available slots for restore", timeout=50)
    restored = test.start(parallelism=4, snapshot=snapshot)
    assert restored != job_id
    rescaled = poll(lambda: data(api, "streaming/metrics"), lambda value: value["job_id"] == restored
                    and value["job_status"] == "RUNNING", "restore and rescale")
    assert rescaled["parallelism"] == 4 and rescaled["accepted_per_second"] is None
    test.collect("before_dependency_faults", restored)
    test.evidence["rescaled"] = rescaled
    test.evidence["dependencies"] = verify_dependencies(test, api)

import asyncio
import base64
from datetime import UTC, datetime, timedelta
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import httpx
import pytest
from jsonschema import Draft202012Validator
from pydantic import ValidationError
from psycopg import errors

from backend.collector import Collector, Source
from backend.config import Settings
from backend.diagnostics import ApiError, database_unavailable
from backend.flink import FlinkClient, FlinkObservationError, Observation, epoch_ms, natural, pipeline_status, throughput
from backend.main import create_app
from backend.models import FlinkMetrics, Latest, Sensor
from backend.pagination import AggregateToken, AnomalyToken, IntervalQuery, decode, encode, time_range
from backend.repository import Repository

NOW = datetime(2026, 12, 9, 10, 0, 0, 123456, tzinfo=UTC)
UID = UUID("00000000-0000-4000-8000-000000000001")
JID = "0" * 32
VERTEX = "1" * 32


@pytest.mark.parametrize("env", [
    {"POSTGRES_POOL_MIN_SIZE": "3", "POSTGRES_POOL_MAX_SIZE": "2"},
    {"FLINK_REST_TIMEOUT_SECONDS": "inf"}, {"BACKEND_METRICS_POLL_SECONDS": "-1"},
    {"BACKEND_METRICS_STALE_SECONDS": "1"}, {"BACKEND_METRICS_MAX_AGE_SECONDS": "1"},
    {"BACKEND_EQUIPMENT_ACTIVITY_SECONDS": "0"}, {"POSTGRES_STATEMENT_TIMEOUT_MS": "0"},
    {"POSTGRES_READER_USER": "api"}, {"POSTGRES_READER_PASSWORD": "private-secret"},
    {"FLINK_REST_URL": "http://api:private-secret@local"}, {"BACKEND_LOG_LEVEL": "unknown"},
])
def test_invalid_settings(env: dict[str, str]) -> None:
    with pytest.raises(ValueError) as error:
        Settings.from_env(env)
    assert "private-secret" not in str(error.value)


def test_no_admin_fallback_and_hidden_password() -> None:
    assert Settings.from_env({"POSTGRES_PASSWORD": "admin-secret"}).postgres is None
    settings = Settings.from_env({"POSTGRES_READER_USER": "api", "POSTGRES_READER_PASSWORD": "reader-secret"})
    assert settings.postgres is not None and settings.postgres.user == "api"
    assert "reader-secret" not in repr(settings)
    assert settings.activity_seconds == 30


def test_latest_utc_uuid_and_finite_values() -> None:
    fields = dict(event_id=UID, event_time=NOW, published_at=NOW, first_persisted_at=NOW,
                  readings={"temperature_c": 12.5}, has_anomaly=False)
    result = Latest(**fields).model_dump(mode="json")
    assert result["event_id"] == str(UID) and not result["has_anomaly"]
    assert result["event_time"] == "2026-12-09T10:00:00.123Z"
    for number in (float("inf"), float("nan")):
        with pytest.raises(ValidationError):
            Latest(**(fields | {"readings": {"temperature_c": number}}))


def test_range_and_cursor_preserve_precision() -> None:
    start = NOW - timedelta(seconds=3)
    assert time_range(IntervalQuery(), NOW, 7) == (NOW - timedelta(hours=1), NOW)
    assert time_range(IntervalQuery.model_validate({"from": start}), NOW, 7) == (start, NOW)
    assert time_range(IntervalQuery(to=start), NOW, 7) == (start - timedelta(hours=1), start)
    assert time_range(IntervalQuery.model_validate({"from": NOW - timedelta(days=7), "to": NOW}), NOW, 7)[1] == NOW
    anomaly = AnomalyToken(start=start, end=NOW, filters={"sensor": "temperature_c"},
                           position=(start + timedelta(microseconds=1), "motor-001", UID, Sensor.TEMPERATURE))
    assert decode(encode(anomaly)) == anomaly
    assert time_range(IntervalQuery(), NOW + timedelta(hours=1), 30, anomaly) == (start, NOW)
    with pytest.raises(ApiError, match="validation_error"):
        time_range(IntervalQuery(to=start), NOW, 30, anomaly)
    aggregate = AggregateToken(start=start, end=NOW, filters={}, position=(NOW, "motor-001"))
    with pytest.raises(ApiError, match="validation_error"):
        time_range(IntervalQuery(), NOW, 7, aggregate)


@pytest.mark.parametrize("change", [{"version": True}, {"version": 2}, {"version": "1"},
                                     {"endpoint": "overview"}, {"position": ["not-time", "motor-001"]},
                                     {"position": [NOW.isoformat(), "motor-001", "bad-uuid", "temperature_c"]}])
def test_invalid_cursor_payload(change: dict) -> None:
    token = {"version": 1, "endpoint": "anomalies", "start": NOW.isoformat(), "end": NOW.isoformat(),
             "filters": {}, "position": [NOW.isoformat(), "motor-001", str(UID), "temperature_c"]} | change
    raw = base64.urlsafe_b64encode(json.dumps(token).encode()).decode().rstrip("=")
    with pytest.raises(ApiError, match="validation_error"):
        decode(raw)


def test_contract_and_errors() -> None:
    app = create_app(Settings.from_env({}))
    repo = SimpleNamespace(
        readiness=AsyncMock(return_value="schema_not_ready"), equipment=AsyncMock(return_value=[]),
        overview=AsyncMock(return_value={"known_devices": 0, "active_devices": 0,
                                        "finalized_events": 0, "anomaly_count": 0}),
        aggregates=AsyncMock(return_value=[]), anomalies=AsyncMock(return_value=[]),
    )
    app.state.repository = repo
    app.state.collector = Collector(Settings.from_env({}), repo, None, clock=lambda: NOW)
    async def verify() -> None:
        async with httpx.AsyncClient(base_url="http://test", transport=httpx.ASGITransport(app=app)) as client:
            assert (await client.get("/health/live")).json() == {"status": "ok"}
            assert (await client.get("/health/ready")).json() == {"status": "unavailable", "database": "schema_not_ready"}
            repo.readiness.return_value = "ok"
            assert (await client.get("/health/ready")).json() == {"status": "ok", "database": "ok"}
            for path in ("equipment", "aggregates", "anomalies"):
                response = await client.get(f"/api/v1/{path}")
                assert response.headers["content-type"] == "application/json"
                assert response.json() == {"items": [], "next_cursor": None}
            response = await client.get("/api/v1/overview", params={"to": "2026-12-09T12:00:00.876543+03:00"})
            assert response.json() == {"as_of": "2026-12-09T10:00:00.123Z", "from": "2026-12-09T08:00:00.876Z",
                                       "to": "2026-12-09T09:00:00.876Z", "known_devices": 0, "active_devices": 0,
                                       "finalized_events": 0, "anomaly_count": 0, "pipeline_status": "unknown"}
            metrics = (await client.get("/api/v1/streaming/metrics")).json()
            assert metrics["flink_status"] == metrics["database_status"] == "unavailable"
            assert metrics["job_id"] is None and metrics["latest_write_latency_samples"] is None
            assert (await client.get("/api/v1/equipment/unknown-1")).json()["error"]["code"] == "device_not_found"
            assert (await client.get("/api/v1/equipment/ABC")).status_code == 422
            assert (await client.get("/api/v1/aggregates?limit=0")).status_code == 422
            assert (await client.get("/api/v1/anomalies?limit=501")).status_code == 422
            for path, params in [
                ("overview", {"from": "2026-02-29T00:00:00Z"}), ("overview", {"to": "2026-12-09T00:00:00"}),
                ("overview", {"to": "2026-12-09T00:00:00+02:99"}), ("overview", {"to": 12345}),
                ("overview", {"from": NOW.isoformat()}), ("overview", {"from": "2026-12-10T00:00:00Z"}),
                ("aggregates", {"from": "2026-12-02T00:00:00Z"}), ("anomalies", {"from": "2026-11-09T00:00:00Z"}),
                ("equipment", {"device_type": "changed"}), ("equipment", {"cursor": "!"}),
                ("equipment", {"cursor": "a" * 2049}), ("aggregates", {"sensor": "wrong"}),
                ("anomalies", {"direction": "wrong"}),
            ]:
                response = await client.get(f"/api/v1/{path}", params=params)
                assert response.status_code == 422, (path, params, response.json())
                assert response.json()["error"]["details"]
            repo.overview.side_effect = database_unavailable()
            assert (await client.get("/api/v1/overview")).status_code == 503
            repo.overview.side_effect = RuntimeError("credential-should-not-leak")
            response = await client.get("/api/v1/overview")
            assert response.status_code == 500 and "credential-should-not-leak" not in response.text
            assert "X-Request-ID" in response.headers
            schema = (await client.get("/openapi.json")).json()
            assert len(schema["paths"]) == 8
            assert set(schema["paths"]["/api/v1/equipment/{device_id}"]["get"]["responses"]) == {"200", "404", "422", "500", "503"}
            assert {p["name"] for p in schema["paths"]["/api/v1/aggregates"]["get"]["parameters"]} == {
                "device_id", "device_type", "window_kind", "sensor", "from", "to", "limit", "cursor",
            }
            assert (await client.get("/docs")).status_code == 200
            repo.overview.side_effect = None
            repo.equipment.return_value = [{"device_id": "motor-001", "device_type": "electric_motor",
                                            "display_name": "Motor 001", "status": "no_data", "event_id": None}]
            for path, routespec in schema["paths"].items():
                allowed = routespec["get"]["responses"]["200"]["content"]["application/json"]["schema"]
                result = await client.get(path.replace("{device_id}", "motor-001"))
                assert result.status_code == 200 and result.headers["content-type"] == "application/json"
                Draft202012Validator({**schema, **allowed}).validate(result.json())

    asyncio.run(verify())


@pytest.mark.parametrize("state,expected", [("RUNNING", "running"), ("RESTARTING", "recovering"),
                                            ("CANCELED", "stopped"), ("UNRECOGNIZED", "unknown")])
def test_flink_states(state: str, expected: str) -> None:
    assert pipeline_status(state) == expected


def test_flink_baseline() -> None:
    identity = (JID, 1, 2, ((VERTEX, ((0, 0, 1, "tm"), (1, 0, 1, "tm"))),))
    baseline = Observation(FlinkMetrics(), "running", 2.0, identity, (10, 20))
    assert throughput(baseline, Observation(FlinkMetrics(), "running", 4.0, identity, (13, 21))) == 2
    assert throughput(baseline, Observation(FlinkMetrics(), "running", 4.0, identity, (10, 20))) == 0
    assert throughput(baseline, Observation(FlinkMetrics(), "running", 4.0, identity, (20, 19))) is None
    assert throughput(baseline, Observation(FlinkMetrics(), "running", 2.0, identity, (12, 22))) is None
    for changed in [("2" * 32, *identity[1:]), (JID, 2, *identity[2:]), (JID, 1, 4, identity[-1]),
                    (JID, 1, 2, ((VERTEX, ((0, 1, 2, "tm"), (1, 1, 2, "tm"))),))]:
        assert throughput(baseline, Observation(FlinkMetrics(), "running", 4.0, changed, (30, 30))) is None


def test_flink_parsing_and_errors() -> None:
    assert natural(True) is None and natural("NaN") is None and natural("-1") is None
    assert epoch_ms(2**63 - 1) is None
    source = "4" * 32
    source_path = f"/jobs/{JID}/vertices/{source}"
    job = {"name": "smart-factory-streaming", "jid": JID, "state": "RUNNING", "timestamps": {"RUNNING": 1},
           "vertices": [{"id": VERTEX, "name": "process-telemetry", "parallelism": 1},
                        {"id": source, "name": "Source: factory_raw_kafka[1] -> Calc[2]", "parallelism": 2}]}
    responses = {
        "/overview": {"taskmanagers": 1, "slots-total": 2, "slots-available": 1},
        "/jobs/overview": {"jobs": [job]}, f"/jobs/{JID}": job,
        f"/jobs/{JID}/checkpoints": {"latest": {"completed": {"latest_ack_timestamp": 1000}}, "counts": {"failed": 2}},
        f"/jobs/{JID}/vertices/{VERTEX}": {"subtasks": [{"subtask": 0, "start-time": 1, "attempt": 0,
                                                        "taskmanager-id": "tm", "status": "RUNNING"}]},
        f"/jobs/{JID}/vertices/{VERTEX}/subtasks/0/metrics": [
            {"id": "process-telemetry.accepted_total", "value": "17"},
            {"id": "process-telemetry.duplicate_total", "value": "NaN"},
        ],
    }
    primary, = responses[f"/jobs/{JID}/vertices/{VERTEX}"]["subtasks"]
    responses[source_path] = {"subtasks": [primary, primary | {"subtask": 1}]}
    pending_path = f"{source_path}/subtasks/1/metrics"
    pending_id = "Source__factory_raw_kafka[1].pendingRecords"
    responses[f"{source_path}/subtasks/0/metrics"] = [{"id": pending_id, "value": "4"}]
    responses[pending_path] = [{"id": pending_id, "value": "7"}]

    async def verify() -> None:
        def reply(request: httpx.Request) -> httpx.Response:
            if request.url.path not in responses:
                return httpx.Response(503)
            return httpx.Response(200, json=responses[request.url.path])

        async with httpx.AsyncClient(base_url="http://flink", transport=httpx.MockTransport(reply)) as client:
            flink = FlinkClient(client, 1)
            snap = await flink.observe()
            assert snap.metrics.accepted_total == 17
            assert snap.metrics.duplicate_total is None and snap.metrics.too_late_total is None
            assert snap.metrics.source_pending_records == 11
            assert snap.metrics.last_completed_checkpoint_at == epoch_ms(1000)
            assert snap.metrics.failed_checkpoints_total == 2
            del responses[f"/jobs/{JID}/checkpoints"]
            responses[pending_path][0]["value"] = "-1"
            snapshot = await flink.observe()
            assert snapshot.pipeline == "running" and snapshot.metrics.accepted_total == 17
            assert snapshot.metrics.failed_checkpoints_total is None
            assert snapshot.metrics.source_pending_records is None
            responses[pending_path] = []
            assert (await flink.observe()).metrics.source_pending_records is None
            responses["/jobs/overview"]["jobs"].append(job | {"jid": "3" * 32})
            assert (await flink.observe()).pipeline == "unknown"
            responses["/overview"]["taskmanagers"] = -1
            with pytest.raises(FlinkObservationError, match="invalid_number"):
                await flink.observe()
            del responses["/overview"]
            with pytest.raises(httpx.HTTPStatusError):
                await flink.observe()

    asyncio.run(verify())


def test_freshness_and_latency() -> None:
    source: Source[int] = Source()
    assert source.status(0, 5, 10) == "unavailable"
    source.update(3, NOW, 1)
    assert source.status(2, 5, 10) == "ok"
    assert source.status(6, 5, 10) == "stale"
    assert source.status(11, 5, 10) == "unavailable"
    source.failed = True
    assert source.status(2, 5, 10) == "stale" and source.observed_at == NOW
    lat = {"latest_write_latency_samples": 0, "latest_write_latency_p50_ms": None, "latest_write_latency_p95_ms": None}
    repo = SimpleNamespace(latency=AsyncMock(side_effect=[lat | {"clock_skew": False}, lat | {
        "latest_write_latency_samples": 1, "clock_skew": True}]))
    metrics = Collector(Settings.from_env({}), repo, None)
    assert asyncio.run(metrics.poll_database()).latest_write_latency_samples == 0
    assert asyncio.run(metrics.poll_database()).latest_write_latency_p95_ms is None


def test_pool_expected_errors() -> None:
    class Pool:
        def connection(self):
            raise errors.ConnectionFailure("private-secret")

    repo = Repository(Settings.from_env({}), Pool())
    with pytest.raises(ApiError, match="database_unavailable") as error:
        asyncio.run(repo.rows("SELECT 1", {}, "test"))
    assert "private-secret" not in str(error.value)


def test_lifespan_stops_independent_tasks(monkeypatch: pytest.MonkeyPatch) -> None:
    closed = []
    tasks = []
    real_client = httpx.AsyncClient

    def fake_client(**kwargs):
        async def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("sensitive", request=request)
        client = real_client(**kwargs, transport=httpx.MockTransport(handler))
        closed.append(client)
        return client

    monkeypatch.setattr("backend.main.httpx.AsyncClient", fake_client)
    monkeypatch.setattr("backend.repository.Repository.latency", AsyncMock(return_value={
        "clock_skew": False, "latest_write_latency_samples": 0,
    }))
    app = create_app(Settings.from_env({}))

    async def verify() -> None:
        async with app.router.lifespan_context(app):
            tasks.extend(task for task in asyncio.all_tasks() if task.get_name().endswith("-metrics"))
            for _ in range(10):
                await asyncio.sleep(0)
            payload = app.state.collector.snapshot()
            assert payload.flink_status == "unavailable" and payload.database_status == "ok"
        assert len(tasks) == 2 and all(task.done() for task in tasks) and closed[0].is_closed

    asyncio.run(verify())

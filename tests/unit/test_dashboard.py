from collections import Counter
from datetime import datetime, timedelta, timezone
from functools import partial
import json
from typing import Any

import httpx
import plotly.graph_objects as go
import pytest
from streamlit.testing.v1 import AppTest

from backend.models import DeviceType, Direction, Sensor, Status, WindowKind
from dashboard.api_client import ApiClient, ApiError, query_time
from dashboard.config import ConfigurationError, Settings
from dashboard.state import DisplayState, Monitor
from dashboard.ui import format_number, format_utc, style_chart

STAMP = "2026-12-13T10:11:12.123Z"
NOW = datetime.fromisoformat(STAMP)
DEVICE = "motor-001"
EVENT = "bcb7cc43-2f09-5a9e-9330-a570275967fc"
EQUIPMENT = {
    "device_id": DEVICE, "device_type": "electric_motor", "display_name": "Motor 001",
    "status": "normal", "as_of": STAMP, "latest": {
        "event_id": EVENT, "event_time": STAMP, "published_at": STAMP, "first_persisted_at": STAMP,
        "readings": {"temperature_c": 0.0}, "has_anomaly": False,
    },
}
METRICS = {
    "as_of": STAMP, "flink_observed_at": STAMP, "database_observed_at": STAMP,
    "flink_status": "ok", "database_status": "ok",
    "job_id": None, "job_status": None, "parallelism": None,
    "task_managers": 0, "slots_total": 0, "slots_available": 0,
    "received_total": None, "accepted_total": None, "invalid_total": None,
    "duplicate_total": None, "too_late_total": None, "accepted_per_second": 0.0,
    "source_pending_records": None, "last_completed_checkpoint_at": None, "failed_checkpoints_total": None,
    "latest_write_latency_samples": 0, "latest_write_latency_window_s": 60.0,
    "latest_write_latency_p50_ms": None, "latest_write_latency_p95_ms": None,
}
ROUTES = {
    "/health/live": {"status": "ok"},
    "/health/ready": {"status": "ok", "database": "ok"},
    "/api/v1/overview": {
        "as_of": STAMP, "from": STAMP, "to": STAMP, "known_devices": 1, "active_devices": 0,
        "finalized_events": 0, "anomaly_count": 0, "pipeline_status": "unknown",
    },
    "/api/v1/equipment": {"items": [EQUIPMENT | {"latest": None, "status": "no_data"}], "next_cursor": None},
    f"/api/v1/equipment/{DEVICE}": EQUIPMENT,
    "/api/v1/aggregates": {"items": [{
        "device_id": DEVICE, "window_kind": "sliding_60s_10s", "window_start": STAMP, "window_end": STAMP,
        "event_count": 1, "stats": {"temperature_c": {"count": 1, "avg": 0, "min": 0, "max": 0}},
    }], "next_cursor": None},
    "/api/v1/anomalies": {"items": [{
        "device_id": DEVICE, "event_id": EVENT, "sensor": "vibration_mm_s", "event_time": STAMP,
        "value": 2.5, "threshold": 2, "direction": "above", "profile_version": 1, "detected_at": STAMP,
        "unit": "мм/с",
    }], "next_cursor": None},
    "/api/v1/streaming/metrics": METRICS,
}


def test_api_routes_and_query_parameters() -> None:
    requested: dict[str, dict[str, str]] = {}

    def send(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        requested[request.url.path] = dict(request.url.params)
        assert request.headers["Accept"] == "application/json"
        assert request.extensions["timeout"] == {"connect": 2, "read": 4, "write": 4, "pool": 4}
        return httpx.Response(200, json=ROUTES[request.url.path], headers={"X-Request-ID": "request-123"})

    client = ApiClient(Settings(), transport=httpx.MockTransport(send))
    shifted = NOW.astimezone(timezone(timedelta(hours=3))).replace(microsecond=123456)
    assert client.liveness().data.status == "ok"
    assert client.readiness().data.database == "ok"
    overview = client.overview(from_=shifted, to=NOW, device_id=DEVICE, device_type=DeviceType.ELECTRIC_MOTOR)
    assert overview.data.from_ == NOW
    assert overview.request_id == "request-123"
    page = client.equipment(device_type=DeviceType.ELECTRIC_MOTOR, status=Status.NO_DATA, limit=1)
    assert page.data.items[0].latest is None
    latest = client.equipment_detail(DEVICE).data.latest
    assert latest is not None and latest.readings[Sensor.TEMPERATURE] == 0.0
    assert latest.first_persisted_at.utcoffset() == timedelta(0)
    aggregate = client.aggregates(device_id=DEVICE, device_type=DeviceType.ELECTRIC_MOTOR,
                                  window_kind=WindowKind.SLIDING, sensor=Sensor.TEMPERATURE,
                                  from_=shifted, to=NOW, limit=4, cursor="Opaque_-")
    assert aggregate.data.items[0].stats[Sensor.TEMPERATURE].avg == 0
    anomaly = client.anomalies(device_id=DEVICE, device_type=DeviceType.ELECTRIC_MOTOR, sensor=Sensor.VIBRATION,
                               direction=Direction.ABOVE, from_=shifted, to=NOW, limit=5, cursor="Opaque-2")
    assert anomaly.data.items[0].unit == "мм/с"
    metrics = client.streaming_metrics().data
    assert metrics.accepted_per_second == 0.0 and metrics.received_total is None
    assert metrics.latest_write_latency_samples == 0 and metrics.latest_write_latency_p50_ms is None

    assert requested == {
        "/health/live": {},
        "/health/ready": {},
        "/api/v1/overview": {
            "from": "2026-12-13T10:11:12.123456Z", "to": "2026-12-13T10:11:12.123000Z",
            "device_id": DEVICE, "device_type": "electric_motor",
        },
        "/api/v1/equipment": {"device_type": "electric_motor", "status": "no_data", "limit": "1"},
        f"/api/v1/equipment/{DEVICE}": {},
        "/api/v1/aggregates": {
            "device_id": DEVICE, "device_type": "electric_motor", "sensor": "temperature_c",
            "window_kind": "sliding_60s_10s", "from": "2026-12-13T10:11:12.123456Z",
            "to": "2026-12-13T10:11:12.123000Z", "limit": "4", "cursor": "Opaque_-",
        },
        "/api/v1/anomalies": {
            "device_id": DEVICE, "device_type": "electric_motor", "sensor": "vibration_mm_s",
            "direction": "above", "from": "2026-12-13T10:11:12.123456Z", "to": "2026-12-13T10:11:12.123000Z",
            "limit": "5", "cursor": "Opaque-2",
        },
        "/api/v1/streaming/metrics": {},
    }
    client.close()


@pytest.mark.parametrize(("status", "kind"), [
    (404, "not_found"), (422, "invalid_request"), (503, "unavailable"), (500, "http"), (302, "http"),
])
def test_http_errors_keep_status_and_request_id(status: int, kind: str, caplog: pytest.LogCaptureFixture) -> None:
    client = ApiClient(Settings(), transport=httpx.MockTransport(
        lambda _: httpx.Response(status, json={"private": "credential"}, headers={"X-Request-ID": "err-42"}),
    ))
    with pytest.raises(ApiError) as caught:
        client.equipment_detail(DEVICE)
    assert (caught.value.kind, caught.value.status_code, caught.value.request_id) == (kind, status, "err-42")
    assert json.loads(caplog.records[-1].message)["route"] == "/api/v1/equipment/{device_id}"
    assert "credential" not in caplog.text
    client.close()


@pytest.mark.parametrize(("exception", "kind"), [
    (httpx.ConnectError, "connection"),
    (httpx.ReadTimeout, "timeout"),
    (httpx.ConnectTimeout, "timeout"),
    (httpx.RemoteProtocolError, "transport"),
])
def test_transport_errors(exception: type[httpx.RequestError], kind: str) -> None:
    def send(request: httpx.Request) -> httpx.Response:
        raise exception("private diagnostics", request=request)

    client = ApiClient(Settings(), transport=httpx.MockTransport(send))
    with pytest.raises(ApiError, match=f"^{kind}$"):
        client.liveness()
    client.close()


@pytest.mark.parametrize(("body", "kind"), [
    (b"<html>not json</html>", "invalid_json"),
    (b'{"status":"healthy"}', "invalid_schema"),
    (b'{"status":1}', "invalid_schema"),
])
def test_bad_success_response(body: bytes, kind: str) -> None:
    client = ApiClient(Settings(), transport=httpx.MockTransport(lambda _: httpx.Response(200, content=body)))
    with pytest.raises(ApiError, match=f"^{kind}$"):
        client.liveness()
    client.close()


@pytest.mark.parametrize("body", [
    {key: value for key, value in METRICS.items() if key != "source_pending_records"},
    METRICS | {"accepted_per_second": "0"},
    METRICS | {"as_of": "2026-12-13T10:11:12"},
])
def test_metrics_reject_missing_nullable_wrong_type_and_naive_time(body: dict[str, Any]) -> None:
    client = ApiClient(Settings(), transport=httpx.MockTransport(lambda _: httpx.Response(200, json=body)))
    with pytest.raises(ApiError, match="invalid_schema"):
        client.streaming_metrics()
    client.close()


@pytest.mark.parametrize("database", ["schema_not_ready", "unavailable"])
def test_readiness_503_is_an_observation_with_diagnostics(database: str) -> None:
    client = ApiClient(Settings(), transport=httpx.MockTransport(lambda _: httpx.Response(
        503, json={"status": "unavailable", "database": database}, headers={"X-Request-ID": "ready-42"},
    )))
    result = client.readiness()
    assert (result.status_code, result.request_id, result.data.database) == (503, "ready-42", database)
    client.close()


@pytest.mark.parametrize(("pages", "rows", "limit", "expected"), [
    (5, 3, 2, [2, 1]),
    (2, 20, 2, [2, 2]),
    (5, 1, 100, [1]),
])
def test_paginated_batch_is_bounded(pages: int, rows: int, limit: int, expected: list[int]) -> None:
    requests: list[tuple[int, str | None]] = []

    def send(request: httpx.Request) -> httpx.Response:
        size = int(request.url.params["limit"])
        requests.append((size, request.url.params.get("cursor")))
        assert request.url.params["device_type"] == "electric_motor"
        return httpx.Response(200, json={"items": [EQUIPMENT] * size, "next_cursor": f"Opaque+/{len(requests)}="})

    client = ApiClient(Settings(max_pages=pages, max_rows=rows), transport=httpx.MockTransport(send))
    page = client.collect_pages(partial(client.equipment, device_type=DeviceType.ELECTRIC_MOTOR), limit=limit,
                                cursor="first+token/")
    assert requests == [(size, "first+token/" if index == 0 else f"Opaque+/{index}=")
                        for index, size in enumerate(expected)]
    assert len(page.items) == sum(expected)
    assert page.next_cursor == f"Opaque+/{len(expected)}="
    client.close()


@pytest.mark.parametrize("cursors", [("a", "a"), ("a", "b", "a")])
def test_pagination_rejects_repeated_cursor(cursors: tuple[str, ...]) -> None:
    tokens = iter(cursors)
    client = ApiClient(Settings(), transport=httpx.MockTransport(lambda _: httpx.Response(
        200, json={"items": [EQUIPMENT], "next_cursor": next(tokens)}, headers={"X-Request-ID": "page-42"},
    )))
    with pytest.raises(ApiError, match="pagination") as caught:
        client.collect_pages(client.equipment)
    assert caught.value.request_id == "page-42"
    client.close()


def test_empty_page_is_distinct_from_error() -> None:
    client = ApiClient(Settings(), transport=httpx.MockTransport(
        lambda _: httpx.Response(200, json={"items": [], "next_cursor": None}),
    ))
    assert client.collect_pages(client.equipment).items == []
    with pytest.raises(ApiError, match="invalid_request"):
        client.equipment(limit=501)
    with pytest.raises(ApiError, match="invalid_request"):
        client.equipment_detail("motor-001?secret")
    client.close()


def test_settings_defaults_and_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    keys = ("API_BASE_URL", "API_TIMEOUT_SECONDS", "DASHBOARD_REFRESH_INTERVAL_SECONDS",
            "DASHBOARD_MAX_PAGES", "DASHBOARD_MAX_ROWS")
    for key in keys:
        monkeypatch.delenv(key, raising=False)
    assert Settings.from_env() == Settings()
    for key, value in zip(keys, ("http://backend:8000/", "2.5", "8", "3", "100"), strict=True):
        monkeypatch.setenv(key, value)
    assert Settings.from_env() == Settings("http://backend:8000", 2.5, 8, 3, 100)


@pytest.mark.parametrize(("key", "value"), [
    ("API_BASE_URL", "backend"), ("API_BASE_URL", "http://u:p@backend:8000"),
    ("API_BASE_URL", "http://backend:8000/data"), ("API_BASE_URL", "http://backend:8000/?foo=1"),
    ("API_TIMEOUT_SECONDS", "nan"), ("API_TIMEOUT_SECONDS", "0"),
    ("DASHBOARD_REFRESH_INTERVAL_SECONDS", "61"), ("DASHBOARD_MAX_PAGES", "0"),
    ("DASHBOARD_MAX_ROWS", "5001"), ("DASHBOARD_MAX_ROWS", "1.5"),
])
def test_settings_reject_invalid_values(monkeypatch: pytest.MonkeyPatch, key: str, value: str) -> None:
    monkeypatch.setenv(key, value)
    with pytest.raises(ConfigurationError, match=key):
        Settings.from_env()


def test_refresh_does_not_replace_last_success_and_limits_stale_data() -> None:
    fail = False

    def send(request: httpx.Request) -> httpx.Response:
        if fail:
            raise httpx.ConnectError("offline")
        return httpx.Response(200, json=ROUTES[request.url.path])

    client = ApiClient(Settings(), transport=httpx.MockTransport(send))
    monitor = Monitor()
    assert monitor.liveness.status(NOW) == DisplayState.LOADING
    assert monitor.should_poll(auto_refresh=False, manual=False)
    monitor.poll(client, lambda: NOW)
    assert monitor.last_success == NOW
    assert monitor.liveness.status(NOW) == DisplayState.AVAILABLE
    assert not monitor.should_poll(auto_refresh=False, manual=False)
    assert monitor.should_poll(auto_refresh=False, manual=True)
    assert monitor.should_poll(auto_refresh=True, manual=False)
    fail = True
    shortly = NOW + timedelta(seconds=5)
    monitor.poll(client, lambda: shortly)
    assert monitor.last_success == NOW
    assert monitor.liveness.status(shortly) == DisplayState.UNAVAILABLE
    assert monitor.metrics.response is not None
    assert monitor.source("ok", NOW, shortly) == DisplayState.STALE
    assert monitor.source("unavailable", NOW, shortly) == DisplayState.UNAVAILABLE
    assert monitor.source("ok", NOW, NOW + timedelta(seconds=30)) == DisplayState.UNAVAILABLE
    fail = False
    monitor.poll(client, lambda: shortly)
    assert monitor.last_success == shortly
    assert monitor.source("ok", NOW, shortly) == DisplayState.AVAILABLE
    assert monitor.source("stale", NOW, shortly) == DisplayState.STALE
    client.close()


def test_ui_filter_and_refresh_preserve_session(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    def send(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        return httpx.Response(200, json=ROUTES[request.url.path])

    client = ApiClient(Settings(), transport=httpx.MockTransport(send))
    monkeypatch.setattr("dashboard.app.api_client", lambda _: client)
    app = AppTest.from_string("from dashboard.app import main\nmain()", default_timeout=20).run()
    assert not app.exception and app.title[0].value == "Обзор"
    metrics = {metric.label: metric.value for metric in app.metric}
    assert metrics["Устройств в каталоге"] == "1"
    assert metrics["Принято событий/с"] == "0.00 событ/с"
    assert metrics["Задержка записи P50"] == "—"
    assert metrics["Размер выборки задержки"] == "0"
    initial = Counter(calls)
    assert set(initial) == {"/health/live", "/health/ready", "/api/v1/streaming/metrics",
                            "/api/v1/overview", "/api/v1/equipment", "/api/v1/aggregates"}
    assert initial["/api/v1/streaming/metrics"] == 1
    app.toggle(key="auto_refresh").set_value(False).run()
    monitor = app.session_state.monitor
    app.selectbox(key="source_view").set_value("PostgreSQL").run()
    assert Counter(calls) == initial
    app.button[0].click().run()
    assert not app.exception and Counter(calls)["/api/v1/streaming/metrics"] == 2
    assert app.session_state.monitor is monitor
    assert app.selectbox(key="source_view").value == "PostgreSQL"
    client.close()


def test_formatting_and_plotly_style() -> None:
    assert format_utc(NOW.astimezone(timezone(timedelta(hours=3)))) == "2026-12-13 10:11:12 UTC"
    assert format_utc(None) == format_number(None, "ms") == "—"
    assert format_number(0, "kW") == "0 кВт"
    assert format_number(1234.125, "ms", decimals=3) == "1,234.125 мс"
    assert format_number(25, "%") == "25%"
    assert format_number(10) == "10"
    with pytest.raises(ValueError, match="timezone"):
        query_time(NOW.replace(tzinfo=None))
    with pytest.raises(ValueError, match="timezone"):
        format_utc(NOW.replace(tzinfo=None))
    figure = style_chart(go.Figure())
    assert figure.layout.paper_bgcolor == "#111827"
    assert figure.layout.colorway[:2] == ("#38BDF8", "#818CF8")
    assert not figure.data

"""Stage 8C alert filtering, observed metric history and source states."""

from datetime import datetime, timedelta

import httpx
import pytest
from streamlit.testing.v1 import AppTest

from backend.models import Anomaly, DeviceType, Direction, Sensor, StreamingMetrics
from dashboard.anomalies import alert_charts, anomaly_values, journal_rows
from dashboard.api_client import ApiClient, ApiError, ApiResponse
from dashboard.config import Settings
from dashboard.filters import TimeChoice, validate_interval
from dashboard.metric_history import HISTORY_LIMIT, MetricHistory, plot_values
from dashboard.state import DisplayState, Monitor
from dashboard.streaming import history_chart, source_data, used_slots
from tests.unit.test_dashboard import EQUIPMENT, METRICS, NOW, ROUTES, STAMP

ALERT = {
    "device_id": "motor-001", "event_id": "bcb7cc43-2f09-5a9e-9330-a570275967fc", "sensor": "temperature_c",
    "event_time": STAMP, "value": 93.25, "threshold": 88.125, "direction": "above", "profile_version": 2,
    "detected_at": STAMP, "unit": "°C",
}
VIBRATION = ALERT | {"sensor": "vibration_mm_s", "value": 0.0, "threshold": 0.5,
                     "direction": "below", "unit": "мм/с"}
COOLING = EQUIPMENT | {
    "device_id": "cooling-001", "display_name": "Cooling 001", "device_type": "industrial_cooling_system",
    "latest": None, "status": "no_data",
}


def snapshot(offset: int = 0, **changes: object) -> StreamingMetrics:
    stamp = NOW + timedelta(seconds=offset)
    return StreamingMetrics.model_validate(METRICS | {
        "as_of": stamp, "flink_observed_at": stamp, "database_observed_at": stamp,
        "job_id": "job-a", "job_status": "RUNNING", "parallelism": 2,
        "received_total": 10, "accepted_total": 9, "source_pending_records": 0,
    } | changes)


def test_alert_count_and_order_are_record_based() -> None:
    rows = [Anomaly.model_validate(row) for row in [VIBRATION, ALERT, ALERT | {"device_id": "motor-002"}]]
    assert anomaly_values(rows) == (3, 2, 2, 1)
    assert rows[0].event_id == rows[1].event_id
    values = journal_rows(rows)
    assert values[0]["Направление"] == "Ниже"
    assert values[0]["Показание"] == "0.000"
    assert values[0]["Отклонение"] == "-0.500" and values[0]["Ед. изм."] == "мм/с"
    assert values[1]["Направление"] == "Выше" and values[1]["Отклонение"] == "+5.125"
    assert values[1]["Порог"] == "88.125" and values[1]["Версия профиля"] == 2
    assert values[0]["Время события (UTC)"].endswith(".123 UTC")
    assert anomaly_values([]) == (0, 0, 0, 0)
    by_sensor, timeline = alert_charts(rows, (NOW - timedelta(hours=1), NOW + timedelta(seconds=1)))
    assert tuple(by_sensor.data[0].y) == (2, 1)
    assert tuple(timeline.data[0].y) == (3,)
    assert tuple(timeline.data[0].customdata) == ("2026-12-13 10:11:00 UTC",)


def test_alert_range_is_limited_to_thirty_days() -> None:
    first, last = validate_interval("2026-11-13T10:00:00Z", "2026-12-13T10:00:00Z", max_days=30)
    assert last - first == timedelta(days=30)
    assert TimeChoice("Last 30 days").bounds(NOW)[0] == NOW - timedelta(days=30)
    with pytest.raises(ValueError, match="30 сут."):
        validate_interval("2026-11-12T10:00:00Z", "2026-12-13T10:00:00Z", max_days=30)
    with pytest.raises(ValueError, match="7 сут."):
        validate_interval("2026-11-13T10:00:00Z", "2026-12-13T10:00:00Z")


def alert_app(monkeypatch: pytest.MonkeyPatch, client: ApiClient) -> AppTest:
    monkeypatch.setattr("dashboard.app.api_client", lambda _: client)
    return AppTest.from_string(
        "from dashboard.app import api_client\nfrom dashboard.anomalies import render\n"
        "from dashboard.config import Settings\nrender(api_client(Settings()), auto=False, manual=False)",
        default_timeout=15,
    ).run()


def test_alert_filters_partial_batches_and_cursor_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    requests: list[dict[str, str]] = []

    def send(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        if request.url.path == "/api/v1/equipment":
            return httpx.Response(200, json={"items": [item for item in (EQUIPMENT, COOLING)
                                                      if params.get("device_type") in (None, item["device_type"])],
                                            "next_cursor": None})
        requests.append(params)
        if params.get("cursor") == "page-2":
            return httpx.Response(200, json={"items": [VIBRATION], "next_cursor": None})
        return httpx.Response(200, json={"items": [ALERT, VIBRATION], "next_cursor": "page-2"})

    client = ApiClient(Settings(max_rows=2), transport=httpx.MockTransport(send))
    app = alert_app(monkeypatch, client)
    assert not app.exception
    assert any("Частичные результаты" in item.value for item in app.warning)
    assert {metric.label: metric.value for metric in app.metric}["Устройств с аномалиями"] == "1"
    app.button(key="alerts_results_next").click().run()
    assert requests[-1]["cursor"] == "page-2"
    assert requests[-1]["from"] == requests[-2]["from"]
    assert any("История · фиксированный интервал" in item.value for item in app.caption)
    assert any("Частичные результаты" in item.value for item in app.warning)
    total = len(requests)
    app.run()
    assert len(requests) == total
    app.selectbox(key="_alerts_direction").set_value(Direction.BELOW).run()
    assert requests[-1]["direction"] == "below" and "cursor" not in requests[-1]
    app.selectbox(key="_alerts_type").set_value(DeviceType.ELECTRIC_MOTOR).run()
    app.selectbox(key="_alerts_device").set_value("motor-001").run()
    app.selectbox(key="_alerts_sensor").set_value(Sensor.VIBRATION).run()
    app.selectbox(key="_alerts_range").set_value("Last 30 days").run()
    assert "cursor" not in requests[-1]
    assert requests[-1]["device_type"] == "electric_motor" and requests[-1]["device_id"] == "motor-001"
    assert requests[-1]["sensor"] == "vibration_mm_s"
    assert datetime.fromisoformat(requests[-1]["to"]) - datetime.fromisoformat(requests[-1]["from"]) == timedelta(days=30)
    app.selectbox(key="_alerts_type").set_value(DeviceType.INDUSTRIAL_COOLING_SYSTEM).run()
    assert app.selectbox(key="_alerts_device").value is None and app.selectbox(key="_alerts_sensor").value is None
    assert "device_id" not in requests[-1] and "sensor" not in requests[-1]
    assert not app.exception
    client.close()


@pytest.mark.parametrize("error", [False, True])
def test_alert_empty_and_http_error_are_distinct(monkeypatch: pytest.MonkeyPatch, error: bool) -> None:
    def send(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/anomalies" and error:
            return httpx.Response(503, json={}, headers={"X-Request-ID": "alerts-503"})
        return httpx.Response(200, json={"items": [], "next_cursor": None})

    client = ApiClient(Settings(), transport=httpx.MockTransport(send))
    app = alert_app(monkeypatch, client)
    assert not app.exception
    assert any("По выбранным фильтрам аномалий нет." in item.proto.body for item in app.get("html")) is (not error)
    assert any("alerts-503" in item.value for item in app.error) is error
    assert {metric.value for metric in app.metric} == ({"—"} if error else {"0"})
    client.close()



def test_previous_empty_journal_does_not_mask_refresh_error(monkeypatch: pytest.MonkeyPatch) -> None:
    failed = False

    def send(request: httpx.Request) -> httpx.Response:
        if failed and request.url.path == "/api/v1/anomalies":
            return httpx.Response(503, json={}, headers={"X-Request-ID": "alerts-retry"})
        return httpx.Response(200, json={"items": [], "next_cursor": None})

    client = ApiClient(Settings(), transport=httpx.MockTransport(send))
    monkeypatch.setattr("dashboard.app.api_client", lambda _: client)
    app = AppTest.from_string(
        "from dashboard.app import api_client\nfrom dashboard.anomalies import render\n"
        "from dashboard.config import Settings\nrender(api_client(Settings()), auto=False, manual=True)",
    ).run()
    assert {metric.value for metric in app.metric} == {"0"}
    failed = True
    app.run()
    assert not app.exception
    assert {metric.value for metric in app.metric} == {"—"}
    assert not any("По выбранным фильтрам аномалий нет" in element.proto.body for element in app.get("html"))
    assert any("alerts-retry" in element.value for element in app.error)
    client.close()

def test_history_deduplicates_each_clock_and_preserves_null_and_zero() -> None:
    history = MetricHistory()
    history.observe(snapshot())
    history.observe(snapshot(5, flink_observed_at=NOW, latest_write_latency_p50_ms=0.0))
    assert len(history.flink.points) == 1 and len(history.database.points) == 2
    assert history.flink.points[0].values == (0.0, 0)
    assert history.database.points[0].values == (None, None)
    history.observe(snapshot(10, database_observed_at=NOW, accepted_per_second=None))
    assert len(history.flink.points) == 2 and len(history.database.points) == 2
    assert history.flink.points[-1].values == (None, 0)


def test_history_is_bounded_and_breaks_after_failures_or_new_job() -> None:
    history = MetricHistory()
    for i in range(HISTORY_LIMIT + 10):
        history.observe(snapshot(i * 5))
    assert len(history.flink.points) == len(history.database.points) == HISTORY_LIMIT
    assert history.flink.points[0].observed_at == NOW + timedelta(seconds=50)
    # A stale Flink response never becomes a new point, while PostgreSQL can advance.
    history.observe(snapshot(655, flink_status="stale"))
    assert history.flink.points[-1].observed_at != history.database.points[-1].observed_at
    history.observe(snapshot(660, job_id="job-b", accepted_total=0, accepted_per_second=None))
    assert history.flink.points[-1].break_before and not history.database.points[-1].break_before
    history.observe(None)
    history.observe(snapshot(665, job_id="job-b"))
    assert history.flink.points[-1].break_before and history.database.points[-1].break_before
    assert history.flink.points[-1].values[0] == 0.0


@pytest.mark.parametrize("change", [{"parallelism": 4}, {"accepted_total": 4}, {"received_total": 3},
                                    {"job_id": "job-b"}, {"job_status": "RESTARTING"}])
def test_flink_breaks_for_resets_and_execution_changes(change: dict[str, object]) -> None:
    history = MetricHistory()
    history.observe(snapshot())
    history.observe(snapshot(5, **change))
    assert history.flink.points[-1].break_before
    assert not history.database.points[-1].break_before
    figure = history_chart(history.flink, ((0, "Rate"),), "events/s", timedelta(seconds=15))
    assert figure is not None
    assert tuple(figure.data[0].y) == (0.0, None, 0.0)
    assert figure.data[0].connectgaps is False


def test_chart_marks_gaps_and_keeps_real_zero() -> None:
    history = MetricHistory()
    history.observe(snapshot(latest_write_latency_p50_ms=2.0))
    assert history_chart(history.flink, ((0, "Rate"),), "events/s", timedelta(seconds=15)) is None
    history.observe(snapshot(20, accepted_per_second=0.0, latest_write_latency_p50_ms=3.0))
    history.observe(snapshot(25, flink_status="unavailable", database_status="stale"))
    history.observe(snapshot(30, accepted_per_second=2.5, latest_write_latency_p50_ms=4.0))
    x, y = plot_values(history.flink, 0, timedelta(seconds=15))
    assert len(x) == 5 and y == [0.0, None, 0.0, None, 2.5]
    assert x[1] == x[2] and x[3] == x[4]
    figure = history_chart(history.flink, ((0, "Rate"),), "events/s", timedelta(seconds=15))
    assert figure is not None and tuple(figure.data[0].y) == tuple(y)
    assert figure.data[0].connectgaps is False
    latency = history_chart(history.database, ((0, "P50"),), "ms", timedelta(seconds=15))
    assert latency is not None and tuple(latency.data[0].y) == (2.0, None, 3.0, None, 4.0)
    assert latency.data[0].connectgaps is False


def test_sources_are_independent_and_expire_transport_cache() -> None:
    monitor = Monitor()
    monitor.metrics.response = ApiResponse(snapshot(flink_status="unavailable", latest_write_latency_p50_ms=0.0))
    monitor.metrics.last_success = NOW
    fs, flink, ds, database = source_data(monitor, NOW)
    assert (fs, flink, ds, database.latest_write_latency_p50_ms if database else None) == (
        DisplayState.UNAVAILABLE, None, DisplayState.AVAILABLE, 0.0,
    )
    monitor.metrics.response = ApiResponse(snapshot(database_status="stale"))
    fs, flink, ds, database = source_data(monitor, NOW)
    assert fs == DisplayState.AVAILABLE and flink and flink.accepted_per_second == 0.0
    assert ds == DisplayState.STALE and database is not None
    monitor.metrics.error = ApiError("connection")
    assert source_data(monitor, NOW)[:1] == (DisplayState.STALE,)
    assert source_data(monitor, NOW + timedelta(seconds=30)) == (
        DisplayState.UNAVAILABLE, None, DisplayState.UNAVAILABLE, None,
    )


@pytest.mark.parametrize(("total", "available", "used"), [
    (4, 1, 3), (0, 0, 0), (3, 3, 0), (2, 3, None), (2, -1, None), (-1, 0, None), (None, 0, None), (4, None, None),
])
def test_slots_are_subtracted_only_when_valid(total: int | None, available: int | None, used: int | None) -> None:
    assert used_slots(total, available) == used


def test_shared_monitor_history_survives_navigation_and_pause(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    def send(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        calls.append(path)
        if path == "/api/v1/streaming/metrics":
            return httpx.Response(200, json=snapshot(calls.count(path) * 5).model_dump(mode="json"))
        return httpx.Response(200, json=ROUTES[path])

    client = ApiClient(Settings(), transport=httpx.MockTransport(send))
    monkeypatch.setattr("dashboard.app.api_client", lambda _: client)
    app = AppTest.from_string(
        "import streamlit as st\nfrom dashboard.app import api_client, workspace\n"
        "from dashboard.config import Settings\nfrom dashboard.state import Monitor\n"
        "st.session_state.setdefault('monitor', Monitor())\n"
        "workspace(st.session_state.monitor, api_client(Settings()), False, 'All sources', "
        "st.session_state.get('route', 'streaming'))",
        default_timeout=15,
    ).run()
    assert not app.exception
    values = {metric.label: metric.value for metric in app.metric}
    assert values["Принято событий/с"] == "0.00 событ/с"
    assert values["Задержка записи P95"] == "—"
    app.session_state["route"] = "anomalies"
    app.run()
    app.session_state["route"] = "streaming"
    app.run()
    monitor = app.session_state.monitor
    assert calls.count("/api/v1/streaming/metrics") == len(monitor.history.flink.points) == 1
    app.button[0].click().run()
    assert calls.count("/api/v1/streaming/metrics") == len(monitor.history.flink.points) == 2
    assert not app.exception
    client.close()


def test_stale_snapshot_hides_old_running_status_but_retains_available_numbers() -> None:
    app = AppTest.from_string(
        "from datetime import UTC, datetime\n"
        "from dashboard.api_client import ApiError, ApiResponse\n"
        "from dashboard.state import Monitor\nfrom dashboard.streaming import render\n"
        "from tests.unit.test_dashboard_alerts_metrics import snapshot\n"
        "monitor = Monitor()\n"
        "monitor.metrics.response = ApiResponse(snapshot(latest_write_latency_p50_ms=17.0))\n"
        "monitor.metrics.last_success = datetime.now(UTC)\n"
        "monitor.metrics.error = ApiError('connection')\n"
        "render(monitor, refresh_seconds=5)",
    ).run()
    assert not app.exception
    values = {metric.label: metric.value for metric in app.metric}
    assert values["Состояние задания Flink"] == "—"
    assert values["Принято событий/с"] == "0.00 событ/с"
    assert values["Задержка записи P50"] == "17.00 мс"
    assert sum("Устарело" in element.proto.body for element in app.get("html")) == 2

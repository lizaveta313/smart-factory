"""Stage 8B calculations, chart semantics and page state."""

from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from streamlit.testing.v1 import AppTest

from backend.models import Aggregate, DeviceType, Equipment, Page, Sensor, Status, WindowKind
from dashboard.analytics import (
    SENSORS, device_matches, device_name, event_totals, events_chart, profiles, readings_chart, status_chart,
    status_counts, threshold_state,
)
from dashboard.api_client import ApiClient, ApiError, ApiResponse, Overview
from dashboard.config import Settings
from dashboard.filters import TimeChoice, validate_interval
from dashboard.overview import overview_values
from dashboard.state import Batch
from tests.unit.test_dashboard import DEVICE, EQUIPMENT, NOW, ROUTES


def equipment(status: Status, identifier: str = DEVICE) -> Equipment:
    return Equipment.model_validate(EQUIPMENT | {
        "device_id": identifier, "status": status, "latest": None if status == Status.NO_DATA else EQUIPMENT["latest"],
    })


def window(offset: int, *, kind: WindowKind = WindowKind.TUMBLING, count: int = 2,
           device: str = DEVICE) -> Aggregate:
    end = NOW + timedelta(seconds=offset)
    length = 10 if kind == WindowKind.TUMBLING else 60
    return Aggregate(
        device_id=device, window_kind=kind, window_start=end - timedelta(seconds=length),
        window_end=end, event_count=count,
        stats={Sensor.TEMPERATURE: {"count": count, "avg": 0.0, "min": -1, "max": 2}},
    )


def test_overview_kpis_follow_response_and_keep_zero() -> None:
    result = Overview.model_validate(ROUTES["/api/v1/overview"] | {
        "known_devices": 19, "active_devices": 0, "finalized_events": 84, "anomaly_count": 0,
    })
    assert overview_values(result) == (19, 0, 84, 0)
    assert overview_values(None) == (None, None, None, None)


def test_distribution_counts_api_labels_and_no_data_separately() -> None:
    items = [equipment(Status.NORMAL), equipment(Status.WARNING), equipment(Status.INACTIVE),
             equipment(Status.NO_DATA), equipment(Status.NO_DATA)]
    assert status_counts(items) == {Status.NORMAL: 1, Status.WARNING: 1, Status.INACTIVE: 1, Status.NO_DATA: 2}
    assert status_counts([]) == dict.fromkeys(Status, 0)
    pie = status_chart(items).data[0]
    assert tuple(pie.labels) == ("Норма", "Предупреждение", "Неактивно", "Нет данных")
    assert tuple(pie.values) == (1, 1, 1, 2)
    assert pie.hole > 0
    assert device_matches(items[0], DeviceType.ELECTRIC_MOTOR, Status.NORMAL)
    assert not device_matches(items[0], None, Status.NO_DATA)
    assert not device_matches(items[0], DeviceType.CONVEYOR, None)


@pytest.mark.parametrize(("device", "sensors"), [
    (DeviceType.ELECTRIC_MOTOR, {Sensor.TEMPERATURE, Sensor.VIBRATION, Sensor.POWER}),
    (DeviceType.HYDRAULIC_PUMP, {Sensor.TEMPERATURE, Sensor.VIBRATION, Sensor.PRESSURE, Sensor.POWER}),
    (DeviceType.COMPRESSOR, {Sensor.TEMPERATURE, Sensor.VIBRATION, Sensor.PRESSURE, Sensor.POWER}),
    (DeviceType.CONVEYOR, {Sensor.TEMPERATURE, Sensor.VIBRATION, Sensor.POWER}),
    (DeviceType.INDUSTRIAL_COOLING_SYSTEM, {Sensor.TEMPERATURE, Sensor.PRESSURE, Sensor.HUMIDITY, Sensor.POWER}),
])
def test_sensors_and_inclusive_working_limits(device: DeviceType, sensors: set[Sensor]) -> None:
    profile = profiles()[device]
    assert profile.profile_version == 1
    assert {Sensor(reference.name) for reference in profile.sensors} == sensors
    for reference in profile.sensors:
        assert threshold_state(None, reference) == "—"
        assert threshold_state(reference.minimum, reference) == "В диапазоне"
        assert threshold_state(reference.maximum, reference) == "В диапазоне"
        assert threshold_state(reference.minimum - .001, reference) == "Ниже диапазона"
        assert threshold_state(reference.maximum + .001, reference) == "Выше диапазона"
    assert SENSORS[Sensor.VIBRATION][1] == "мм/с"


def test_overview_sums_only_tumbling_for_matching_window_ends() -> None:
    rows = [window(20, count=3), window(0), window(0, device="pump-001", count=9),
            window(20, kind=WindowKind.SLIDING, count=90)]
    assert event_totals(rows) == {NOW: 11, NOW + timedelta(seconds=20): 3}
    chart = events_chart(rows, revision="overview")
    assert tuple(chart.data[0].y) == (11, 3)
    assert chart.layout.xaxis.type == "date"
    assert "UTC" in chart.layout.xaxis.title.text
    assert tuple(events_chart([], revision="overview").data[0].y) == ()


def test_sensor_chart_breaks_gaps_and_keeps_real_zero() -> None:
    profile = profiles()[DeviceType.ELECTRIC_MOTOR]
    reference = next(reference for reference in profile.sensors if reference.name == Sensor.TEMPERATURE)
    rows = [window(30, kind=WindowKind.SLIDING), window(0, kind=WindowKind.SLIDING)]
    figure = readings_chart(rows, Sensor.TEMPERATURE, reference, 1, revision="sensor")
    assert figure.layout.uirevision == "sensor"
    assert figure.layout.yaxis.title.text == "Температура (°C)"
    assert [(trace.name, tuple(trace.y), trace.connectgaps) for trace in figure.data] == [
        ("Среднее", (0.0, None, 0.0), False),
        ("Минимум", (-1.0, None, -1.0), False),
        ("Максимум", (2.0, None, 2.0), False),
    ]
    assert [shape.y0 for shape in figure.layout.shapes] == [reference.minimum, reference.maximum]
    assert all(shape.line.dash == "dot" for shape in figure.layout.shapes)
    assert figure.data[0].customdata[0][5] == rows[1].event_count
    assert "Окно" in figure.data[0].hovertemplate
    assert readings_chart([], Sensor.TEMPERATURE, reference, 1, revision="empty").data[0].y == ()


def test_fixed_intervals_and_limit() -> None:
    start, end = validate_interval("2026-12-01T10:00:00Z", "2026-12-08T10:00:00+00:00")
    assert start.tzinfo == end.tzinfo == UTC
    assert end - start == timedelta(days=7)
    assert TimeChoice("Custom UTC interval", fixed=(start, end)).bounds(NOW) == (start, end)
    assert TimeChoice("Last hour").bounds(NOW) == (NOW - timedelta(hours=1), NOW)


@pytest.mark.parametrize(("start", "end"), [
    ("2026-12-08T10:00:00Z", "2026-12-08T10:00:00Z"),
    ("2026-12-01T10:00:00Z", "2026-12-08T10:00:01Z"),
    ("2026-12-01T10:00:00", "2026-12-08T10:00:00Z"),
    ("2026-12-01T10:00:00+03:00", "2026-12-08T10:00:00Z"),
    ("bad", "2026-12-08T10:00:00Z"),
])
def test_reject_invalid_utc_filters(start: str, end: str) -> None:
    with pytest.raises(ValueError):
        validate_interval(start, end)


def test_limited_batch_anchors_history_and_does_not_hide_fetch_failure() -> None:
    batch: Batch[Aggregate] = Batch(bounds=TimeChoice("Last hour").bounds(NOW))
    bounds = batch.bounds
    cadence = timedelta(seconds=30)
    assert batch.due(NOW, live=False, manual=False, cadence=cadence)
    batch.load(lambda: ApiResponse(Page(items=[window(0)], next_cursor="A")), NOW, bounds=bounds)
    assert not batch.due(NOW + timedelta(seconds=5), live=True, manual=False, cadence=cadence)
    assert batch.due(NOW + cadence, live=True, manual=False, cadence=cadence)
    batch.advance()
    assert batch.cursor == "A" and batch.browsing and batch.bounds == bounds
    batch.load(lambda: ApiResponse(Page(items=[window(10)], next_cursor="B")), NOW, bounds=bounds)
    assert not batch.due(NOW + timedelta(hours=1), live=True, manual=False, cadence=cadence)
    assert batch.due(NOW, live=False, manual=True, cadence=cadence)

    def offline():
        raise ApiError("unavailable", status_code=503, request_id="later")

    batch.load(offline, NOW, bounds=bounds)
    assert batch.observation.error and batch.observation.error.request_id == "later"
    assert batch.observation.response and batch.observation.response.data.items == [window(10)]
    batch.advance()
    batch.load(lambda: ApiResponse(Page(items=[window(20)], next_cursor="A"), request_id="cycle"), NOW)
    assert batch.observation.error and batch.observation.error.kind == "pagination"
    assert batch.observation.response is None
    batch.resume()
    assert not batch.browsing and batch.cursor is None and not batch.seen
    assert batch.bounds == bounds


def test_overview_identifies_truncated_catalog_and_fixed_history(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, dict[str, str]]] = []

    def send(request: httpx.Request) -> httpx.Response:
        path, params = request.url.path, dict(request.url.params)
        calls.append((path, params))
        if path == "/api/v1/equipment":
            response = {"items": [EQUIPMENT], "next_cursor": "catalog-next"}
        elif path == "/api/v1/aggregates":
            response = {"items": [window(0).model_dump(mode="json")], "next_cursor": "history-next"}
        else:
            response = ROUTES[path]
        return httpx.Response(200, json=response)

    client = ApiClient(Settings(max_rows=1), transport=httpx.MockTransport(send))
    monkeypatch.setattr("dashboard.app.api_client", lambda _: client)
    app = AppTest.from_string("from dashboard.app import main\nmain()", default_timeout=20).run()
    assert not app.exception
    warnings = [element.value for element in app.warning]
    assert any("Каталог загружен частично" in warning for warning in warnings)
    assert any("Частичная история" in warning for warning in warnings)
    app.selectbox(key="_overview_type").set_value(DeviceType.COMPRESSOR).run()
    for path in ("/api/v1/overview", "/api/v1/equipment", "/api/v1/aggregates"):
        assert [params for route, params in calls if route == path][-1]["device_type"] == "compressor"
    initial = Counter(path for path, _ in calls)
    app.run()
    assert Counter(path for path, _ in calls)["/api/v1/aggregates"] == initial["/api/v1/aggregates"]
    app.selectbox(key="_overview_range").set_value("Last 7 days").run()
    requests = [params for route, params in calls if route == "/api/v1/aggregates"]
    assert "cursor" not in requests[-1]
    assert datetime.fromisoformat(requests[-1]["to"]) - datetime.fromisoformat(requests[-1]["from"]) == timedelta(days=7)
    client.close()


def test_equipment_selection_history_filters_and_api_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    requests: list[tuple[str, dict[str, str]]] = []
    fail = False
    first = EQUIPMENT | {"latest": {**EQUIPMENT["latest"], "readings": {"temperature_c": 0.0}}}
    second = first | {"device_id": "motor-002", "display_name": "Motor 002"}
    reorder = False

    def send(request: httpx.Request) -> httpx.Response:
        path, params = request.url.path, dict(request.url.params)
        requests.append((path, params))
        if path in {"/api/v1/equipment/motor-001", "/api/v1/equipment/motor-002"}:
            body: dict[str, Any] = second if path.endswith("002") else first
        elif path == "/api/v1/equipment":
            body = {"items": [second, first] if reorder else [first, second], "next_cursor": None}
        elif fail:
            return httpx.Response(503, headers={"X-Request-ID": "safe-test-id"}, json={})
        else:
            body = {"items": [], "next_cursor": None}
        return httpx.Response(200, json=body)

    client = ApiClient(Settings(), transport=httpx.MockTransport(send))
    monkeypatch.setattr("dashboard.app.api_client", lambda _: client)
    app = AppTest.from_string(
        "from dashboard.app import api_client\nfrom dashboard.config import Settings\n"
        "from dashboard.equipment import render\nrender(api_client(Settings()), refresh=True, auto=True, manual=True)",
        default_timeout=20,
    ).run()
    assert not app.exception and app.selectbox(key="_equipment_selected").value == DEVICE
    assert "Нет завершённых окон" in app.get("html")[-1].proto.body
    app.selectbox(key="_equipment_selected").set_value("motor-002").run()
    reorder = True
    app.run()
    assert app.selectbox(key="_equipment_selected").value == "motor-002"
    app.selectbox(key="_equipment_window").set_value(WindowKind.SLIDING).run()
    assert requests[-1][1]["window_kind"] == WindowKind.SLIDING
    assert requests[-1][1]["device_id"] == "motor-002"
    assert "cursor" not in requests[-1][1]
    fail = True
    app.run()
    assert not app.exception
    assert any("safe-test-id" in message.value for message in app.error)
    assert any("Устарело" in message.value for message in app.warning)
    app.selectbox(key="_equipment_status").set_value(Status.NO_DATA).run()
    assert app.selectbox(key="_equipment_selected").value is None
    assert any("не соответствует фильтрам" in message.value for message in app.info)
    client.close()


def test_localized_catalog_names_preserve_api_identifiers() -> None:
    from producer.catalog import build_catalog

    motor = next(device for device in build_catalog(20) if device.device_id == "motor-001")
    assert device_name(motor) == "Электродвигатель 001"
    item = Equipment.model_validate(EQUIPMENT | {"display_name": motor.display_name})
    before = item.model_dump(mode="json")
    assert device_name(item) == "Электродвигатель 001"
    assert item.model_dump(mode="json") == before
    assert device_name(item.model_copy(update={"display_name": "Test motor A"})) == "Test motor A"

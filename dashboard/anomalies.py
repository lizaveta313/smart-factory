"""Filter and inspect persisted anomaly records."""

from collections import Counter
from datetime import UTC, datetime, timedelta
from functools import partial

import pandas as pd
from plotly import graph_objects as go
import streamlit as st

from backend.models import Anomaly, DeviceType, Direction, Equipment, Sensor, utc_ms
from dashboard.analytics import SENSORS, device_name, profiles
from dashboard.api_client import ApiClient, ApiResponse
from dashboard.filters import cursor_buttons, equipment_type, scoped, select, time_filter, visible
from dashboard.state import Batch, Interval
from dashboard.ui import PRIMARY, SECONDARY, UNIT_LABELS, empty_state, format_utc, metric_row, plotly_chart, split_columns, style_chart

DEVICE_KEY = "alerts_device"
SENSOR_KEY = "alerts_sensor"
DIRECTIONS = {Direction.ABOVE: "Выше", Direction.BELOW: "Ниже"}
LABELS = ("Anomaly Records", "Affected Devices", "Above Threshold", "Below Threshold")


def anomaly_values(rows: list[Anomaly]) -> tuple[int, int, int, int]:
    directions = Counter(row.direction for row in rows)
    return len(rows), len({row.device_id for row in rows}), directions[Direction.ABOVE], directions[Direction.BELOW]


def journal_rows(rows: list[Anomaly]) -> list[dict[str, str | int]]:
    return [{
        "Время события (UTC)": utc_ms(row.event_time).replace("T", " ").replace("Z", " UTC"),
        "ID устройства": row.device_id, "Датчик": SENSORS[row.sensor][0],
        "Показание": f"{row.value:.3f}", "Порог": f"{row.threshold:.3f}",
        "Ед. изм.": UNIT_LABELS.get(row.unit, row.unit), "Направление": DIRECTIONS[row.direction],
        "Отклонение": f"{round(row.value - row.threshold, 3):+.3f}", "Версия профиля": row.profile_version,
    } for row in rows]


def alert_charts(rows: list[Anomaly], bounds: Interval) -> tuple[go.Figure, go.Figure]:
    span = (bounds[1] - bounds[0]).total_seconds()
    minutes = next(size for size in (1, 5, 15, 60, 360, 1440) if span <= size * 60 * 96)
    sensors = Counter(row.sensor for row in rows)
    sensors_chart = go.Figure(go.Bar(
        x=[SENSORS[sensor][0] for sensor in SENSORS if sensor in sensors],
        y=[sensors[sensor] for sensor in SENSORS if sensor in sensors], marker_color=SECONDARY,
        hovertemplate="%{x}<br>Аномалий: %{y}<extra></extra>",
    ))
    buckets = Counter(int(row.event_time.timestamp() // (minutes * 60)) * minutes * 60 for row in rows)
    times = sorted(buckets)
    timeline = go.Figure(go.Bar(
        x=[utc_ms(datetime.fromtimestamp(start + minutes * 30, UTC)) for start in times],
        y=[buckets[start] for start in times], width=minutes * 48000, marker_color=PRIMARY,
        customdata=[format_utc(datetime.fromtimestamp(start, UTC)) for start in times],
        hovertemplate=f"Начало интервала %{{customdata}}<br>Аномалий: %{{y}} за {minutes} мин<extra></extra>",
    ))
    sensors_chart.update_xaxes(title_text="Датчик")
    timeline.update_xaxes(type="date", title_text=f"Время события (UTC) · интервалы {minutes} мин")
    for figure, largest in ((sensors_chart, max(sensors.values(), default=0)), (timeline, max(buckets.values(), default=0))):
        style_chart(figure).update_layout(height=280, yaxis={
            "title": "Аномалий", "rangemode": "tozero", "dtick": max(1, (largest + 4) // 5),
        })
    return sensors_chart, timeline


def devices(
    api: ApiClient, kind: DeviceType | None, now: datetime, *, auto: bool, manual: bool,
) -> tuple[str | None, DeviceType | None]:
    catalog: Batch[Equipment] = scoped("alerts_catalog", kind, Batch)
    if catalog.due(now, live=auto, manual=manual, cadence=timedelta(minutes=1)):
        fetch = partial(api.equipment, device_type=kind)
        catalog.load(lambda: ApiResponse(api.collect_pages(fetch, cursor=catalog.cursor)), now)
    pinned: Equipment | None = st.session_state.get("alerts_device_item")
    options = {item.device_id: item for item in
               (catalog.observation.response.data.items if catalog.observation.response else [])}
    if pinned is not None and (kind is None or pinned.device_type == kind):
        options.setdefault(pinned.device_id, pinned)
    previous = st.session_state.get(DEVICE_KEY)
    if previous is not None and previous not in options:
        st.session_state[DEVICE_KEY] = st.session_state[f"_{DEVICE_KEY}"] = None
    selected = select("Устройство", [None, *options], DEVICE_KEY,
                      format_func=lambda value: f"{device_name(options[value])} · {value}" if value else "Все устройства")
    item = options.get(selected)
    st.session_state["alerts_device_item"] = item
    if catalog.observation.error:
        visible(catalog.observation, now, stamp=False)
    if catalog.next_cursor is not None or catalog.browsing:
        with st.expander("Страницы каталога"):
            cursor_buttons(catalog, "alerts_devices", follow=True, noun="device page")
    return selected, item.device_type if item else kind


def sensor_filter(kind: DeviceType | None) -> Sensor | None:
    selected = list(SENSORS) if kind is None else [Sensor(reference.name) for reference in profiles()[kind].sensors]
    if (previous := st.session_state.get(SENSOR_KEY)) is not None and previous not in selected:
        st.session_state[SENSOR_KEY] = st.session_state[f"_{SENSOR_KEY}"] = None
    return select("Датчик", [None, *selected], SENSOR_KEY,
                  format_func=lambda value: SENSORS[value][0] if value else "Все датчики")


def render(api: ApiClient, *, auto: bool, manual: bool) -> None:
    now = datetime.now(UTC)
    type_column, device_column = split_columns("alert-device-filters", [1, 1.4])
    with type_column:
        kind = equipment_type("alerts_type")
    with device_column:
        device_id, profile_type = devices(api, kind, now, auto=auto, manual=manual)
    sensor_column, direction_column, time_column = split_columns("alert-record-filters", [1, 1, 1.4])
    with sensor_column:
        sensor = sensor_filter(profile_type)
    with direction_column:
        direction = select("Направление", [None, *DIRECTIONS], "alerts_direction",
                           format_func=lambda value: DIRECTIONS[value] if value else "Все направления")
    with time_column:
        choice = time_filter("alerts", now, max_days=30, follow_label="Следить за новыми аномалиями")
    if choice is None:
        return

    batch: Batch[Anomaly] = scoped(
        "alerts_batch", (kind, device_id, sensor, direction, choice), lambda: Batch(bounds=choice.bounds(now)),
    )
    rolling = choice.follow and not batch.browsing
    if batch.due(now, live=auto and rolling, manual=manual, cadence=timedelta(seconds=api.settings.refresh_interval_seconds)):
        bounds = choice.bounds(now) if rolling else batch.bounds
        assert bounds is not None
        fetch = partial(api.anomalies, from_=bounds[0], to=bounds[1], device_type=kind, device_id=device_id,
                        sensor=sensor, direction=direction)
        batch.load(lambda: ApiResponse(api.collect_pages(fetch, cursor=batch.cursor)), now, bounds=bounds)

    bounds = batch.bounds
    assert bounds is not None
    mode = "Онлайн · новые аномалии" if rolling else "История · фиксированный интервал"
    st.caption(f"{mode} · {format_utc(bounds[0])} → {format_utc(bounds[1])} (конец не включён)")
    page = visible(batch.observation, datetime.now(UTC), stamp=False)
    if page is not None and not page.items and batch.observation.error is not None:
        page = None
    rows = page.items if page is not None else []
    partial_batch = batch.cursor is not None or batch.next_cursor is not None
    if page is not None:
        continuation = "Есть продолжение" if page.next_cursor is not None else "Все результаты загружены"
        st.caption(f"{len(rows):,} записей аномалий · {continuation} · "
                   f"загружено {format_utc(batch.observation.last_success)}")
        if partial_batch:
            st.warning("Частичные результаты. Карточки и графики отражают загруженную порцию.")
        else:
            st.caption("Карточки и графики охватывают весь выбранный интервал.")
    values = anomaly_values(rows) if page is not None else (None,) * len(LABELS)
    metric_row("alert-totals", [(label, value, "") for label, value in zip(LABELS, values, strict=True)])

    if rows:
        sensor_chart, timeline = alert_charts(rows, bounds)
        left, right = split_columns("alert-charts", [1, 1.6])
        with left:
            st.subheader("Аномалии по датчикам")
            plotly_chart(sensor_chart, key="alerts-by-sensor")
        with right:
            st.subheader("Аномалии по времени")
            plotly_chart(timeline, key="alerts-over-time")
        st.subheader("Журнал аномалий")
        st.caption("Пороги и версии профилей сохранены в журнале. Отклонение — разность показания и порога.")
        if len(rows) <= 12:
            with st.container(key="scroll-table-journal"):
                st.table(pd.DataFrame(journal_rows(rows)).set_index("Время события (UTC)"), border="horizontal")
        else:
            st.dataframe(journal_rows(rows), hide_index=True, height=440)
    elif page is not None:
        empty_state("По выбранным фильтрам аномалий нет.", "Измените фильтры или расширьте период.",
                    key="alerts-empty")
    cursor_buttons(batch, "alerts_results", follow=choice.follow)

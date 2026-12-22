"""Equipment catalog, latest readings and per-sensor finalized history."""

from datetime import UTC, datetime, timedelta

import pandas as pd
import streamlit as st

from backend.models import Aggregate, Equipment, Sensor, Status, WindowKind
from dashboard.analytics import (
    DEVICE_TYPE_LABELS, SENSORS, STATUS_LABELS, WINDOW_LABELS, device_matches, device_name, profiles, readings_chart, threshold_state,
)
from dashboard.api_client import ApiClient
from dashboard.filters import (
    CANONICAL_WINDOWS, cursor_buttons, equipment_type, history_batch, load_history, remember, save_choice,
    scoped, select, time_filter, visible,
)
from dashboard.state import Batch, Observation
from dashboard.ui import empty_state, format_number, format_utc, plotly_chart, split_columns

SELECTED = "equipment_selected"


def catalog_rows(items: list[Equipment]) -> list[dict[str, str]]:
    return [{
        "ID устройства": item.device_id, "Оборудование": device_name(item),
        "Тип": DEVICE_TYPE_LABELS[item.device_type], "Состояние": STATUS_LABELS[item.status],
        "Последнее событие (UTC)": format_utc(item.latest.event_time if item.latest else None),
    } for item in items]


def latest_readings(device: Equipment) -> None:
    st.subheader(device_name(device))
    st.caption(f"{device.device_id} · {DEVICE_TYPE_LABELS[device.device_type]} · "
               f"Состояние: {STATUS_LABELS[device.status]} · на {format_utc(device.as_of)}")
    if device.latest is None:
        empty_state("Телеметрии пока нет", "Показания появятся после первого события.", key="no-device-telemetry")
        return

    profile = profiles()[device.device_type]
    latest = device.latest
    age = max(0, (device.as_of - latest.event_time).total_seconds())
    st.caption(f"Последнее событие · {format_utc(latest.event_time)} · {format_number(age, 's', decimals=0)} назад на момент снимка API")
    if device.status == Status.INACTIVE:
        st.warning("Неактивно · показаны последние известные значения.")
    if device.status == Status.WARNING:
        st.warning("Предупреждение · последнее событие помечено API. Проверка использует текущие пороги.")
    st.caption(f"Границы рабочего диапазона включительны, профиль v{profile.profile_version}. "
               "В последних показаниях версия профиля события отсутствует.")
    rows = []
    outside = []
    for reference in profile.sensors:
        sensor = Sensor(reference.name)
        name, unit = SENSORS[sensor]
        value = latest.readings.get(sensor)
        check = threshold_state(value, reference)
        if check in {"Ниже диапазона", "Выше диапазона"}:
            outside.append(f"{name} ({check.lower()})")
        rows.append({"Датчик": name, "Показание": format_number(value, unit, decimals=3),
                     "Нижний порог": format_number(reference.minimum, unit, decimals=3),
                     "Верхний порог": format_number(reference.maximum, unit, decimals=3),
                     "Проверка": check})
    if device.status == Status.WARNING and outside:
        st.warning("За рабочим диапазоном · " + ", ".join(outside))
    with st.container(key="scroll-table-latest"):
        st.table(pd.DataFrame(rows).set_index("Датчик"), border="horizontal")


def history(api: ApiClient, device: Equipment, now: datetime, *, auto: bool, manual: bool) -> None:
    st.subheader("История датчика")
    profile = profiles()[device.device_type]
    references = {Sensor(reference.name): reference for reference in profile.sensors}
    sensor_column, window_column, time_column = split_columns("equipment-history-filters", [1, 1.75, 1.1])
    with sensor_column:
        sensor = select("Датчик", list(references), f"equipment_sensor_{device.device_type}",
                        format_func=lambda value: SENSORS[value][0])
    with window_column:
        kind = select("Окно", list(WINDOW_LABELS), "equipment_window", format_func=WINDOW_LABELS.__getitem__)
    with time_column:
        choice = time_filter("equipment", now)
    if choice is None:
        return
    batch = history_batch("equipment", (device.device_id, sensor, kind), choice, now)
    rows = load_history(batch, api, now, choice=choice, filters={"device_id": device.device_id, "sensor": sensor,
                        "window_kind": kind}, auto=auto, manual=manual)
    if rows:
        st.caption(f"Пунктир — текущие пороги профиля v{profile.profile_version}. "
                   "История окон не содержит версию профиля.")
        revision = repr((device.device_id, sensor, kind, choice, batch.cursor))
        plotly_chart(readings_chart(rows, sensor, references[sensor], profile.profile_version, revision=revision),
                     key="equipment-sensor-chart")
        with st.expander("Результаты окон"):
            st.dataframe(window_rows(rows, sensor), hide_index=True, height=250)
    elif rows is not None:
        empty_state("Нет завершённых окон", "Выберите другой датчик, тип окна или период UTC.",
                    key="equipment-windows-empty")
    cursor_buttons(batch, "equipment_windows", follow=choice.follow)
    st.caption(CANONICAL_WINDOWS)


def window_rows(rows: list[Aggregate], sensor: Sensor) -> list[dict[str, str | float | int]]:
    return [{"Начало окна (UTC)": format_utc(row.window_start), "Конец окна (UTC)": format_utc(row.window_end),
             "Среднее": stats.avg, "Минимум": stats.min, "Максимум": stats.max, "Событий": row.event_count}
            for row in rows if (stats := row.stats.get(sensor)) is not None]


def render(api: ApiClient, *, refresh: bool, auto: bool, manual: bool) -> None:
    now = datetime.now(UTC)
    type_column, status_column = split_columns("equipment-catalog-filters", 2)
    with type_column:
        kind = equipment_type("equipment_type")
    with status_column:
        status = select("Состояние", [None, *STATUS_LABELS], "equipment_status",
                        format_func=lambda value: STATUS_LABELS[value] if value else "Все состояния")

    st.subheader("Каталог оборудования")
    batch: Batch[Equipment] = scoped("equipment_catalog", (kind, status), Batch)
    if batch.due(now, live=refresh, manual=manual, cadence=timedelta()):
        batch.load(lambda: api.equipment(device_type=kind, status=status, limit=25, cursor=batch.cursor), now)
    page = visible(batch.observation, datetime.now(UTC), expire=not batch.browsing)
    items = page.items if page else []
    if page is not None:
        st.caption(f"{len(items):,} строк каталога · "
                   f"{'Есть продолжение' if page.next_cursor else 'Все результаты загружены'}")
        if items:
            st.dataframe(catalog_rows(items), hide_index=True, height=min(300, 41 + 35 * len(items)))
        else:
            empty_state("Оборудование не найдено", "Измените фильтр типа или состояния.", key="catalog-empty")
    cursor_buttons(batch, "equipment_catalog", follow=True, noun="page")

    if SELECTED not in st.session_state and items:
        st.session_state[SELECTED] = items[0].device_id
    selected: str | None = st.session_state.get(SELECTED)
    current = None
    if selected is not None:
        detail: Observation[Equipment] = scoped("equipment_detail", (selected, kind, status), Observation)
        if refresh or detail.response is None and detail.error is None:
            detail.poll(lambda: api.equipment_detail(selected), lambda: datetime.now(UTC))
        current = visible(detail, datetime.now(UTC), expire=True, stamp=False)
        if current is not None and detail.error is None and not device_matches(current, kind, status):
            st.session_state[SELECTED] = st.session_state[f"_{SELECTED}"] = selected = None
            st.session_state["equipment_selection_notice"] = True
            current = None
    if st.session_state.get("equipment_selection_notice"):
        st.info("Предыдущее устройство не соответствует фильтрам. Выберите устройство из каталога.")

    names = {item.device_id: device_name(item) for item in items}
    if selected is not None:
        names.setdefault(selected, device_name(current) if current else selected)
    st.selectbox("Устройство", [None, *names], key=remember(SELECTED),
                 format_func=lambda value: f"{names[value]} · {value}" if value else "Выберите оборудование",
                 placeholder="Выберите оборудование", on_change=choose_device)
    if current is not None:
        latest_readings(current)
        history(api, current, now, auto=auto, manual=manual)


def choose_device() -> None:
    save_choice(SELECTED)
    st.session_state["equipment_selection_notice"] = False

"""Shared filters and cursor navigation for the dashboard pages."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import TypeVar, TypedDict

import streamlit as st

from backend.models import Aggregate, DeviceType, Sensor, WindowKind
from dashboard.analytics import DEVICE_TYPE_LABELS, profiles
from dashboard.api_client import ApiClient, ApiResponse, Model
from dashboard.state import Batch, Interval, Observation, Row, failure_state
from dashboard.ui import STATE_LABELS, api_error, format_utc

PRESETS = {
    "Last 15 minutes": timedelta(minutes=15), "Last hour": timedelta(hours=1),
    "Last 6 hours": timedelta(hours=6), "Last 24 hours": timedelta(days=1), "Last 7 days": timedelta(days=7), "Last 30 days": timedelta(days=30),
}
CUSTOM = "Custom UTC interval"
PRESET_LABELS = {
    "Last 15 minutes": "Последние 15 минут",
    "Last hour": "Последний час",
    "Last 6 hours": "Последние 6 часов",
    "Last 24 hours": "Последние 24 часа",
    "Last 7 days": "Последние 7 суток",
    "Last 30 days": "Последние 30 суток",
    CUSTOM: "Произвольный интервал UTC",
}
PAGINATION_LABELS = {
    "batch": ("Первая порция", "Следующая порция"),
    "page": ("Первая страница", "Следующая страница"),
    "device page": ("Первая страница устройств", "Следующая страница устройств"),
}
CANONICAL_WINDOWS = (
    "Финализированные окна: при конфликте после восстановления сохраняется первый записанный результат."
)
WidgetOption = TypeVar("WidgetOption")
Value = TypeVar("Value")


class HistoryFilters(TypedDict, total=False):
    device_id: str | None
    device_type: DeviceType | None
    sensor: Sensor | None
    window_kind: WindowKind


def remember(key: str) -> str:
    widget = f"_{key}"
    if key in st.session_state and widget not in st.session_state:
        st.session_state[widget] = st.session_state[key]
    return widget


def save_choice(key: str) -> None:
    st.session_state[key] = st.session_state[f"_{key}"]


def select(
    label: str, values: Sequence[WidgetOption], key: str, *, format_func: Callable[[WidgetOption], str] = str,
) -> WidgetOption:
    return st.selectbox(label, values, format_func=format_func, key=remember(key),
                        placeholder="Выберите значение",
                        on_change=save_choice, args=(key,))


def equipment_type(key: str) -> DeviceType | None:
    return select("Тип оборудования", [None, *profiles()], key,
                  format_func=lambda value: DEVICE_TYPE_LABELS[value] if value else "Все типы")


def scoped(key: str, scope: object, factory: Callable[[], Value]) -> Value:
    entry = st.session_state.get(key)
    if entry is None or entry[0] != scope:
        entry = (scope, factory())
        st.session_state[key] = entry
    return entry[1]


def validate_interval(start: str, end: str, *, max_days: int = 7) -> Interval:
    try:
        bounds = datetime.fromisoformat(start.strip()), datetime.fromisoformat(end.strip())
    except ValueError:
        raise ValueError("Укажите обе границы в формате ISO UTC, например 2026-12-13T10:00:00Z.") from None
    if any(value.utcoffset() != timedelta(0) for value in bounds):
        raise ValueError("Используйте время UTC с суффиксом Z или +00:00.")
    first, last = (value.astimezone(UTC) for value in bounds)
    if not timedelta(0) < last - first <= timedelta(days=max_days):
        raise ValueError(f"Выберите положительный интервал UTC длительностью не более {max_days} сут.")
    return first, last


@dataclass(frozen=True)
class TimeChoice:
    preset: str
    follow: bool = False
    fixed: Interval | None = None

    def bounds(self, now: datetime) -> Interval:
        return self.fixed or (now - PRESETS[self.preset], now)


def time_filter(
    prefix: str, now: datetime, *, default: str = "Last 15 minutes", max_days: int = 7,
    follow_label: str = "Обновлять историю",
) -> TimeChoice | None:
    options = [default, *(preset for preset, duration in PRESETS.items()
                          if preset != default and duration <= timedelta(days=max_days)), CUSTOM]
    preset = select("Период", options, f"{prefix}_range", format_func=PRESET_LABELS.__getitem__)
    if preset == CUSTOM:
        start, end = st.columns(2)
        keys = f"{prefix}_from", f"{prefix}_to"
        initial = now.replace(microsecond=0)
        values: list[str] = []
        for column, label, key, value in zip(
            (start, end), ("Начало (UTC)", "Конец (UTC)"), keys, (initial - timedelta(hours=1), initial), strict=True,
        ):
            st.session_state.setdefault(key, value.isoformat().replace("+00:00", "Z"))
            with column:
                values.append(st.text_input(label, key=remember(key), on_change=save_choice, args=(key,)))
        try:
            return TimeChoice(preset, fixed=validate_interval(*values, max_days=max_days))
        except ValueError as error:
            st.warning(str(error))
            return None
    if preset == "Last 15 minutes":
        key = f"{prefix}_follow"
        follow = st.toggle(follow_label, value=True, key=remember(key), on_change=save_choice, args=(key,))
        return TimeChoice(preset, follow)
    return TimeChoice(preset)


def visible(
    observation: Observation[Model], now: datetime, *, expire: bool = False, stamp: bool = True,
) -> Model | None:
    if observation.error is not None:
        st.caption(STATE_LABELS[failure_state(observation.error)])
        api_error(observation.error)
    if observation.response is None:
        return None
    aged = expire and observation.aged(now)
    if aged and observation.error:
        st.caption(f"Последняя успешная загрузка · {format_utc(observation.last_success)}")
        return None
    if observation.error or aged:
        st.warning(f"Устарело · загружено {format_utc(observation.last_success)}.")
    elif stamp:
        st.caption(f"Загружено · {format_utc(observation.last_success)}")
    return observation.response.data


def cursor_buttons(batch: Batch[Row], prefix: str, *, follow: bool, noun: str = "batch") -> None:
    if batch.cursor is None and batch.next_cursor is None and not batch.browsing:
        return
    first, next_, resume = st.columns(3)
    with first:
        st.button(PAGINATION_LABELS[noun][0], key=f"{prefix}_first", on_click=batch.first, disabled=batch.cursor is None)
    with next_:
        st.button(PAGINATION_LABELS[noun][1], key=f"{prefix}_next", on_click=batch.advance, disabled=batch.next_cursor is None)
    with resume:
        if follow and batch.browsing:
            st.button("К текущим данным", key=f"{prefix}_resume", on_click=batch.resume)


def history_batch(
    prefix: str, scope: tuple[object, ...], choice: TimeChoice, now: datetime,
) -> Batch[Aggregate]:
    return scoped(f"{prefix}_history_batch", (choice, *scope), lambda: Batch(bounds=choice.bounds(now)))


def load_history(
    batch: Batch[Aggregate], api: ApiClient, now: datetime, *, choice: TimeChoice,
    filters: HistoryFilters, auto: bool, manual: bool,
) -> list[Aggregate] | None:
    rolling = choice.follow and not batch.browsing
    cadence = timedelta(seconds=max(30, 6 * api.settings.refresh_interval_seconds))
    if batch.due(now, live=auto and rolling, manual=manual, cadence=cadence):
        bounds = choice.bounds(now) if rolling else batch.bounds
        assert bounds is not None
        start, end = bounds
        fetch = partial(api.aggregates, from_=start, to=end, **filters)
        batch.load(lambda: ApiResponse(api.collect_pages(fetch, cursor=batch.cursor)), now, bounds=bounds)
    mode = "История онлайн · скользящий интервал" if rolling else "История · фиксированный интервал"
    if batch.bounds is not None:
        start, end = batch.bounds
        mode += f" · {format_utc(start)} → {format_utc(end)} (конец не включён)"
    st.caption(mode)
    page = visible(batch.observation, datetime.now(UTC), stamp=False)
    if page is None:
        return None
    continuation = "Есть продолжение" if page.next_cursor is not None else "Все результаты загружены"
    st.caption(f"{len(page.items):,} строк окон · {continuation} · "
               f"загружено {format_utc(batch.observation.last_success)}")
    if page.items:
        st.caption(f"Концы окон · {format_utc(page.items[0].window_end)} → "
                   f"{format_utc(page.items[-1].window_end)}")
    if batch.cursor is not None or page.next_cursor is not None:
        st.warning("Частичная история. График отражает текущую порцию, последнее время может встречаться в следующей.")
    return page.items

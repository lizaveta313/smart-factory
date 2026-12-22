"""Overview of current equipment and finalized events."""

from collections import Counter
from datetime import UTC, datetime
from functools import partial

import streamlit as st

from backend.models import Aggregate, DeviceType, Equipment, Page, WindowKind
from dashboard.analytics import DEVICE_TYPE_LABELS, STATUS_LABELS, events_chart, profiles, status_chart, status_counts
from dashboard.api_client import ApiClient, ApiResponse, Overview
from dashboard.filters import (
    CANONICAL_WINDOWS, cursor_buttons, equipment_type, history_batch, load_history, scoped, time_filter, visible,
)
from dashboard.state import Batch, DisplayState, Monitor, Observation
from dashboard.ui import PIPELINE_LABELS, STATE_LABELS, empty_state, format_utc, metric_row, plotly_chart, split_columns

OVERVIEW_KPIS = ("Known Equipment", "Active Equipment", "Finalized Events", "Anomaly Records")


def overview_values(overview: Overview | None) -> tuple[int | None, ...]:
    if overview is None:
        return (None,) * len(OVERVIEW_KPIS)
    return overview.known_devices, overview.active_devices, overview.finalized_events, overview.anomaly_count


def distribution(api: ApiClient, device_type: DeviceType | None, now: datetime, refresh: bool) -> None:
    st.subheader("Состояние оборудования")
    observation: Observation[Page[Equipment]] = scoped("overview_equipment", device_type, Observation)
    if refresh or observation.response is None and observation.error is None:
        fetch = partial(api.equipment, device_type=device_type)
        observation.poll(lambda: ApiResponse(api.collect_pages(fetch)), lambda: datetime.now(UTC))
    page = visible(observation, datetime.now(UTC), expire=True, stamp=False)
    if page is None:
        return
    if not page.items:
        empty_state("Оборудование не найдено", "Выберите другой тип оборудования.", key="overview-equipment-empty")
        return
    items = page.items
    st.caption(f"{len(items):,} строк каталога · на {format_utc(items[0].as_of)}")
    if page.next_cursor is not None:
        st.warning("Каталог загружен частично. График и счётчики отражают только загруженные устройства.")
    plotly_chart(status_chart(items), key="overview-status-chart")
    counts = status_counts(items)
    st.caption(" · ".join(f"{label} {counts[status]:,}" for status, label in STATUS_LABELS.items()))
    if device_type is None:
        types = Counter(item.device_type for item in items)
        st.dataframe(
            [{"Тип оборудования": DEVICE_TYPE_LABELS[kind], "Устройств": types[kind]}
             for kind in profiles() if types[kind]],
            hide_index=True, height="content",
        )


def streaming_summary(overview: Overview | None, monitor: Monitor, now: datetime) -> None:
    st.subheader("Сводка потока")
    st.caption("Метрики всего потока. Задержка измеряется от публикации до записи последних показаний в PostgreSQL.")
    snapshot = monitor.metrics.response.data if monitor.metrics.response is not None else None
    flink = database = None
    if snapshot is not None:
        for name, status, observed in (
            ("Flink", snapshot.flink_status, snapshot.flink_observed_at),
            ("PostgreSQL", snapshot.database_status, snapshot.database_observed_at),
        ):
            state = monitor.source(status, observed, now)
            if state in {DisplayState.AVAILABLE, DisplayState.STALE}:
                if name == "Flink":
                    flink = snapshot
                else:
                    database = snapshot
            st.caption(f"{name} · {STATE_LABELS[state]} · наблюдение {format_utc(observed)}")
    fields = (
        ("Pipeline Status", PIPELINE_LABELS[overview.pipeline_status] if overview else None, ""),
        ("Accepted Events/sec", flink.accepted_per_second if flink else None, "events/s"),
        ("Kafka Pending Records", flink.source_pending_records if flink else None, ""),
        ("Latest-write latency P50", database.latest_write_latency_p50_ms if database else None, "ms"),
        ("Latest-write latency P95", database.latest_write_latency_p95_ms if database else None, "ms"),
        ("Latency Sample Size", database.latest_write_latency_samples if database else None, ""),
    )
    metric_row("overview-flink", fields[:3])
    metric_row("overview-database", fields[3:])


def render(api: ApiClient, monitor: Monitor, *, refresh: bool, auto: bool, manual: bool) -> None:
    now = datetime.now(UTC)
    equipment_column, time_column = split_columns("overview-filters", 2)
    with equipment_column:
        kind = equipment_type("overview_type")
    with time_column:
        choice = time_filter("overview", now)

    overview = None
    history: Batch[Aggregate] | None = None
    if choice is not None:
        history = history_batch("overview", (kind,), choice, now)
        interval = choice.bounds(now) if choice.follow and not history.browsing else history.bounds
        assert interval is not None
        observation: Observation[Overview] = scoped("overview_kpis", (kind, choice), Observation)
        if refresh or observation.response is None and observation.error is None:
            observation.poll(lambda: api.overview(device_type=kind, from_=interval[0], to=interval[1]),
                             lambda: datetime.now(UTC))
        overview = visible(observation, datetime.now(UTC), expire=True, stamp=False)

    metric_row("overview-totals", [(label, value, "") for label, value in
                                  zip(OVERVIEW_KPIS, overview_values(overview), strict=True)])
    st.caption("Устройства — текущее состояние. События и аномалии — за выбранный период.")
    if overview is not None:
        st.caption(f"Снимок API · {format_utc(overview.as_of)} · период подсчёта "
                   f"{format_utc(overview.from_)} → {format_utc(overview.to)} (конец не включён)")

    status_column, history_column = split_columns("overview-charts", [1, 1.7], gap="medium")
    with status_column:
        distribution(api, kind, now, refresh)
    with history_column:
        st.subheader("Завершённые события по времени")
        if choice is not None and history is not None:
            rows = load_history(history, api, now, choice=choice, filters={"device_type": kind,
                                "window_kind": WindowKind.TUMBLING}, auto=auto, manual=manual)
            if rows:
                revision = repr((kind, choice, history.cursor))
                plotly_chart(events_chart(rows, revision=revision), key="overview-events-chart")
            elif rows is not None:
                empty_state("Нет завершённых окон", "Выберите другой период.", key="overview-windows-empty")
            cursor_buttons(history, "overview_windows", follow=choice.follow)
            st.caption(CANONICAL_WINDOWS)
    streaming_summary(overview, monitor, datetime.now(UTC))

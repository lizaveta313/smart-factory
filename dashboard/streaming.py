"""Flink and PostgreSQL metrics from the shared observation."""

from datetime import UTC, datetime, timedelta

from plotly import graph_objects as go
import streamlit as st

from backend.models import StreamingMetrics
from dashboard.metric_history import SourceHistory, plot_values
from dashboard.state import DisplayState, Monitor, failure_state
from dashboard.ui import JOB_LABELS, PRIMARY, SECONDARY, api_error, empty_state, format_utc, kpi, metric_row, plotly_chart, source_card, split_columns, style_chart

COUNTER_FIELDS = (
    ("Received Total", "received_total"), ("Accepted Total", "accepted_total"), ("Invalid Total", "invalid_total"),
    ("Duplicate Total", "duplicate_total"), ("Too Late Total", "too_late_total"),
)
AXIS_LABELS = {
    "Accepted rate": "Скорость приёма", "Pending records": "Непрочитанные записи",
    "Events/s": "Событий/с", "Records": "Записей", "Milliseconds": "Миллисекунды",
}


def used_slots(total: int | None, available: int | None) -> int | None:
    if total is None or available is None or not 0 <= available <= total:
        return None
    return total - available


def source_data(
    monitor: Monitor, now: datetime,
) -> tuple[DisplayState, StreamingMetrics | None, DisplayState, StreamingMetrics | None]:
    observation = monitor.metrics
    if observation.response is None:
        state = failure_state(observation.error) if observation.error else DisplayState.LOADING
        return state, None, state, None
    snapshot = observation.response.data
    flink = monitor.source(snapshot.flink_status, snapshot.flink_observed_at, now)
    database = monitor.source(snapshot.database_status, snapshot.database_observed_at, now)
    visible = {DisplayState.AVAILABLE, DisplayState.STALE}
    return flink, snapshot if flink in visible else None, database, snapshot if database in visible else None


def history_chart(
    history: SourceHistory, selections: tuple[tuple[int, str], ...], axis: str, gap_after: timedelta,
) -> go.Figure | None:
    figure = go.Figure()
    enough = False
    for (index, label), color in zip(selections, (PRIMARY, SECONDARY)):
        x, y = plot_values(history, index, gap_after)
        enough |= sum(value is not None for value in y) >= 2
        figure.add_scatter(
            x=x, y=y, name=AXIS_LABELS.get(label, label), mode="lines+markers", connectgaps=False,
            line={"color": color, "width": 2}, marker={"size": 6},
            hovertemplate="%{x|%Y-%m-%d %H:%M:%S} UTC<br>%{y}<extra>%{fullData.name}</extra>",
        )
    if not enough:
        return None
    return style_chart(figure).update_layout(height=280, xaxis={"type": "date", "title": "Время наблюдения (UTC)"},
                                           yaxis={"title": AXIS_LABELS.get(axis, axis), "rangemode": "tozero"}, uirevision=axis)


def show_chart(
    title: str, history: SourceHistory, selections: tuple[tuple[int, str], ...], axis: str,
    gap_after: timedelta, key: str,
) -> None:
    st.markdown(f"**{title}**")
    chart = history_chart(history, selections, axis, gap_after)
    if chart is None:
        empty_state("Ожидание наблюдений", "Нужно не менее двух доступных измерений.", key=key)
    else:
        plotly_chart(chart, key=key)


def render(monitor: Monitor, *, refresh_seconds: float) -> None:
    flink_state, flink, db_state, database = source_data(monitor, datetime.now(UTC))
    snapshot = monitor.metrics.response.data if monitor.metrics.response else None
    left, right = st.columns(2)
    with left:
        source_card("Flink source", flink_state, "Flink REST · метрики обработки и кластера",
                    snapshot.flink_observed_at if snapshot else None)
    with right:
        source_card("PostgreSQL source", db_state, "База данных · задержка записи показаний",
                    snapshot.database_observed_at if snapshot else None)

    if monitor.metrics.error is not None:
        api_error(monitor.metrics.error)

    st.subheader("Выполнение задания Flink")
    current = flink if flink_state == DisplayState.AVAILABLE else None
    metric_row("execution", (
        ("Flink Job Status", JOB_LABELS.get(current.job_status, "Неизвестно") if current and current.job_status else None, ""),
        ("Accepted Events/sec", flink.accepted_per_second if flink else None, "events/s"),
        ("Kafka Pending Records", flink.source_pending_records if flink else None, ""),
    ))
    st.caption(f"ID задания · {current.job_id if current and current.job_id else '—'}")
    if current and current.job_id is None:
        st.caption("Flink REST доступен. Активное задание отсутствует.")
    if flink and flink.accepted_per_second is None:
        st.caption("Скорость приёма · ожидание сопоставимых снимков Flink.")
    st.caption("Ожидающие записи — непрочитанные события источника Kafka.")

    st.subheader("Счётчики событий")
    metric_row("event-counters", tuple((label, getattr(flink, field) if flink else None, "") for label, field in COUNTER_FIELDS))
    st.caption("Счётчики относятся к текущей попытке исполнения и могут сбрасываться. Снимки REST асинхронны.")

    st.subheader("Ресурсы кластера")
    total = flink.slots_total if flink else None
    available = flink.slots_available if flink else None
    occupied = used_slots(total, available)
    metric_row("cluster", (
        ("Parallelism", flink.parallelism if flink else None, ""),
        ("Task Managers", flink.task_managers if flink else None, ""),
        ("Total Slots", total, ""), ("Available Slots", available, ""), ("Used Slots", occupied, ""),
    ))
    if occupied is not None and total:
        st.progress(occupied / total, text=f"Занято слотов · {occupied:,} из {total:,}")

    left, right = split_columns("checkpoint-latency", [1, 1.65], gap="medium")
    with left:
        st.subheader("Контрольные точки")
        st.markdown("**Последняя завершённая контрольная точка**")
        st.caption(format_utc(flink.last_completed_checkpoint_at if flink else None))
        kpi("Failed Checkpoints Total", flink.failed_checkpoints_total if flink else None)
        st.caption("Контрольные точки сохраняют согласованное состояние Flink. JDBC: доставка не менее одного раза. "
                   "Счётчик ошибок учитывает неуспешные попытки.")
    with right:
        st.subheader("Задержка записи показаний")
        metric_row("latency", (
            ("Latest-write latency P50", database.latest_write_latency_p50_ms if database else None, "ms"),
            ("Latest-write latency P95", database.latest_write_latency_p95_ms if database else None, "ms"),
        ))
        metric_row("latency-sample", (
            ("Latency Sample Size", database.latest_write_latency_samples if database else None, ""),
            ("Latency Sample Window", database.latest_write_latency_window_s if database else None, "s"),
        ))
        if database is not None and database.latest_write_latency_samples == 0:
            st.caption("В выбранном интервале нет измерений задержки.")
        st.caption("Разность времени первой записи в PostgreSQL и публикации для последних показаний.")

    st.subheader("История наблюдений")
    st.caption("В сессии хранится до 120 наблюдений каждого источника. Разрывы означают пропуски или смену попытки исполнения.")
    gap_after = timedelta(seconds=max(15, 3 * refresh_seconds))
    left, right = split_columns("streaming-history", 2)
    with left:
        show_chart("Скорость приёма событий", monitor.history.flink, ((0, "Accepted rate"),),
                   "Events/s", gap_after, "streaming-rate")
    with right:
        show_chart("Непрочитанные записи Kafka", monitor.history.flink, ((1, "Pending records"),),
                   "Records", gap_after, "streaming-pending")
    show_chart("Задержка записи P50/P95", monitor.history.database, ((0, "P50"), (1, "P95")),
               "Milliseconds", gap_after, "streaming-latency")

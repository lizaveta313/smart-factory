"""Streamlit navigation, shared refresh and source diagnostics."""

from datetime import UTC, datetime
from functools import partial
import json
import logging
from typing import Literal

import streamlit as st

from backend.models import Liveness, Readiness
from dashboard import anomalies, equipment, overview, streaming
from dashboard.api_client import ApiClient
from dashboard.config import ConfigurationError, Settings
from dashboard.state import DisplayState, Monitor, Observation, failure_state
from dashboard.ui import (
    ERROR_MESSAGES, api_error, format_utc, install_styles, kpi, page_header, product_header, source_card,
)

SourceView = Literal["All sources", "Flink", "PostgreSQL"]


@st.cache_resource(on_release=ApiClient.close, max_entries=1, show_spinner=False)
def api_client(settings: Settings) -> ApiClient:
    return ApiClient(settings)


def health_card(
    title: str, observation: Observation[Liveness] | Observation[Readiness], description: str, now: datetime,
) -> None:
    state = observation.status(now)
    request_id = None
    if observation.error:
        description = ERROR_MESSAGES[observation.error.kind]
        request_id = observation.error.request_id
    elif observation.response and isinstance(observation.response.data, Readiness):
        database = observation.response.data.database
        if database != "ok":
            description = "Схема базы данных ещё не готова." if database == "schema_not_ready" else "База данных недоступна."
            request_id = observation.response.request_id
    source_card(title, state, description, observation.last_success, request_id)


def render_sources(monitor: Monitor, view: SourceView, now: datetime, *, show_kpis: bool) -> None:
    observation = monitor.metrics
    snapshot = observation.response.data if observation.response else None
    sources = (
        ("Flink", snapshot.flink_observed_at if snapshot else None,
         snapshot.flink_status if snapshot else "unavailable", "Метрики Flink REST",
         "Accepted rate", snapshot.accepted_per_second if snapshot else None, "events/s"),
        ("PostgreSQL", snapshot.database_observed_at if snapshot else None,
         snapshot.database_status if snapshot else "unavailable", "Метрики базы данных",
         "Latest-write latency P50", snapshot.latest_write_latency_p50_ms if snapshot else None, "ms"),
    )
    selected = [source for source in sources if view in ("All sources", source[0])]
    columns = st.columns(2) if len(selected) == 2 else [st.container()]
    for column, (title, observed, status, detail, label, value, unit) in zip(columns, selected, strict=True):
        if snapshot is None:
            state = failure_state(observation.error) if observation.error else DisplayState.LOADING
        else:
            state = monitor.source(status, observed, now)
        with column:
            source_card(title, state, detail, observed)
            if show_kpis:
                kpi(label, value if state in {DisplayState.AVAILABLE, DisplayState.STALE} else None, unit)

    if observation.error:
        api_error(observation.error)


def workspace(monitor: Monitor, api: ApiClient, auto: bool, view: SourceView, page_path: str) -> None:
    updated, action = st.columns([4, 1], vertical_alignment="center")
    with action:
        manual = st.button("Обновить сейчас", width="stretch")
    refresh = monitor.should_poll(auto, manual)
    if refresh:
        with st.spinner("Загрузка данных источников…"):
            monitor.poll(api)
    with updated:
        st.caption(f"Последнее успешное обновление · {format_utc(monitor.last_success)}")
    if page_path == "":
        overview.render(api, monitor, refresh=refresh, auto=auto, manual=manual)
    elif page_path == "equipment":
        equipment.render(api, refresh=refresh, auto=auto, manual=manual)
    elif page_path == "anomalies":
        anomalies.render(api, auto=auto, manual=manual)
    elif page_path == "streaming":
        streaming.render(monitor, refresh_seconds=api.settings.refresh_interval_seconds)

    st.subheader("Состояние источников")
    now = datetime.now(UTC)
    live, ready = st.columns(2)
    with live:
        health_card("FastAPI liveness", monitor.liveness, "Проверка процесса API", now)
    with ready:
        health_card("FastAPI readiness", monitor.readiness, "Проверка базы данных и схемы", now)
    if page_path != "streaming":
        render_sources(monitor, view, now, show_kpis=page_path != "")


def main() -> None:
    st.set_page_config(page_title="Smart Factory", layout="wide", initial_sidebar_state="auto")
    pages = [
        ("Обзор", "overview", "Сводка состояния оборудования."),
        ("Оборудование", "equipment", "Каталог, последние показания и история датчиков."),
        ("Аномалии", "anomalies", "Журнал выходов показаний за рабочие пороги."),
        ("Метрики потока", "streaming", "Состояние Flink и наблюдения записи в PostgreSQL."),
    ]
    page = st.navigation({"Мониторинг": [
        st.Page(partial(page_header, title, description), title=title, url_path=path, default=path == "overview")
        for title, path, description in pages
    ]})
    install_styles()
    product_header()
    page.run()

    try:
        settings = Settings.from_env()
    except ConfigurationError as error:
        logging.getLogger(__name__).error(json.dumps({"event": "invalid_dashboard_setting", "setting": str(error)}))
        st.error("Неверная конфигурация панели. Обратитесь к администратору.")
        return
    with st.sidebar:
        st.markdown("**Управление источниками**")
        auto = st.toggle("Автообновление", value=True, key="auto_refresh")
        st.caption(f"Интервал: {settings.refresh_interval_seconds:g} с" if auto else "Автообновление приостановлено")
        view = st.selectbox("Источник", ("All sources", "Flink", "PostgreSQL"), key="source_view",
                            format_func=lambda value: "Все источники" if value == "All sources" else value)
    if "monitor" not in st.session_state:
        st.session_state.monitor = Monitor()
    render = st.fragment(workspace, run_every=settings.refresh_interval_seconds if auto else None)
    render(st.session_state.monitor, api_client(settings), auto, view, page.url_path)


if __name__ == "__main__":
    main()

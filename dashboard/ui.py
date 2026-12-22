"""Shared formatting and Streamlit presentation components."""

from collections.abc import Sequence
from datetime import UTC, datetime
from html import escape
from typing import Literal

from plotly import graph_objects as go
import streamlit as st
from streamlit.delta_generator import DeltaGenerator

from dashboard.api_client import ApiError, ErrorKind
from dashboard.state import DisplayState

BACKGROUND = "#0B1120"
CARD = "#111827"
BORDER = "#1E293B"
PRIMARY = "#38BDF8"
SECONDARY = "#818CF8"
TEXT = "#F1F5F9"
MUTED = "#94A3B8"
NORMAL = "#22C55E"
WARNING = "#F59E0B"
ERROR = "#EF4444"
INACTIVE = "#64748B"

STATE_COLORS = {
    DisplayState.LOADING: PRIMARY,
    DisplayState.EMPTY: INACTIVE,
    DisplayState.AVAILABLE: NORMAL,
    DisplayState.STALE: WARNING,
    DisplayState.UNAVAILABLE: INACTIVE,
    DisplayState.ERROR: ERROR,
}
STATE_LABELS = {
    DisplayState.LOADING: "Загрузка",
    DisplayState.EMPTY: "Нет данных",
    DisplayState.AVAILABLE: "Доступно",
    DisplayState.STALE: "Устарело",
    DisplayState.UNAVAILABLE: "Недоступно",
    DisplayState.ERROR: "Ошибка",
}
PIPELINE_LABELS = {
    "running": "Работает", "recovering": "Восстанавливается",
    "stopped": "Остановлен", "unknown": "Неизвестно",
}
JOB_LABELS = {
    "RUNNING": "Выполняется", "CREATED": "Создано", "INITIALIZING": "Инициализация",
    "RESTARTING": "Перезапуск", "RECONCILING": "Восстановление",
    "FAILING": "Сбой", "FAILED": "Ошибка", "CANCELLING": "Отмена",
    "CANCELED": "Отменено", "FINISHED": "Завершено", "SUSPENDED": "Приостановлено",
}
KPI_LABELS = {
    "Known Equipment": "Устройств в каталоге",
    "Active Equipment": "Активных устройств",
    "Finalized Events": "Событий в закрытых окнах",
    "Anomaly Records": "Аномалий",
    "Affected Devices": "Устройств с аномалиями",
    "Above Threshold": "Выше порога",
    "Below Threshold": "Ниже порога",
    "Pipeline Status": "Состояние потока",
    "Accepted Events/sec": "Принято событий/с",
    "Accepted rate": "Скорость приёма",
    "Kafka Pending Records": "Непрочитано из Kafka",
    "Flink Job Status": "Состояние задания Flink",
    "Received Total": "Получено",
    "Accepted Total": "Принято",
    "Invalid Total": "Некорректных",
    "Duplicate Total": "Дубликатов",
    "Too Late Total": "Поздних",
    "Parallelism": "Параллелизм",
    "Task Managers": "Менеджеров задач",
    "Total Slots": "Всего слотов",
    "Available Slots": "Свободных слотов",
    "Used Slots": "Занятых слотов",
    "Failed Checkpoints Total": "Сбоев контрольных точек",
    "Latest-write latency P50": "Задержка записи P50",
    "Latest-write latency P95": "Задержка записи P95",
    "Latency Sample Size": "Размер выборки задержки",
    "Latency Sample Window": "Интервал выборки задержки",
}
SOURCE_LABELS = {
    "FastAPI liveness": "Доступность FastAPI",
    "FastAPI readiness": "Готовность FastAPI",
    "Flink source": "Источник Flink",
    "PostgreSQL source": "Источник PostgreSQL",
}
UNIT_LABELS = {"events/s": "событ/с", "ms": "мс", "s": "с", "kW": "кВт", "bar": "бар", "mm/s": "мм/с"}

PLOTLY_CONFIG = {
    "locale": "ru",
    "locales": {
        "ru": {
            "dictionary": {
                "Download plot as a PNG": "Скачать график (PNG)",
                "Zoom": "Масштабирование", "Pan": "Перемещение",
                "Zoom in": "Приблизить", "Zoom out": "Отдалить",
                "Autoscale": "Автомасштаб", "Reset axes": "Сбросить оси",
                "Box Select": "Выделить область", "Lasso Select": "Выделить произвольно",
                "Toggle Spike Lines": "Линии указателя",
                "Show closest data on hover": "Ближайшая точка",
                "Compare data on hover": "Сравнение значений",
            },
            "format": {
                "days": ["воскресенье", "понедельник", "вторник", "среда", "четверг", "пятница", "суббота"],
                "shortDays": ["вс", "пн", "вт", "ср", "чт", "пт", "сб"],
                "months": ["январь", "февраль", "март", "апрель", "май", "июнь",
                           "июль", "август", "сентябрь", "октябрь", "ноябрь", "декабрь"],
                "shortMonths": ["янв", "фев", "мар", "апр", "май", "июн",
                                "июл", "авг", "сен", "окт", "ноя", "дек"],
                "date": "%d.%m.%Y",
            },
        },
    },
}

ERROR_MESSAGES: dict[ErrorKind, str] = {
    "connection": "Нет связи с API.",
    "timeout": "Превышено время ожидания ответа API.",
    "transport": "Соединение с API прервано.",
    "invalid_json": "Не удалось прочитать ответ API.",
    "invalid_schema": "Ответ не соответствует контракту API.",
    "not_found": "Запрошенные данные не найдены.",
    "invalid_request": "Проверьте выбранные фильтры и повторите запрос.",
    "unavailable": "Сервис API временно недоступен.",
    "http": "Не удалось выполнить запрос API.",
    "pagination": "Не удалось загрузить продолжение результатов.",
}


def install_styles() -> None:
    st.html(f"""
        <style>
        [class*="st-key-source-card-"], .st-key-section-preview, [class*="st-key-kpi-"] {{
            background-color: {CARD}; border-radius: .5rem;
        }}
        [data-testid="stMainBlockContainer"] {{ padding-top: 4.25rem; }}
        [class*="st-key-kpi-"] [data-testid="stMetricLabel"] p,
        [class*="st-key-kpi-"] [data-testid="stMetricValue"],
        [class*="st-key-kpi-"] [data-testid="stMetricValue"] p {{
            white-space: normal; overflow-wrap: anywhere;
        }}
        [class*="st-key-kpi-"] [data-testid="stMetricValue"] {{ font-size: clamp(1.4rem, 3.4vw, 2rem); }}
        :is([class*="st-key-metrics-"], [class*="st-key-split-"]) {{ container-type: inline-size; }}
        @container (max-width: 720px) {{
            [class*="st-key-metrics-"] > div > [data-testid="stHorizontalBlock"] {{
                display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: .75rem;
            }}
            [class*="st-key-metrics-"] > div > [data-testid="stHorizontalBlock"] > div {{ width: 100%; }}
        }}
        @container (max-width: 580px) {{
            [class*="st-key-split-"] > div > [data-testid="stHorizontalBlock"] {{ flex-direction: column; }}
            [class*="st-key-split-"] > div > [data-testid="stHorizontalBlock"] > div {{ width: 100%; }}
        }}
        @container (max-width: 300px) {{
            [class*="st-key-metrics-"] > div > [data-testid="stHorizontalBlock"] {{ grid-template-columns: 1fr; }}
        }}
        [class*="st-key-scroll-table-"] [data-testid="stTable"] {{ overflow-x: auto; }}
        .st-key-scroll-table-latest table {{ min-width: 32rem; }}
        .st-key-scroll-table-journal table {{ min-width: 56rem; }}
        .dashboard-brand {{ border-bottom: 1px solid {BORDER}; padding-bottom: .85rem; }}
        .card-heading {{ display: flex; flex-wrap: wrap; align-items: center;
                         justify-content: space-between; gap: .35rem .75rem; }}
        .card-note {{ color: {MUTED}; font-size: .875rem; margin-top: .3rem; }}
        .source-state {{ display: inline-flex; align-items: center; gap: .4rem;
                         color: {TEXT}; font-size: .875rem; font-weight: 600; }}
        .source-dot {{ border-radius: 50%; width: .45rem; height: .45rem; }}
        </style>
    """)


def product_header() -> None:
    st.html(
        '<div class="dashboard-brand"><strong>Smart Factory</strong>'
        '<div class="card-note">Мониторинг промышленной IoT-телеметрии</div></div>',
    )


def format_utc(value: datetime | None) -> str:
    if value is None:
        return "—"
    if value.utcoffset() is None:
        raise ValueError("Display timestamps require a timezone.")
    return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def format_number(value: int | float | None, unit: str = "", *, decimals: int = 2) -> str:
    if value is None:
        return "—"
    formatted = f"{value:,}" if isinstance(value, int) else f"{value:,.{decimals}f}"
    unit = UNIT_LABELS.get(unit, unit)
    separator = "" if unit == "%" or not unit else " "
    return f"{formatted}{separator}{unit}"


def page_header(title: str, description: str) -> None:
    st.title(title)
    st.caption(description)


def split_columns(
    key: str, spec: int | Sequence[float], *, gap: Literal["small", "medium"] = "small",
) -> list[DeltaGenerator]:
    return st.container(key=f"split-{key}").columns(spec, gap=gap)


def metric_row(key: str, fields: Sequence[tuple[str, int | float | str | None, str]]) -> None:
    columns = st.container(key=f"metrics-{key}").columns(len(fields))
    for column, (label, value, unit) in zip(columns, fields, strict=True):
        with column:
            kpi(label, value, unit)


def kpi(label: str, value: int | float | str | None, unit: str = "") -> None:
    key = f"kpi-{label.lower().replace(' ', '-')}"
    with st.container(border=True, key=key):
        st.metric(KPI_LABELS[label], value if isinstance(value, str) else format_number(value, unit))


def state_badge(state: DisplayState) -> str:
    return (
        '<span class="source-state">'
        f'<span class="source-dot" aria-hidden="true" style="background:{STATE_COLORS[state]}"></span>'
        f'{escape(STATE_LABELS[state])}</span>'
    )


def source_card(
    title: str, state: DisplayState, detail: str, observed: datetime | None = None, request_id: str | None = None,
) -> None:
    request = f'<div class="card-note">ID запроса · {escape(request_id)}</div>' if request_id else ""
    with st.container(border=True, key=f"source-card-{title.lower().replace(' ', '-')}"):
        st.html(
            f'<div class="card-heading"><strong>{escape(SOURCE_LABELS.get(title, title))}</strong>{state_badge(state)}</div>'
            f'<div class="card-note">{escape(detail)}</div>'
            f'<div class="card-note">Время наблюдения · {format_utc(observed)}</div>{request}',
        )


def empty_state(title: str, description: str, *, key: str = "section-preview") -> None:
    with st.container(border=True, key=key):
        st.html(
            f'<div class="card-heading"><strong>{escape(title)}</strong>{state_badge(DisplayState.EMPTY)}</div>'
            f'<div class="card-note">{escape(description)}</div>',
        )


def api_error(error: ApiError) -> None:
    message = ERROR_MESSAGES[error.kind]
    if error.request_id:
        message += f" ID запроса: {error.request_id}."
    st.error(message)


def style_chart(figure: go.Figure) -> go.Figure:
    figure.update_layout(
        template="plotly_dark",
        paper_bgcolor=CARD,
        plot_bgcolor=CARD,
        colorway=[PRIMARY, SECONDARY, NORMAL, WARNING, ERROR],
        font={"family": "system-ui, sans-serif", "color": TEXT},
        hoverlabel={"bgcolor": BACKGROUND, "bordercolor": BORDER, "font_color": TEXT},
        margin={"l": 40, "r": 16, "t": 24, "b": 44},
    )
    figure.update_xaxes(gridcolor=BORDER, linecolor=BORDER, tickfont_color=MUTED, zerolinecolor=BORDER, automargin=True)
    figure.update_yaxes(gridcolor=BORDER, linecolor=BORDER, tickfont_color=MUTED, zerolinecolor=BORDER, automargin=True)
    return figure


def plotly_chart(figure: go.Figure, *, key: str) -> None:
    st.plotly_chart(figure, theme=None, key=key, config=PLOTLY_CONFIG)

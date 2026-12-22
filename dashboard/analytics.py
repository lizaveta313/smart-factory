"""Shared equipment presentation and bounded window figures."""

from collections import Counter
from collections.abc import Sequence
from datetime import datetime, timedelta
from functools import cache

from plotly import graph_objects as go

from backend.models import Aggregate, DeviceType, Equipment, Sensor, Status, WindowKind, utc_ms
from dashboard.ui import INACTIVE, MUTED, NORMAL, PRIMARY, SECONDARY, TEXT, WARNING, format_utc, style_chart
from producer.catalog import Device, Profile, Sensor as ProfileSensor, load_profiles

DEVICE_TYPE_LABELS = {
    DeviceType.ELECTRIC_MOTOR: "Электродвигатель",
    DeviceType.HYDRAULIC_PUMP: "Гидравлический насос",
    DeviceType.COMPRESSOR: "Компрессор",
    DeviceType.CONVEYOR: "Конвейер",
    DeviceType.INDUSTRIAL_COOLING_SYSTEM: "Система охлаждения",
}
STATUS_LABELS = {
    Status.NORMAL: "Норма", Status.WARNING: "Предупреждение", Status.INACTIVE: "Неактивно", Status.NO_DATA: "Нет данных",
}
STATUS_COLORS = {Status.NORMAL: NORMAL, Status.WARNING: WARNING, Status.INACTIVE: SECONDARY, Status.NO_DATA: INACTIVE}
SENSORS = {
    Sensor.TEMPERATURE: ("Температура", "°C"),
    Sensor.VIBRATION: ("Вибрация", "мм/с"),
    Sensor.PRESSURE: ("Давление", "бар"),
    Sensor.HUMIDITY: ("Влажность", "%"),
    Sensor.POWER: ("Мощность", "кВт"),
}
WINDOW_LABELS = {
    WindowKind.TUMBLING: "Неперекрывающиеся окна · 10 с",
    WindowKind.SLIDING: "Скользящие окна · 60 с, шаг 10 с",
}
WINDOW_STEP = timedelta(seconds=10)


@cache
def profiles() -> dict[DeviceType, Profile]:
    return {DeviceType(profile.device_type): profile for profile in load_profiles()}


def device_name(device: Equipment | Device) -> str:
    kind = DeviceType(device.device_type)
    profile_name = profiles()[kind].display_name
    prefix = f"{profile_name} "
    if device.display_name.startswith(prefix):
        return f"{DEVICE_TYPE_LABELS[kind]} {device.display_name.removeprefix(prefix)}"
    return device.display_name


def device_matches(device: Equipment, device_type: DeviceType | None, status: Status | None) -> bool:
    return (device_type is None or device.device_type == device_type) and (status is None or device.status == status)


def threshold_state(value: float | None, sensor: ProfileSensor) -> str:
    if value is None:
        return "—"
    if value < sensor.minimum:
        return "Ниже диапазона"
    if value > sensor.maximum:
        return "Выше диапазона"
    return "В диапазоне"


def status_counts(items: Sequence[Equipment]) -> dict[Status, int]:
    counts = Counter(item.status for item in items)
    return {status: counts[status] for status in STATUS_LABELS}


def status_chart(items: Sequence[Equipment]) -> go.Figure:
    counts = status_counts(items)
    return style_chart(go.Figure(go.Pie(
        labels=list(STATUS_LABELS.values()), values=list(counts.values()), hole=0.66,
        marker={"colors": list(STATUS_COLORS.values())}, sort=False, textinfo="none",
        hovertemplate="%{label}: %{value} устройств (%{percent})<extra></extra>",
    ))).update_layout(height=280, margin={"l": 8, "r": 8, "t": 12, "b": 12},
                      legend={"orientation": "h", "x": 0.5, "xanchor": "center", "y": -0.02})


def event_totals(windows: Sequence[Aggregate]) -> dict[datetime, int]:
    totals: Counter[datetime] = Counter()
    for window in windows:
        if window.window_kind == WindowKind.TUMBLING:
            totals[window.window_end] += window.event_count
    return dict(sorted(totals.items()))


def events_chart(windows: Sequence[Aggregate], *, revision: str) -> go.Figure:
    totals = event_totals(windows)
    return style_chart(go.Figure(go.Bar(
        x=[utc_ms(end) for end in totals], y=list(totals.values()), width=8000, marker_color=PRIMARY,
        customdata=[format_utc(end) for end in totals],
        hovertemplate="Конец окна %{customdata}<br>Завершённые события: %{y:,}<extra></extra>",
    ))).update_layout(height=320, xaxis={"type": "date", "title": "Конец окна (UTC)"},
                      yaxis={"title": "События", "rangemode": "tozero"}, uirevision=revision)


def readings_chart(
    windows: Sequence[Aggregate], sensor: Sensor, reference: ProfileSensor, version: int, *, revision: str,
) -> go.Figure:
    name, unit = SENSORS[sensor]
    x: list[str] = []
    data: list[tuple[str, str, float, float, float, int] | None] = []
    previous: datetime | None = None
    for window in sorted(windows, key=lambda row: row.window_end):
        if sensor not in window.stats:
            continue
        if previous is not None and window.window_end - previous > WINDOW_STEP:
            x.append(utc_ms(previous + WINDOW_STEP))
            data.append(None)
        x.append(utc_ms(window.window_end))
        stats = window.stats[sensor]
        data.append((format_utc(window.window_start), format_utc(window.window_end), stats.avg,
                     stats.min, stats.max, window.event_count))
        previous = window.window_end
    figure = go.Figure()
    for label, index, color in (("Среднее", 2, PRIMARY), ("Минимум", 3, SECONDARY), ("Максимум", 4, MUTED)):
        figure.add_scatter(
            x=x, y=[row[index] if row is not None else None for row in data], customdata=data,
            name=label, mode="lines+markers", connectgaps=False,
            line={"color": color, "width": 3 if label == "Среднее" else 1.5},
            marker={"size": 5, "color": color},
            hovertemplate="Окно %{customdata[0]} → %{customdata[1]}"
                          f"<br>Среднее %{{customdata[2]:.3f}} {unit}<br>Минимум %{{customdata[3]:.3f}} {unit}"
                          f"<br>Максимум %{{customdata[4]:.3f}} {unit}<br>События %{{customdata[5]:,}}<extra></extra>",
        )
    for label, value in (("Нижняя", reference.minimum), ("Верхняя", reference.maximum)):
        figure.add_hline(y=value, line_dash="dot", line_color=WARNING,
                         annotation_text=f"{label} граница · v{version}", annotation_font_color=TEXT)
    return style_chart(figure).update_layout(
        height=410, xaxis={"type": "date", "title": "Конец окна (UTC)"},
        yaxis={"title": f"{name} ({unit})"}, uirevision=revision,
        legend={"orientation": "h", "y": 1.13},
    )

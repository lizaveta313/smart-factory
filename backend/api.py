"""Public HTTP routes and mapping from storage rows to response models."""

from datetime import datetime
import logging
from typing import Annotated, Any

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from backend.collector import Collector
from backend.diagnostics import ApiError, log
from backend.models import (
    UNITS, Aggregate, Anomaly, DeviceId, Equipment, ErrorResponse, Latest, Liveness, Overview, Page,
    Readiness, StreamingMetrics,
)
from backend.pagination import (
    AggregateQuery, AggregateToken, AnomalyQuery, AnomalyToken, EquipmentQuery, EquipmentToken,
    IntervalQuery, encode, match, time_range,
)
from backend.repository import Repository

ERRORS = {
    422: {"model": ErrorResponse, "description": "Некорректный параметр, интервал или курсор"},
    500: {"model": ErrorResponse, "description": "Внутренняя ошибка или дата вне диапазона REST"},
    503: {"model": ErrorResponse, "description": "PostgreSQL временно недоступен или схема не готова"},
}
health = APIRouter(tags=["Состояние API"])
api = APIRouter(prefix="/api/v1")


def repository(request: Request) -> Repository:
    return request.app.state.repository


def collector(request: Request) -> Collector:
    return request.app.state.collector


def ensure_timestamps(row: dict[str, Any], *fields: str) -> None:
    for field in fields:
        if row[field] is None:
            log("postgres_timestamp_out_of_range", logging.ERROR, field=field)
            raise ApiError(500, "timestamp_out_of_range", "Дата сохранённой записи вне диапазона REST API")


def equipment_model(row: dict[str, Any], now: datetime) -> Equipment:
    latest = None
    if row["event_id"] is not None:
        ensure_timestamps(row, "event_time", "published_at", "first_persisted_at")
        latest = Latest.model_validate(row)
    return Equipment.model_validate({**row, "latest": latest, "as_of": now})


@health.get("/health/live", summary="Проверка процесса API",
            responses={200: {"content": {"application/json": {"example": {"status": "ok"}}}}})
async def live() -> Liveness:
    return Liveness(status="ok")


@health.get("/health/ready", summary="Проверка PostgreSQL и схемы", response_model=Readiness,
            responses={503: {"model": Readiness, "description": "PostgreSQL или схема недоступны"}})
async def ready(request: Request) -> Readiness | JSONResponse:
    try:
        database = await repository(request).readiness()
    except ApiError as error:
        if error.status != 503:
            raise
        database = "unavailable"
    if database == "ok":
        return Readiness(status="ok", database="ok")
    return JSONResponse(Readiness(status="unavailable", database=database).model_dump(), status_code=503)


@api.get("/overview", summary="Сводка по оборудованию и событиям", tags=["Сводка"], responses=ERRORS)
async def overview(request: Request, query: Annotated[IntervalQuery, Query()]) -> Overview:
    metrics = collector(request)
    now = metrics.clock()
    start, end = time_range(query, now, 7)
    row = await repository(request).overview(now, query, start, end)
    return Overview(**row, as_of=now, from_=start, to=end, pipeline_status=metrics.pipeline())


@api.get("/equipment", summary="Каталог оборудования", tags=["Оборудование"], responses=ERRORS)
async def equipment(request: Request, query: Annotated[EquipmentQuery, Query()]) -> Page[Equipment]:
    filters = {"device_type": query.device_type, "status": query.status}
    token = match(query.cursor, "equipment", filters) if query.cursor is not None else None
    assert token is None or isinstance(token, EquipmentToken)
    now = token.as_of if token else collector(request).clock()
    rows = await repository(request).equipment(now, query, token.position if token else None)
    items = [equipment_model(row, now) for row in rows[:query.limit]]
    next_cursor = None
    if len(rows) > query.limit:
        next_cursor = encode(EquipmentToken(filters=filters, as_of=now, position=items[-1].device_id))
    return Page[Equipment](items=items, next_cursor=next_cursor)


@api.get("/equipment/{device_id}", summary="Последнее состояние устройства", tags=["Оборудование"],
         responses={**ERRORS, 404: {"model": ErrorResponse, "description": "Устройство отсутствует в каталоге"}})
async def equipment_detail(request: Request, device_id: DeviceId) -> Equipment:
    now = collector(request).clock()
    rows = await repository(request).equipment(now, EquipmentQuery(limit=1), device_id=device_id)
    if not rows:
        raise ApiError(404, "device_not_found", "Устройство отсутствует в каталоге")
    return equipment_model(rows[0], now)


@api.get("/aggregates", summary="Финализированные окна", tags=["История"], responses=ERRORS)
async def aggregates(request: Request, query: Annotated[AggregateQuery, Query()]) -> Page[Aggregate]:
    filters = {"device_id": query.device_id, "device_type": query.device_type, "window_kind": query.window_kind,
               "sensor": query.sensor}
    token = match(query.cursor, "aggregates", filters) if query.cursor is not None else None
    assert token is None or isinstance(token, AggregateToken)
    start, end = time_range(query, collector(request).clock(), 7, token)
    rows = await repository(request).aggregates(query, start, end, token.position if token else None)
    items = []
    for row in rows[:query.limit]:
        ensure_timestamps(row, "window_start", "window_end")
        items.append(Aggregate.model_validate(row))
    next_cursor = None
    if len(rows) > query.limit:
        last = items[-1]
        next_cursor = encode(AggregateToken(filters=filters, start=start, end=end,
                                            position=(last.window_end, last.device_id)))
    return Page[Aggregate](items=items, next_cursor=next_cursor)


@api.get("/anomalies", summary="Аномалии по датчикам", tags=["История"], responses=ERRORS)
async def anomalies(request: Request, query: Annotated[AnomalyQuery, Query()]) -> Page[Anomaly]:
    filters = {"device_id": query.device_id, "device_type": query.device_type, "sensor": query.sensor,
               "direction": query.direction}
    token = match(query.cursor, "anomalies", filters) if query.cursor is not None else None
    assert token is None or isinstance(token, AnomalyToken)
    start, end = time_range(query, collector(request).clock(), 30, token)
    rows = await repository(request).anomalies(query, start, end, token)
    items = []
    for row in rows[:query.limit]:
        ensure_timestamps(row, "event_time", "detected_at")
        items.append(Anomaly.model_validate({**row, "unit": UNITS[row["sensor"]]}))
    next_cursor = None
    if len(rows) > query.limit:
        last = items[-1]
        next_cursor = encode(AnomalyToken(filters=filters, start=start, end=end,
                                          position=(last.event_time, last.device_id, last.event_id, last.sensor)))
    return Page[Anomaly](items=items, next_cursor=next_cursor)


@api.get("/streaming/metrics", summary="Снимки Flink и PostgreSQL", tags=["Метрики"],
         responses={500: ERRORS[500]})
async def streaming_metrics(request: Request) -> StreamingMetrics:
    return collector(request).snapshot()

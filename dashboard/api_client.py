"""Typed HTTP client for the Smart Factory REST v1 API."""

from dataclasses import dataclass
from datetime import UTC, datetime
import json
import logging
import re
from typing import Generic, Literal, Protocol, TypeVar

import httpx
from pydantic import BaseModel, Field, ValidationError

from backend.models import (
    DEVICE_ID_PATTERN, Aggregate, Anomaly, DeviceType, Direction, Equipment, Liveness, Overview as OverviewModel,
    Page, Readiness, Sensor, Status, StreamingMetrics, Timestamp, WindowKind,
)
from dashboard.config import API_MAX_PAGE_SIZE, Settings

logger = logging.getLogger(__name__)
Model = TypeVar("Model", bound=BaseModel)
Item = TypeVar("Item")
Params = dict[str, str | int]
ErrorKind = Literal[
    "connection", "timeout", "transport", "invalid_json", "invalid_schema", "not_found",
    "invalid_request", "unavailable", "http", "pagination",
]


class Overview(OverviewModel):
    # The server model uses a serialization-only alias.
    from_: Timestamp = Field(alias="from")


class ApiError(Exception):
    def __init__(
        self, kind: ErrorKind, *, status_code: int | None = None, request_id: str | None = None,
    ) -> None:
        super().__init__(kind)
        self.kind = kind
        self.status_code = status_code
        self.request_id = request_id


@dataclass(frozen=True)
class ApiResponse(Generic[Model]):
    data: Model
    status_code: int = 200
    request_id: str | None = None


class FetchPage(Protocol[Item]):
    def __call__(self, *, limit: int, cursor: str | None) -> ApiResponse[Page[Item]]: ...


def query_time(value: datetime) -> str:
    if value.utcoffset() is None:
        raise ValueError("Query timestamps require a timezone.")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def query(**values: str | int | datetime | None) -> Params:
    return {"from" if key == "from_" else key: query_time(value) if isinstance(value, datetime) else value
            for key, value in values.items() if value is not None}


class ApiClient:
    def __init__(self, settings: Settings, *, transport: httpx.BaseTransport | None = None) -> None:
        self.settings = settings
        self._http = httpx.Client(
            base_url=settings.api_base_url,
            timeout=httpx.Timeout(settings.api_timeout_seconds, connect=min(2.0, settings.api_timeout_seconds)),
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
            headers={"Accept": "application/json"},
            transport=transport,
            trust_env=False,
        )

    def close(self) -> None:
        self._http.close()

    def _get(
        self, path: str, model: type[Model], params: Params | None = None, *, route: str | None = None,
    ) -> ApiResponse[Model]:
        request_id = None
        status = None

        def failure(kind: ErrorKind) -> ApiError:
            logger.warning(json.dumps({
                "event": "dashboard_api_failure", "route": route or path, "kind": kind,
                "status_code": status, "request_id": request_id,
            }))
            return ApiError(kind, status_code=status, request_id=request_id)

        try:
            response = self._http.get(path, params=params)
        except httpx.TimeoutException:
            raise failure("timeout") from None
        except httpx.ConnectError:
            raise failure("connection") from None
        except httpx.RequestError:
            raise failure("transport") from None

        status = response.status_code
        header = response.headers.get("X-Request-ID")
        if header and re.fullmatch(r"[A-Za-z0-9._-]{1,128}", header):
            request_id = header

        if status != 200 and (model is not Readiness or status != 503):
            kinds: dict[int, ErrorKind] = {404: "not_found", 422: "invalid_request", 503: "unavailable"}
            raise failure(kinds.get(status, "http"))

        try:
            data = model.model_validate_json(response.content, strict=True)
        except ValidationError as error:
            if any(issue["type"] == "json_invalid" for issue in error.errors(include_input=False)):
                raise failure("invalid_json") from None
            raise failure("invalid_schema") from None

        if isinstance(data, Readiness):
            expected_ready = status == 200
            if (data.status == "ok") != expected_ready or (data.database == "ok") != expected_ready:
                raise failure("invalid_schema")
        if isinstance(data, StreamingMetrics) and data.model_fields_set != type(data).model_fields.keys():
            raise failure("invalid_schema")
        return ApiResponse(data, status, request_id)

    def liveness(self) -> ApiResponse[Liveness]:
        return self._get("/health/live", Liveness)

    def readiness(self) -> ApiResponse[Readiness]:
        return self._get("/health/ready", Readiness)

    def overview(
        self, *, from_: datetime | None = None, to: datetime | None = None, device_id: str | None = None,
        device_type: DeviceType | None = None,
    ) -> ApiResponse[Overview]:
        params = query(from_=from_, to=to, device_id=device_id, device_type=device_type)
        return self._get("/api/v1/overview", Overview, params)

    def equipment(
        self, *, device_type: DeviceType | None = None, status: Status | None = None,
        limit: int = 100, cursor: str | None = None,
    ) -> ApiResponse[Page[Equipment]]:
        return self._page("/api/v1/equipment", Page[Equipment], limit, cursor,
                          query(device_type=device_type, status=status))

    def equipment_detail(self, device_id: str) -> ApiResponse[Equipment]:
        if not re.fullmatch(DEVICE_ID_PATTERN, device_id):
            raise ApiError("invalid_request")
        return self._get(f"/api/v1/equipment/{device_id}", Equipment, route="/api/v1/equipment/{device_id}")

    def aggregates(
        self, *, device_id: str | None = None, device_type: DeviceType | None = None,
        window_kind: WindowKind = WindowKind.TUMBLING, sensor: Sensor | None = None,
        from_: datetime | None = None, to: datetime | None = None, limit: int = 100, cursor: str | None = None,
    ) -> ApiResponse[Page[Aggregate]]:
        return self._page("/api/v1/aggregates", Page[Aggregate], limit, cursor,
                          query(device_id=device_id, device_type=device_type, window_kind=window_kind,
                                sensor=sensor, from_=from_, to=to))

    def anomalies(
        self, *, device_id: str | None = None, device_type: DeviceType | None = None, sensor: Sensor | None = None,
        direction: Direction | None = None, from_: datetime | None = None, to: datetime | None = None,
        limit: int = 100, cursor: str | None = None,
    ) -> ApiResponse[Page[Anomaly]]:
        return self._page("/api/v1/anomalies", Page[Anomaly], limit, cursor,
                          query(device_id=device_id, device_type=device_type, sensor=sensor, direction=direction,
                                from_=from_, to=to))

    def streaming_metrics(self) -> ApiResponse[StreamingMetrics]:
        return self._get("/api/v1/streaming/metrics", StreamingMetrics)

    def _page(
        self, path: str, model: type[Page[Item]], limit: int, cursor: str | None, params: Params,
    ) -> ApiResponse[Page[Item]]:
        if not 1 <= limit <= API_MAX_PAGE_SIZE:
            raise ApiError("invalid_request")
        limit = min(limit, self.settings.max_rows)
        response = self._get(path, model, params | query(limit=limit, cursor=cursor))
        next_cursor = response.data.next_cursor
        if len(response.data.items) > limit or (
            next_cursor is not None and (next_cursor in {"", cursor} or not response.data.items)
        ):
            raise ApiError("pagination", status_code=response.status_code, request_id=response.request_id)
        return response

    def collect_pages(
        self, fetch: FetchPage[Item], *, limit: int = 100, cursor: str | None = None,
    ) -> Page[Item]:
        """Collect one bounded batch from a page method with its filters already bound."""
        if not 1 <= limit <= API_MAX_PAGE_SIZE:
            raise ApiError("invalid_request")
        items: list[Item] = []
        seen = {cursor} if cursor is not None else set()
        for _ in range(self.settings.max_pages):
            remaining = self.settings.max_rows - len(items)
            response = fetch(limit=min(limit, remaining), cursor=cursor)
            items.extend(response.data.items)
            cursor = response.data.next_cursor
            if cursor is None:
                break
            if cursor in seen:
                raise ApiError("pagination", status_code=response.status_code, request_id=response.request_id)
            seen.add(cursor)
            if len(items) == self.settings.max_rows:
                break
        return Page(items=items, next_cursor=cursor)

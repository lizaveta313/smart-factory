"""Validated keyset tokens and UTC interval resolution."""

import base64
import binascii
from datetime import UTC, datetime, timedelta
import re
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, BeforeValidator, ConfigDict, Field, StrictInt, TypeAdapter

from backend.diagnostics import invalid
from backend.models import DeviceId, DeviceType, Direction, Sensor, Status, WindowKind

MAX_CURSOR = 2048
INTERVAL = timedelta(hours=1)
ISO_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})")


def parse_time(value: object) -> datetime:
    if isinstance(value, datetime) and value.utcoffset() is not None:
        return value.astimezone(UTC)
    if isinstance(value, str) and ISO_TIME.fullmatch(value):
        if value[-1] == "Z" or (int(value[-5:-3]) < 24 and int(value[-2:]) < 60):
            try:
                return datetime.fromisoformat(value).astimezone(UTC)
            except (ValueError, OverflowError):
                pass
    raise ValueError("Укажите дату ISO 8601 с часовым поясом Z или ±HH:MM")


InputTime = Annotated[AwareDatetime, BeforeValidator(parse_time)]


class Scope(BaseModel):
    model_config = ConfigDict(extra="forbid")
    device_id: DeviceId | None = Field(default=None, description="Идентификатор устройства")
    device_type: DeviceType | None = Field(default=None, description="Тип оборудования")


class IntervalQuery(Scope):
    from_: InputTime | None = Field(default=None, alias="from", description="Начало интервала включительно")
    to: InputTime | None = Field(default=None, description="Конец интервала исключительно")


class PageQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit: int = Field(default=100, ge=1, le=500, description="Максимальное число объектов на странице")
    cursor: str | None = Field(default=None, max_length=MAX_CURSOR, description="Курсор из предыдущей страницы")


class EquipmentQuery(PageQuery):
    device_type: DeviceType | None = Field(default=None, description="Тип оборудования")
    status: Status | None = Field(default=None, description="Статус на момент as_of")


class AggregateQuery(IntervalQuery, PageQuery):
    window_kind: WindowKind = Field(default=WindowKind.TUMBLING, description="Вид окна")
    sensor: Sensor | None = Field(default=None, description="Датчик, который должен присутствовать в stats")


class AnomalyQuery(IntervalQuery, PageQuery):
    sensor: Sensor | None = Field(default=None, description="Датчик")
    direction: Direction | None = Field(default=None, description="Направление выхода за рабочую границу")


class Token(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    version: Annotated[StrictInt, Field(ge=1, le=1)] = 1
    filters: dict[str, str | None]


class EquipmentToken(Token):
    endpoint: Literal["equipment"] = "equipment"
    as_of: InputTime
    position: DeviceId


class HistoryToken(Token):
    start: InputTime
    end: InputTime


class AggregateToken(HistoryToken):
    endpoint: Literal["aggregates"] = "aggregates"
    position: tuple[InputTime, DeviceId]


class AnomalyToken(HistoryToken):
    endpoint: Literal["anomalies"] = "anomalies"
    position: tuple[InputTime, DeviceId, UUID, Sensor]


TOKENS = TypeAdapter(Annotated[EquipmentToken | AggregateToken | AnomalyToken, Field(discriminator="endpoint")])


def encode(token: Token) -> str:
    return base64.urlsafe_b64encode(token.model_dump_json().encode()).decode().rstrip("=")


def decode(raw: str) -> EquipmentToken | AggregateToken | AnomalyToken:
    try:
        if len(raw) > MAX_CURSOR or not re.fullmatch(r"[A-Za-z0-9_-]+", raw):
            raise ValueError
        data = base64.b64decode(raw + "=" * (-len(raw) % 4), altchars=b"-_", validate=True)
        if base64.urlsafe_b64encode(data).decode().rstrip("=") != raw:
            raise ValueError
        token = TOKENS.validate_json(data)
        # A missing version is invalid even though newly constructed tokens have a default.
        if "version" not in token.model_fields_set:
            raise ValueError
        return token
    except (ValueError, binascii.Error):
        raise invalid("cursor", "Некорректный формат или версия курсора") from None


def match(raw: str, endpoint: str, filters: dict[str, str | None]) -> EquipmentToken | AggregateToken | AnomalyToken:
    token = decode(raw)
    if token.endpoint != endpoint or token.filters != filters:
        raise invalid("cursor", "Курсор не соответствует запросу")
    return token


def time_range(query: IntervalQuery, now: datetime, days: int, token: AggregateToken | AnomalyToken | None = None) -> tuple[datetime, datetime]:
    if token is not None:
        start, end = token.start, token.end
        if (query.from_ is not None and query.from_ != start) or (query.to is not None and query.to != end):
            raise invalid("cursor", "Границы запроса отличаются от границ курсора")
    else:
        end = query.to or now
        try:
            start = query.from_ or end - INTERVAL
        except OverflowError:
            raise invalid("from", "Начало интервала выходит за поддерживаемый диапазон") from None
    if not timedelta(0) < end - start <= timedelta(days=days):
        raise invalid("cursor" if token else "from", f"Требуется from < to и диапазон не более {days} суток")
    if token is not None and not start <= token.position[0] < end:
        raise invalid("cursor", "Позиция курсора находится вне интервала")
    return start, end

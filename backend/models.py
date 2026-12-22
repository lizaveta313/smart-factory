"""Public HTTP models and shared query types."""

from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Generic, Literal, TypeVar
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, FiniteFloat, PlainSerializer, StringConstraints, WithJsonSchema

DEVICE_ID_PATTERN = r"^[a-z][a-z0-9-]{0,62}$"
DeviceId = Annotated[str, StringConstraints(pattern=DEVICE_ID_PATTERN)]


def utc_ms(timestamp: datetime) -> str:
    return timestamp.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


Timestamp = Annotated[
    AwareDatetime,
    PlainSerializer(utc_ms, return_type=str, when_used="json"),
    WithJsonSchema({"type": "string", "format": "date-time",
                    "examples": ["2026-12-09T09:00:00.000Z"]}, mode="serialization"),
]
PipelineStatus = Literal["running", "recovering", "stopped", "unknown"]
SourceStatus = Literal["ok", "stale", "unavailable"]


class DeviceType(StrEnum):
    ELECTRIC_MOTOR = "electric_motor"
    HYDRAULIC_PUMP = "hydraulic_pump"
    COMPRESSOR = "compressor"
    CONVEYOR = "conveyor"
    INDUSTRIAL_COOLING_SYSTEM = "industrial_cooling_system"


class Sensor(StrEnum):
    TEMPERATURE = "temperature_c"
    VIBRATION = "vibration_mm_s"
    PRESSURE = "pressure_bar"
    HUMIDITY = "humidity_pct"
    POWER = "power_kw"


UNITS = {Sensor.TEMPERATURE: "°C", Sensor.VIBRATION: "мм/с", Sensor.PRESSURE: "bar",
         Sensor.HUMIDITY: "%", Sensor.POWER: "kW"}


class Status(StrEnum):
    NO_DATA = "no_data"
    INACTIVE = "inactive"
    WARNING = "warning"
    NORMAL = "normal"


class WindowKind(StrEnum):
    TUMBLING = "tumbling_10s"
    SLIDING = "sliding_60s_10s"


class Direction(StrEnum):
    BELOW = "below"
    ABOVE = "above"


class Liveness(BaseModel):
    status: Literal["ok"]


class Readiness(BaseModel):
    status: Literal["ok", "unavailable"]
    database: Literal["ok", "unavailable", "schema_not_ready"]


class Latest(BaseModel):
    event_id: UUID
    event_time: Timestamp
    published_at: Timestamp
    first_persisted_at: Timestamp
    readings: dict[Sensor, FiniteFloat]
    has_anomaly: bool


class Equipment(BaseModel):
    device_id: DeviceId
    device_type: DeviceType
    display_name: str
    status: Status
    as_of: Timestamp
    latest: Latest | None


class Overview(BaseModel):
    as_of: Timestamp
    from_: Timestamp = Field(serialization_alias="from")
    to: Timestamp
    known_devices: int
    active_devices: int
    finalized_events: int
    anomaly_count: int
    pipeline_status: PipelineStatus


class SensorStats(BaseModel):
    count: int
    avg: FiniteFloat
    min: FiniteFloat
    max: FiniteFloat


class Aggregate(BaseModel):
    device_id: DeviceId
    window_kind: WindowKind
    window_start: Timestamp
    window_end: Timestamp
    event_count: int
    stats: dict[Sensor, SensorStats]


class Anomaly(BaseModel):
    device_id: DeviceId
    event_id: UUID
    sensor: Sensor
    event_time: Timestamp
    value: FiniteFloat
    threshold: FiniteFloat
    direction: Direction
    profile_version: int
    detected_at: Timestamp
    unit: Literal["°C", "мм/с", "bar", "%", "kW"]


T = TypeVar("T")


class Page(BaseModel, Generic[T]):
    items: list[T]
    next_cursor: str | None = Field(description="Курсор продолжения или null на последней странице")


class FlinkMetrics(BaseModel):
    job_id: str | None = None
    job_status: str | None = None
    parallelism: int | None = None
    task_managers: int | None = None
    slots_total: int | None = None
    slots_available: int | None = None
    received_total: int | None = None
    accepted_total: int | None = None
    invalid_total: int | None = None
    duplicate_total: int | None = None
    too_late_total: int | None = None
    accepted_per_second: FiniteFloat | None = Field(default=None, description="Дельта accepted за секунду между сравнимыми снимками")
    source_pending_records: int | None = Field(default=None, description="Непрочитанные записи Kafka по метрике источника, если доступна")
    last_completed_checkpoint_at: Timestamp | None = None
    failed_checkpoints_total: int | None = None


class DatabaseMetrics(BaseModel):
    latest_write_latency_p50_ms: FiniteFloat | None = None
    latest_write_latency_p95_ms: FiniteFloat | None = None
    latest_write_latency_samples: int | None = None
    latest_write_latency_window_s: FiniteFloat | None = None


class StreamingMetrics(FlinkMetrics, DatabaseMetrics):
    model_config = ConfigDict(json_schema_serialization_defaults_required=True)

    as_of: Timestamp
    flink_observed_at: Timestamp | None
    database_observed_at: Timestamp | None
    flink_status: SourceStatus
    database_status: SourceStatus


class ErrorDetail(BaseModel):
    field: str
    reason: str


class ErrorBody(BaseModel):
    code: str
    message: str
    details: list[ErrorDetail]


class ErrorResponse(BaseModel):
    error: ErrorBody

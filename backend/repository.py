"""Bounded PostgreSQL reads using the Stage 6 schema and index ordering."""

import asyncio
from datetime import datetime, timedelta
import logging
from typing import Any, Literal

from psycopg import Error, OperationalError, errors
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from backend.config import Settings
from backend.diagnostics import database_unavailable, log
from backend.models import DeviceId
from backend.pagination import AggregateQuery, AnomalyQuery, AnomalyToken, EquipmentQuery, IntervalQuery
from database.reader import PROCEDURE, READER_ACCESS, TABLES
from database.schema import load_migrations

# PostgreSQL has a wider calendar than the public REST contract and Python datetime.
UTC_MIN = "TIMESTAMPTZ '0001-01-01 00:00:00+00'"
UTC_MAX = "TIMESTAMPTZ '10000-01-01 00:00:00+00'"


def rest_time(column: str) -> str:
    # Only called with static column names from the SELECT lists below.
    return f"CASE WHEN {column} >= {UTC_MIN} AND {column} < {UTC_MAX} THEN {column} END AS {column.split('.')[-1]}"


EQUIPMENT = f"""
WITH snapshot AS (
    SELECT e.device_id, e.device_type, e.display_name, l.event_id,
           {rest_time('l.event_time')}, {rest_time('l.published_at')}, {rest_time('l.first_persisted_at')},
           l.readings, l.has_anomaly,
           CASE WHEN l.event_id IS NULL THEN 'no_data'
                WHEN l.event_time < %(active_since)s THEN 'inactive'
                WHEN l.has_anomaly THEN 'warning' ELSE 'normal' END AS status
    FROM public.equipment AS e LEFT JOIN public.equipment_latest AS l USING (device_id)
    WHERE (%(device_id)s::text IS NULL OR e.device_id = %(device_id)s)
      AND (%(device_type)s::text IS NULL OR e.device_type = %(device_type)s)
      AND (%(previous_id)s::text IS NULL OR e.device_id > %(previous_id)s)
)
SELECT * FROM snapshot
WHERE (%(status)s::text IS NULL OR status = %(status)s)
ORDER BY device_id
LIMIT %(limit)s
"""

OVERVIEW = """
WITH scope AS (
    SELECT device_id FROM public.equipment
    WHERE (%(device_id)s::text IS NULL OR device_id = %(device_id)s)
      AND (%(device_type)s::text IS NULL OR device_type = %(device_type)s)
)
SELECT (SELECT count(*) FROM scope) AS known_devices,
       (SELECT count(*) FROM scope JOIN public.equipment_latest AS l USING (device_id)
        WHERE l.event_time >= %(active_since)s) AS active_devices,
       (SELECT coalesce(sum(w.event_count), 0) FROM scope JOIN public.window_aggregates AS w USING (device_id)
        WHERE w.window_kind = 'tumbling_10s' AND w.window_end >= %(start)s AND w.window_end < %(end)s) AS finalized_events,
       (SELECT count(*) FROM scope JOIN public.anomalies AS a USING (device_id)
        WHERE a.event_time >= %(start)s AND a.event_time < %(end)s) AS anomaly_count
"""

AGGREGATES = f"""
SELECT w.device_id, w.window_kind, {rest_time('w.window_start')}, w.window_end, w.event_count,
       CASE WHEN %(sensor)s::text IS NULL THEN w.stats
            ELSE jsonb_build_object(%(sensor)s::text, w.stats -> %(sensor)s::text) END AS stats
FROM public.window_aggregates AS w JOIN public.equipment AS e USING (device_id)
WHERE w.window_kind = %(window_kind)s AND w.window_end >= %(start)s AND w.window_end < %(end)s
  AND (%(device_id)s::text IS NULL OR w.device_id = %(device_id)s)
  AND (%(device_type)s::text IS NULL OR e.device_type = %(device_type)s)
  AND (%(sensor)s::text IS NULL OR w.stats ? %(sensor)s::text)
  AND (%(previous_time)s::timestamptz IS NULL OR (w.window_end, w.device_id) > (%(previous_time)s, %(previous_id)s))
ORDER BY w.window_end, w.device_id
LIMIT %(limit)s
"""

ANOMALIES = f"""
SELECT a.device_id, a.event_id, a.sensor, a.event_time, a.value, a.threshold, a.direction,
       a.profile_version, {rest_time('a.detected_at')}
FROM public.anomalies AS a JOIN public.equipment AS e USING (device_id)
WHERE a.event_time >= %(start)s AND a.event_time < %(end)s
  AND (%(device_id)s::text IS NULL OR a.device_id = %(device_id)s)
  AND (%(device_type)s::text IS NULL OR e.device_type = %(device_type)s)
  AND (%(sensor)s::text IS NULL OR a.sensor = %(sensor)s)
  AND (%(direction)s::text IS NULL OR a.direction = %(direction)s)
  AND (%(previous_time)s::timestamptz IS NULL OR (
       a.event_time <= %(previous_time)s AND (a.event_time < %(previous_time)s
       OR (a.device_id, a.event_id, a.sensor) > (%(previous_id)s, %(previous_event)s, %(previous_sensor)s))))
ORDER BY a.event_time DESC, a.device_id, a.event_id, a.sensor
LIMIT %(limit)s
"""

LATENCY = """
WITH live AS (
    SELECT extract(epoch FROM first_persisted_at - published_at) * 1000 AS ms
    FROM public.equipment_latest
    WHERE first_persisted_at >= %(start)s AND first_persisted_at < %(end)s
      AND published_at >= %(start)s AND published_at < %(end)s
)
SELECT count(*) AS latest_write_latency_samples,
       CASE WHEN min(ms) >= 0 THEN percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) END AS latest_write_latency_p50_ms,
       CASE WHEN min(ms) >= 0 AND count(*) >= 20
            THEN percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) END AS latest_write_latency_p95_ms,
       coalesce(bool_or(ms < 0), false) AS clock_skew
FROM live
"""

SCHEMA_ERRORS = (errors.UndefinedTable, errors.UndefinedColumn, errors.UndefinedFunction,
                 errors.UndefinedObject, errors.InvalidSchemaName, errors.InsufficientPrivilege)


class SchemaNotReady(Exception):
    pass


class Repository:
    def __init__(self, settings: Settings, pool: AsyncConnectionPool | None) -> None:
        self.settings = settings
        self.pool = pool
        self.migrations = [(item.version, item.name, item.checksum) for item in load_migrations()]

    async def rows(self, query: str, params: dict[str, Any], operation: str) -> list[dict[str, Any]]:
        if self.pool is None:
            raise database_unavailable()
        try:
            async with asyncio.timeout(self.settings.pool_timeout + self.settings.statement_timeout_ms / 1000 + 1):
                async with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cursor:
                    await cursor.execute(query, params, prepare=False)
                    return await cursor.fetchall()
        except SCHEMA_ERRORS as error:
            log("postgres_schema_error", logging.WARNING, operation=operation, sqlstate=error.sqlstate)
            if operation == "readiness":
                raise SchemaNotReady from None
            raise database_unavailable() from None
        except (PoolTimeout, OperationalError, errors.QueryCanceled, TimeoutError) as error:
            log("postgres_read_failed", logging.WARNING, operation=operation, error=type(error).__name__,
                sqlstate=error.sqlstate if isinstance(error, Error) else None)
            raise database_unavailable() from None

    async def readiness(self) -> Literal["ok", "schema_not_ready"]:
        access = READER_ACCESS.replace("%(role)s", "current_user")
        query = f"""
        SELECT version, name, checksum, (({access}) AND current_setting('transaction_read_only') = 'on') AS ready
        FROM public.factory_schema_migrations ORDER BY version
        """
        try:
            rows = await self.rows(query, {"procedure": PROCEDURE, "tables": list(TABLES)}, "readiness")
        except SchemaNotReady:
            return "schema_not_ready"
        installed = [(r["version"], r["name"], r["checksum"]) for r in rows]
        if installed != self.migrations or not all(r["ready"] for r in rows):
            return "schema_not_ready"
        return "ok"

    async def equipment(self, now: datetime, query: EquipmentQuery, previous_id: DeviceId | None = None,
                        *, device_id: DeviceId | None = None) -> list[dict[str, Any]]:
        return await self.rows(EQUIPMENT, {
            "device_id": device_id, "device_type": query.device_type, "previous_id": previous_id,
            "active_since": self.active_since(now),
            "status": query.status, "limit": query.limit + 1,
        }, "equipment")

    def active_since(self, now: datetime) -> datetime:
        try:
            return now - timedelta(seconds=self.settings.activity_seconds)
        except OverflowError:
            return datetime.min.replace(tzinfo=now.tzinfo)

    async def overview(self, now: datetime, query: IntervalQuery, start: datetime, end: datetime) -> dict[str, Any]:
        return (await self.rows(OVERVIEW, {
            "device_id": query.device_id, "device_type": query.device_type, "start": start, "end": end,
            "active_since": self.active_since(now),
        }, "overview"))[0]

    async def aggregates(self, query: AggregateQuery, start: datetime, end: datetime,
                         position: tuple[datetime, DeviceId] | None) -> list[dict[str, Any]]:
        previous_time, previous_id = position or (None, None)
        return await self.rows(AGGREGATES, {
            "device_id": query.device_id, "device_type": query.device_type, "sensor": query.sensor,
            "window_kind": query.window_kind, "start": start, "end": end,
            "previous_time": previous_time, "previous_id": previous_id, "limit": query.limit + 1,
        }, "aggregates")

    async def anomalies(self, query: AnomalyQuery, start: datetime, end: datetime,
                        position: AnomalyToken | None) -> list[dict[str, Any]]:
        previous_time, previous_id, previous_event, previous_sensor = position.position if position else (None,) * 4
        return await self.rows(ANOMALIES, {
            "device_id": query.device_id, "device_type": query.device_type, "sensor": query.sensor,
            "direction": query.direction, "start": start, "end": end, "limit": query.limit + 1,
            "previous_time": previous_time, "previous_id": previous_id, "previous_event": previous_event,
            "previous_sensor": previous_sensor,
        }, "anomalies")

    async def latency(self, now: datetime) -> dict[str, Any]:
        return (await self.rows(LATENCY, {"start": now - timedelta(seconds=self.settings.latency_window),
                                          "end": now}, "latency"))[0]

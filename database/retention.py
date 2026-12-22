"""Delete expired analytical rows in bounded, independently committed batches."""

from datetime import datetime, timedelta

from psycopg import sql

from database.config import PostgresConfig, RetentionConfig
from database.schema import connection

RETENTION_LOCK = 0x53465254

TABLES = (
    ("window_aggregates", "window_end", ("device_id", "window_kind", "window_start")),
    ("anomalies", "event_time", ("device_id", "event_id", "sensor")),
)


def delete_batch(table: str, column: str, keys: tuple[str, ...]) -> sql.Composed:
    return sql.SQL("""
        WITH expired AS (
            SELECT {keys}
            FROM {table}
            WHERE {column} < %s
            ORDER BY {column}
            LIMIT %s
            FOR UPDATE SKIP LOCKED
        )
        DELETE FROM {table} AS target
        USING expired
        WHERE {match}
    """).format(
        table=sql.Identifier("public", table), column=sql.Identifier(column),
        keys=sql.SQL(", ").join(map(sql.Identifier, keys)),
        match=sql.SQL(" AND ").join(sql.SQL("{} = {}").format(
            sql.Identifier("target", key), sql.Identifier("expired", key),
        ) for key in keys),
    )


def cleanup(
    database: PostgresConfig, config: RetentionConfig, as_of: datetime | None = None,
) -> dict[str, object]:
    if as_of is not None and as_of.utcoffset() != timedelta(0):
        raise ValueError("Retention reference time must be timezone-aware UTC")
    with connection(database) as conn:
        if not conn.execute("SELECT pg_try_advisory_lock(%s)", (RETENTION_LOCK,)).fetchone()[0]:
            return {"status": "busy"}
        if as_of is None:
            as_of = conn.execute("SELECT clock_timestamp()").fetchone()[0]
        tables = {}
        for (table, time_column, keys), days in zip(TABLES, (config.window_days, config.anomaly_days), strict=True):
            cutoff = as_of - timedelta(days=days)
            query = delete_batch(table, time_column, keys)
            total = 0
            for batch in range(1, config.max_batches + 1):
                count = conn.execute(query, (cutoff, config.batch_size)).rowcount
                total += count
                if count < config.batch_size:
                    break
            tables[table] = {"cutoff": cutoff.isoformat(), "deleted": total, "batches": batch}
        return {"status": "ok", "as_of": as_of.isoformat(), "tables": tables}

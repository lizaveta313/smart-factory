"""Transactional migrations and seeding from the shared equipment contract."""

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
import re

from psycopg import Connection, Error, connect, sql

from database.config import PostgresConfig, postgres_name
from database.reader import provision_reader
from producer.catalog import build_catalog

MIGRATIONS = Path(__file__).with_name("migrations")
MIGRATION_LOCK = 0x53464D47
LEDGER = "public.factory_schema_migrations"


@dataclass(frozen=True, slots=True)
class Migration:
    version: int
    name: str
    checksum: str
    statements: str


def load_migrations(directory: Path = MIGRATIONS) -> tuple[Migration, ...]:
    migrations = []
    for path in sorted(directory.glob("*.sql")):
        name = re.fullmatch(r"([0-9]{4})_[a-z][a-z0-9_]*\.sql", path.name)
        if name is None or int(name[1]) != len(migrations) + 1:
            raise ValueError(f"Expected contiguous migration versions beginning at 0001: {path.name}")
        raw = path.read_bytes()
        statements = raw.decode("utf-8")
        if not statements.strip():
            raise ValueError(f"Empty migration: {path.name}")
        migrations.append(Migration(int(name[1]), path.name, sha256(raw).hexdigest(), statements))
    if not migrations:
        raise ValueError("No PostgreSQL migrations found")
    return tuple(migrations)


def connection(config: PostgresConfig) -> Connection:
    return connect(
        host=config.host, port=config.port, dbname=config.database, user=config.user, password=config.password,
        connect_timeout=config.connect_seconds, autocommit=True,
        options="-c timezone=UTC -c statement_timeout=30000 -c lock_timeout=15000",
    )


def database_error(error: Error) -> str:
    return f"{type(error).__name__} (SQLSTATE {error.sqlstate or 'unavailable'})"


def pending_migrations(conn: Connection, migrations: tuple[Migration, ...]) -> tuple[Migration, ...]:
    installed = conn.execute(f"SELECT version, name, checksum FROM {LEDGER} ORDER BY version").fetchall()
    for version, name, checksum in installed:
        if version > len(migrations) or version < 1:
            raise ValueError(f"Unknown applied PostgreSQL migration {version}: {name}")
        expected = migrations[version - 1]
        if (name, checksum) != (expected.name, expected.checksum):
            raise ValueError(f"Checksum or name mismatch for applied migration {version}: {expected.name}")
    if [row[0] for row in installed] != list(range(1, len(installed) + 1)):
        raise ValueError("Applied PostgreSQL migrations are out of sequence")
    return migrations[len(installed):]


def equipment_rows(device_count: int) -> list[tuple[str, str, str, int]]:
    return [(device.device_id, device.device_type, device.display_name, device.profile_version)
            for device in build_catalog(device_count)]


def check_catalog(conn: Connection, expected: list[tuple[str, str, str, int]]) -> None:
    stored = {row[0]: row for row in conn.execute(
        """SELECT device_id, device_type, display_name, profile_version
           FROM public.equipment WHERE device_id = ANY(%s)""", ([row[0] for row in expected],)
    )}
    for row in expected:
        device_id = row[0]
        if device_id not in stored:
            raise ValueError(f"Missing catalog device: {device_id}")
        if row != stored[device_id]:
            raise ValueError(f"Catalog type, display name or profile version conflict for {device_id}")


def grant_writer(conn: Connection, user: str) -> None:
    role = sql.Identifier(postgres_name(user, "POSTGRES_WRITER_USER"))
    grants = (
        "GRANT USAGE ON SCHEMA public TO {}",
        "GRANT SELECT ON public.factory_schema_migrations, public.equipment TO {}",
        "GRANT SELECT, INSERT, UPDATE ON public.equipment_latest TO {}",
        "GRANT INSERT ON public.anomalies TO {}",
        "GRANT EXECUTE ON PROCEDURE public.persist_final_window(text, text, timestamptz, timestamptz, bigint, jsonb) TO {}",
    )
    for statement in grants:
        conn.execute(sql.SQL(statement).format(role))


def initialize(config: PostgresConfig, device_count: int, writer: str = "", *, directory: Path = MIGRATIONS,
               reader: PostgresConfig | None = None) -> list[str]:
    migrations = load_migrations(directory)
    with connection(config) as conn, conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK,))
        conn.execute(f"""CREATE TABLE IF NOT EXISTS {LEDGER} (
            version integer PRIMARY KEY CHECK (version > 0),
            name text NOT NULL,
            checksum text NOT NULL,
            applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
        )""")
        pending = pending_migrations(conn, migrations)
        for migration in pending:
            try:
                conn.execute(migration.statements, prepare=False)
            except Error as error:
                raise ValueError(f"Migration {migration.name} failed: {database_error(error)}") from None
            conn.execute(f"INSERT INTO {LEDGER} (version, name, checksum) VALUES (%s, %s, %s)",
                         (migration.version, migration.name, migration.checksum))

        expected = equipment_rows(device_count)
        with conn.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO public.equipment (device_id, device_type, display_name, profile_version)
                   VALUES (%s, %s, %s, %s) ON CONFLICT (device_id) DO NOTHING""", expected,
            )
        check_catalog(conn, expected)
        if writer and writer != config.user:
            grant_writer(conn, writer)
        if reader is not None:
            provision_reader(conn, reader, writer)
    return [migration.name for migration in pending]


def check_ready(config: PostgresConfig, device_count: int) -> None:
    try:
        with connection(config) as conn, conn.transaction():
            conn.execute("SET TRANSACTION READ ONLY, ISOLATION LEVEL REPEATABLE READ")
            pending = pending_migrations(conn, load_migrations())
            if pending:
                raise ValueError(f"Missing PostgreSQL migration: {pending[0].name}")
            check_catalog(conn, equipment_rows(device_count))
            ready, = conn.execute("""
                SELECT current_setting('default_transaction_isolation') = 'read committed'
                    AND has_table_privilege('public.equipment_latest', 'SELECT')
                    AND has_table_privilege('public.equipment_latest', 'INSERT')
                    AND has_table_privilege('public.equipment_latest', 'UPDATE')
                    AND has_table_privilege('public.anomalies', 'INSERT')
                    AND has_function_privilege(
                        'public.persist_final_window(text,text,timestamptz,timestamptz,bigint,jsonb)', 'EXECUTE'
                    )
                    AND to_regclass('public.window_aggregates') IS NOT NULL
                    AND to_regclass('public.window_result_conflicts') IS NOT NULL
            """).fetchone()
            if not ready:
                raise ValueError("PostgreSQL requires the Stage 6 schema, writer grants and READ COMMITTED isolation")
    except Error as error:
        raise ValueError(f"PostgreSQL preflight failed: {database_error(error)}. Check database-init and credentials.") from None

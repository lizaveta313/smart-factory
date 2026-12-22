from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import pytest

from database.config import PostgresConfig, RetentionConfig
from database.retention import cleanup
from database.schema import equipment_rows, load_migrations, pending_migrations
from processor.jdbc_config import JdbcConfig
from processor.jdbc_records import anomaly_parameters, latest_parameters, window_parameters
from processor.streaming_job import main
from producer.catalog import build_catalog

TEST_ENV = {"POSTGRES_PASSWORD": "sample$:/@password"}
IDENTIFIER = "00000000-0000-5000-8000-000000000001"


@pytest.mark.parametrize(("key", "value"), [
    ("POSTGRES_HOST", "host?password=example"), ("POSTGRES_DB", "db/user"), ("POSTGRES_PORT", "65536"),
    ("POSTGRES_PASSWORD", ""), ("POSTGRES_WRITER_USER", "writer"), ("POSTGRES_WRITER_PASSWORD", "sample"),
    ("JDBC_BATCH_SIZE", "0"), ("JDBC_BATCH_INTERVAL_MS", "0"), ("JDBC_MAX_RETRIES", "-1"),
    ("JDBC_CONNECT_TIMEOUT_SECONDS", "0"), ("JDBC_SOCKET_TIMEOUT_SECONDS", "0"),
    ("POSTGRES_WINDOW_RETENTION_DAYS", "0"), ("POSTGRES_ANOMALY_RETENTION_DAYS", "invalid"),
    ("POSTGRES_RETENTION_BATCH_SIZE", "10001"), ("POSTGRES_RETENTION_MAX_BATCHES", "0"),
    ("POSTGRES_RETENTION_INTERVAL_SECONDS", "0"),
])
def test_invalid_settings(key: str, value: str) -> None:
    config = RetentionConfig if "RETENTION" in key else JdbcConfig
    with pytest.raises(ValueError) as error:
        config.from_env(TEST_ENV | {key: value})
    assert key in str(error.value)
    assert TEST_ENV["POSTGRES_PASSWORD"] not in str(error.value)


def test_defaults_and_credentials() -> None:
    config = JdbcConfig.from_env(TEST_ENV | {"POSTGRES_HOST": "::1"})
    assert (config.batch_size, config.batch_interval_ms, config.max_retries) == (500, 500, 3)
    assert "[::1]:5432/smart_factory" in config.url
    assert "connectTimeout=3&socketTimeout=10&reWriteBatchedInserts=false" in config.url
    assert TEST_ENV["POSTGRES_PASSWORD"] not in repr(config) + config.url
    writer = JdbcConfig.from_env(TEST_ENV | {"POSTGRES_WRITER_USER": "writer", "POSTGRES_WRITER_PASSWORD": "sample"})
    assert writer.postgres.user == "writer"
    assert RetentionConfig.from_env({}) == RetentionConfig(7, 30, 1000, 50, 3600)


def test_parameter_serialization_and_all_profiles() -> None:
    for device in build_catalog(5):
        readings = {sensor.name: -10.001 if sensor.name == "temperature_c" else 1.204 for sensor in device.sensors}
        values = latest_parameters((device.device_id, IDENTIFIER.upper(), -1, 253402300799999, readings, True))
        assert UUID(values[1]) == UUID(IDENTIFIER)
        assert values[2:4] == (-1, 253402300799999) and values[5] is True
        assert json.loads(values[4], parse_float=Decimal) == {k: Decimal(str(v)) for k, v in readings.items()}
        count = 2**40
        row = window_parameters((device.device_id, "sliding_60s_10s", -62135596850000, -62135596790000, count,
                                 {name: (count, value, value, value) for name, value in readings.items()}))
        assert row[2:5] == (-62135596850000, -62135596790000, count)
        assert all(stat["count"] == count and isinstance(stat["avg"], float) for stat in json.loads(row[5]).values())
        assert anomaly_parameters((device.device_id, IDENTIFIER, "temperature_c", -1, -10.001, 0.0, "below", 1, 9))[3:] == (
            -1, -10.001, 0.0, "below", 1, 9,
        )


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_non_finite_json_is_rejected(value: float) -> None:
    with pytest.raises(ValueError, match="JSON"):
        latest_parameters(("motor-001", IDENTIFIER, 0, 0, {"temperature_c": value}, False))


def test_catalog_growth_preserves_identities() -> None:
    expected = equipment_rows(20)
    assert len({row[0] for row in expected}) == 20
    assert len({row[1] for row in expected}) == 5
    assert equipment_rows(27)[:20] == expected
    assert expected[0] == ("motor-001", "electric_motor", "Electric Motor 001", 1)


def test_migration_loading_and_checksum(tmp_path: Path) -> None:
    first = tmp_path / "0001_first.sql"
    first.write_text("SELECT 1;\n")
    migrations = load_migrations(tmp_path)
    assert len(migrations[0].checksum) == 64
    with patch("database.schema.Connection") as conn:
        conn.execute.return_value.fetchall.return_value = [(1, first.name, migrations[0].checksum)]
        assert pending_migrations(conn, migrations) == ()
        first.write_text("SELECT 2;\n")
        with pytest.raises(ValueError, match="Checksum"):
            pending_migrations(conn, load_migrations(tmp_path))
    (tmp_path / "0003_gap.sql").write_text("SELECT 3;\n")
    with pytest.raises(ValueError, match="contiguous"):
        load_migrations(tmp_path)


def test_retention_rejects_non_utc_before_access() -> None:
    with pytest.raises(ValueError, match="UTC"):
        cleanup(PostgresConfig.from_env(TEST_ENV), RetentionConfig.from_env({}), datetime(2026, 12, 9))


@pytest.mark.parametrize(("group", "args", "postgres"), [
    ("production", [], True), ("stage5c-test-" + "0" * 32, ["--trace-results"], False),
    ("stage5b-test-" + "0" * 32, ["--technical-sinks"], False),
    ("stage6-test-" + "0" * 32, ["--trace-results"], True),
])
def test_stream_modes(monkeypatch: pytest.MonkeyPatch, group: str, args: list[str], postgres: bool) -> None:
    monkeypatch.setenv("FLINK_KAFKA_GROUP_ID", group)
    monkeypatch.setenv("POSTGRES_PASSWORD", TEST_ENV["POSTGRES_PASSWORD"])
    monkeypatch.setattr("sys.argv", ["streaming_job", *args])
    with patch("database.schema.check_ready") as ready, patch("processor.streaming_job.run_job") as run:
        main()
    assert ready.called is postgres
    assert (run.call_args.args[-1] is not None) is postgres

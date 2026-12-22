"""Configuration for the bounded-retry PostgreSQL JDBC sinks."""

from collections.abc import Mapping
from dataclasses import dataclass

from database.config import PostgresConfig
from processor.config import integer


@dataclass(frozen=True, slots=True)
class JdbcConfig:
    postgres: PostgresConfig
    batch_size: int
    batch_interval_ms: int
    max_retries: int
    socket_seconds: int

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "JdbcConfig":
        return cls(
            PostgresConfig.from_env(env, writer=True),
            integer(env, "JDBC_BATCH_SIZE", 500, 1, 10000),
            integer(env, "JDBC_BATCH_INTERVAL_MS", 500, 1, 60000),
            integer(env, "JDBC_MAX_RETRIES", 3, 0, 10),
            integer(env, "JDBC_SOCKET_TIMEOUT_SECONDS", 10, 1, 120),
        )

    @property
    def url(self) -> str:
        config = self.postgres
        host = f"[{config.host}]" if ":" in config.host else config.host
        return (
            f"jdbc:postgresql://{host}:{config.port}/{config.database}"
            f"?connectTimeout={config.connect_seconds}&socketTimeout={self.socket_seconds}"
            "&reWriteBatchedInserts=false&ApplicationName=smart-factory-flink"
        )

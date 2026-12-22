"""Shared connection and storage settings."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from ipaddress import IPv6Address
import re

from processor.config import integer

NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}")


def postgres_name(value: str, key: str) -> str:
    if not NAME.fullmatch(value):
        raise ValueError(f"{key} must be a PostgreSQL name of 1–63 ASCII characters")
    return value


@dataclass(frozen=True, slots=True)
class PostgresConfig:
    host: str
    port: int
    database: str
    user: str
    password: str = field(repr=False)
    connect_seconds: int

    @classmethod
    def from_env(cls, env: Mapping[str, str], *, writer: bool = False, reader: bool = False) -> "PostgresConfig":
        host = env.get("POSTGRES_HOST", "postgres")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,252}", host):
            try:
                IPv6Address(host)
            except ValueError:
                raise ValueError("POSTGRES_HOST must be a hostname or IP address") from None
            if "%" in host:
                raise ValueError("POSTGRES_HOST must be a hostname or IP address without a scope ID")
        writer_user = env.get("POSTGRES_WRITER_USER", "")
        writer_password = env.get("POSTGRES_WRITER_PASSWORD", "")
        if writer and bool(writer_user) != bool(writer_password):
            raise ValueError("Set both POSTGRES_WRITER_USER and POSTGRES_WRITER_PASSWORD")
        user_key = "POSTGRES_WRITER_USER" if writer and writer_user else "POSTGRES_USER"
        password_key = "POSTGRES_WRITER_PASSWORD" if writer and writer_user else "POSTGRES_PASSWORD"
        timeout_key = "JDBC_CONNECT_TIMEOUT_SECONDS"
        if reader:
            user_key, password_key = "POSTGRES_READER_USER", "POSTGRES_READER_PASSWORD"
            timeout_key = "POSTGRES_CONNECT_TIMEOUT_SECONDS"
        password = env.get(password_key, "")
        if not password or "\x00" in password:
            raise ValueError(f"{password_key} must be set and contain no NUL bytes")
        return cls(
            host, integer(env, "POSTGRES_PORT", 5432, 1, 65535),
            postgres_name(env.get("POSTGRES_DB", "smart_factory"), "POSTGRES_DB"),
            postgres_name(env.get(user_key, "smart_factory"), user_key), password,
            integer(env, timeout_key, 3, 1, 60),
        )


def reader_config(env: Mapping[str, str]) -> PostgresConfig | None:
    user, password = env.get("POSTGRES_READER_USER", ""), env.get("POSTGRES_READER_PASSWORD", "")
    if not user and not password:
        return None
    if not user or not password:
        raise ValueError("Set both POSTGRES_READER_USER and POSTGRES_READER_PASSWORD")
    return PostgresConfig.from_env(env, reader=True)


@dataclass(frozen=True, slots=True)
class RetentionConfig:
    window_days: int
    anomaly_days: int
    batch_size: int
    max_batches: int
    interval_seconds: int

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "RetentionConfig":
        return cls(
            integer(env, "POSTGRES_WINDOW_RETENTION_DAYS", 7, 1, 3650),
            integer(env, "POSTGRES_ANOMALY_RETENTION_DAYS", 30, 1, 3650),
            integer(env, "POSTGRES_RETENTION_BATCH_SIZE", 1000, 1, 10000),
            integer(env, "POSTGRES_RETENTION_MAX_BATCHES", 50, 1, 1000),
            integer(env, "POSTGRES_RETENTION_INTERVAL_SECONDS", 3600, 1, 86400),
        )

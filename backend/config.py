"""Environment settings for the read-only API."""

from collections.abc import Mapping
from dataclasses import dataclass
from math import isfinite
from urllib.parse import urlsplit

from database.config import PostgresConfig, reader_config
from processor.config import integer


def seconds(env: Mapping[str, str], key: str, default: float, maximum: float) -> float:
    try:
        value = float(env.get(key, str(default)))
    except ValueError:
        value = 0
    if not isfinite(value) or not 0.05 <= value <= maximum:
        raise ValueError(f"{key} must be a finite number between 0.05 and {maximum}")
    return value


@dataclass(frozen=True, slots=True)
class Settings:
    postgres: PostgresConfig | None
    pool_min: int
    pool_max: int
    pool_timeout: float
    statement_timeout_ms: int
    flink_url: str
    flink_timeout: float
    poll_interval: float
    stale_timeout: float
    max_age: float
    activity_seconds: int
    latency_window: int
    log_level: str

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Settings":
        postgres = reader_config(env)
        minimum = integer(env, "POSTGRES_POOL_MIN_SIZE", 1, 0, 32)
        maximum = integer(env, "POSTGRES_POOL_MAX_SIZE", 8, max(1, minimum), 32)
        url = env.get("FLINK_REST_URL", "http://jobmanager:8081")
        try:
            parsed = urlsplit(url)
            valid_url = (parsed.scheme in {"http", "https"} and parsed.hostname
                         and parsed.username is None and parsed.password is None
                         and parsed.path in {"", "/"} and not parsed.query and not parsed.fragment
                         and parsed.port != 0 and not any(char.isspace() or ord(char) < 32 for char in url))
        except ValueError:
            valid_url = False
        if not valid_url:
            raise ValueError("FLINK_REST_URL must be an HTTP(S) origin without credentials")
        poll = seconds(env, "BACKEND_METRICS_POLL_SECONDS", 5, 3600)
        stale = seconds(env, "BACKEND_METRICS_STALE_SECONDS", 15, 7200)
        max_age = seconds(env, "BACKEND_METRICS_MAX_AGE_SECONDS", 60, 86400)
        if not poll <= stale <= max_age:
            raise ValueError("Metrics settings require poll <= stale <= max age")
        level = env.get("BACKEND_LOG_LEVEL", "INFO").upper()
        if level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError("BACKEND_LOG_LEVEL must be a Python logging level")
        return cls(
            postgres, minimum, maximum, seconds(env, "POSTGRES_POOL_TIMEOUT_SECONDS", 2, 60),
            integer(env, "POSTGRES_STATEMENT_TIMEOUT_MS", 2500, 1, 60000), url.rstrip("/"),
            seconds(env, "FLINK_REST_TIMEOUT_SECONDS", 2, 30), poll, stale, max_age,
            integer(env, "BACKEND_EQUIPMENT_ACTIVITY_SECONDS", 30, 1, 86400),
            integer(env, "BACKEND_LATENCY_WINDOW_SECONDS", 60, 1, 3600), level,
        )

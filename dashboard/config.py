"""Validated dashboard configuration."""

from dataclasses import dataclass
import os
from typing import TypeVar

import httpx

API_MAX_PAGE_SIZE = 500


class ConfigurationError(ValueError):
    """Invalid dashboard environment variable."""


Number = TypeVar("Number", int, float)


def env_number(name: str, default: Number, parse: type[Number], minimum: Number, maximum: Number) -> Number:
    try:
        value = parse(os.getenv(name, str(default)))
        if minimum <= value <= maximum:
            return value
    except ValueError:
        pass
    raise ConfigurationError(name)


@dataclass(frozen=True)
class Settings:
    api_base_url: str = "http://127.0.0.1:8000"
    api_timeout_seconds: float = 4.0
    refresh_interval_seconds: float = 5.0
    max_pages: int = 5
    max_rows: int = 500

    @classmethod
    def from_env(cls) -> "Settings":
        try:
            url = httpx.URL(os.getenv("API_BASE_URL", cls.api_base_url))
        except (httpx.InvalidURL, ValueError):
            raise ConfigurationError("API_BASE_URL") from None
        if (url.scheme not in {"http", "https"} or not url.host or url.userinfo
                or url.path != "/" or url.query or url.fragment):
            raise ConfigurationError("API_BASE_URL")
        return cls(
            api_base_url=str(url).rstrip("/"),
            api_timeout_seconds=env_number("API_TIMEOUT_SECONDS", cls.api_timeout_seconds, float, 0.1, 15.0),
            refresh_interval_seconds=env_number(
                "DASHBOARD_REFRESH_INTERVAL_SECONDS", cls.refresh_interval_seconds, float, 1.0, 60.0,
            ),
            max_pages=env_number("DASHBOARD_MAX_PAGES", cls.max_pages, int, 1, 20),
            max_rows=env_number("DASHBOARD_MAX_ROWS", cls.max_rows, int, 1, 5000),
        )

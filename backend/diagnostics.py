"""Structured logs and safe API errors."""

import json
import logging
from pathlib import Path
import traceback

from backend.models import ErrorBody, ErrorDetail

logger = logging.getLogger("backend")


def log(kind: str, level: int = logging.INFO, **fields: object) -> None:
    logger.log(level, json.dumps({"kind": kind, **fields}, ensure_ascii=False))


def log_exception(kind: str, error: Exception, **fields: object) -> None:
    frames = traceback.extract_tb(error.__traceback__)
    log(kind, logging.ERROR, error=type(error).__name__,
        locations=[f"{Path(frame.filename).name}:{frame.lineno}" for frame in frames[-5:]], **fields)


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str, details: list[ErrorDetail] | None = None) -> None:
        super().__init__(code)
        self.status = status
        self.body = ErrorBody(code=code, message=message, details=details or [])


def invalid(field: str, reason: str) -> ApiError:
    return ApiError(422, "validation_error", "Некорректные параметры запроса", [ErrorDetail(field=field, reason=reason)])


def database_unavailable() -> ApiError:
    return ApiError(503, "database_unavailable", "Данные PostgreSQL временно недоступны")

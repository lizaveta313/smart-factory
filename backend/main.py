"""FastAPI lifecycle, HTTP diagnostics and entry point."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
import logging
import os
from time import monotonic
from uuid import uuid4

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from psycopg_pool import AsyncConnectionPool
from starlette.exceptions import HTTPException

from backend.api import api, health
from backend.collector import Collector
from backend.config import Settings
from backend.diagnostics import ApiError, log, log_exception, logger
from backend.flink import FlinkClient
from backend.models import ErrorDetail, ErrorResponse
from backend.repository import Repository


async def create_pool(settings: Settings) -> AsyncConnectionPool | None:
    pg = settings.postgres
    if pg is None:
        log("postgres_reader_not_configured", logging.WARNING)
        return None
    pool = AsyncConnectionPool(
        name="api-reader", open=False, min_size=settings.pool_min, max_size=settings.pool_max,
        timeout=settings.pool_timeout, max_waiting=settings.pool_max * 8, reconnect_timeout=15,
        kwargs={"host": pg.host, "port": pg.port, "dbname": pg.database, "user": pg.user, "password": pg.password,
                "connect_timeout": pg.connect_seconds, "autocommit": True, "application_name": "smart-factory-api",
                "options": f"-c timezone=UTC -c default_transaction_read_only=on -c statement_timeout={settings.statement_timeout_ms}"},
    )
    await pool.open(wait=False)
    return pool


async def stop(tasks: list[asyncio.Task[None]]) -> None:
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


def error_response(error: ApiError) -> JSONResponse:
    return JSONResponse(ErrorResponse(error=error.body).model_dump(mode="json"), status_code=error.status)


def create_app(settings: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        config = settings or Settings.from_env(os.environ)
        if not logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter("%(message)s"))
            logger.addHandler(handler)
            logger.propagate = False
        logger.setLevel(config.log_level)
        # Driver messages can contain environment details. Surface source errors through safe application logs.
        logging.getLogger("psycopg.pool").setLevel(logging.CRITICAL)
        async with AsyncExitStack() as stack:
            pool = await create_pool(config)
            if pool is not None:
                stack.push_async_callback(pool.close, timeout=4)
            client = await stack.enter_async_context(httpx.AsyncClient(
                base_url=config.flink_url, timeout=config.flink_timeout, trust_env=False,
                limits=httpx.Limits(max_connections=8, max_keepalive_connections=8),
            ))
            repo = Repository(config, pool)
            metrics = Collector(config, repo, FlinkClient(client, config.flink_timeout))
            app.state.repository, app.state.collector = repo, metrics
            tasks = [
                asyncio.create_task(metrics.run("flink", metrics.flink_source, metrics.poll_flink), name="flink-metrics"),
                asyncio.create_task(metrics.run("database", metrics.database_source, metrics.poll_database), name="database-metrics"),
            ]
            stack.push_async_callback(stop, tasks)
            yield

    app = FastAPI(title="Smart Factory API", version="1.0.0", lifespan=lifespan,
                  description="Чтение телеметрии, агрегатов, аномалий и метрик потоковой обработки Smart Factory.",
                  redoc_url=None)
    app.include_router(health)
    app.include_router(api)

    @app.exception_handler(ApiError)
    async def business_error(request: Request, error: ApiError) -> JSONResponse:
        return error_response(error)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, error: RequestValidationError) -> JSONResponse:
        fields = [ErrorDetail(field=str(item["loc"][1]) if len(item["loc"]) > 1 else "request",
                              reason=item["type"]) for item in error.errors()]
        return error_response(ApiError(422, "validation_error", "Некорректные параметры запроса", fields))

    @app.exception_handler(HTTPException)
    async def http_error(request: Request, error: HTTPException) -> JSONResponse:
        response = error_response(ApiError(error.status_code, "http_error", "Запрос не может быть выполнен"))
        response.headers.update(error.headers or {})
        return response

    @app.middleware("http")
    async def diagnostics(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        start, request_id = monotonic(), uuid4().hex
        try:
            response = await call_next(request)
        except Exception as error:
            log_exception("http_internal_error", error, request_id=request_id)
            response = error_response(ApiError(500, "internal_error", "Внутренняя ошибка API"))
        response.headers["X-Request-ID"] = request_id
        log("http_request", request_id=request_id, method=request.method,
            route=getattr(request.scope.get("route"), "path", None), status=response.status_code,
            duration_ms=round((monotonic() - start) * 1000, 3))
        return response

    return app


app = create_app()

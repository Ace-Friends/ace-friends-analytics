from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager

import uvicorn
from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from server.api import events, reports
from server.application.errors import (
    AccessDenied,
    InvalidCredentials,
    InvalidInput,
    ServiceUnavailable,
)
from server.application.ports import BrowserIdentity
from server.core.config import settings
from server.infrastructure import browser_auth
from server.infrastructure.activation import ClickHouseActivationReader
from server.infrastructure.database import connect_database
from server.infrastructure.publisher import KafkaPublisher


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    identity: BrowserIdentity = browser_auth
    app.state.identity = identity
    app.state.publisher = None
    app.state.reader = None
    async with AsyncExitStack() as stack:
        if settings.kafka_bootstrap_servers is not None and (
            settings.ingestion_token is not None or settings.session_secret is not None
        ):
            producer = await stack.enter_async_context(
                AIOKafkaProducer(
                    bootstrap_servers=settings.kafka_bootstrap_servers,
                    enable_idempotence=True,
                    request_timeout_ms=5000,
                )
            )
            app.state.publisher = KafkaPublisher(producer, settings.kafka_topic)
        if settings.clickhouse_host is not None and (
            settings.report_token is not None or settings.auth_service_token is not None
        ):
            database = await stack.enter_async_context(await connect_database())
            app.state.reader = ClickHouseActivationReader(database)
        yield


app = FastAPI(
    title="ACE Friends Analytics",
    description="Сервис продуктовой аналитики ACE Friends.",
    version="0.1.0",
    lifespan=lifespan,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=[
        "Content-Type",
        "X-Telegram-Init-Data",
        "X-Analytics-Session",
        "X-Access-Token",
        "X-Token-Version",
    ],
)


@app.get("/ping", tags=["health"], summary="Проверка доступности сервиса")
async def ping() -> dict[str, str]:
    return {"status": "ok", "service": "ace-friends-analytics"}


app.include_router(events.router)
app.include_router(reports.router)


def error_response(request: Request, error: Exception) -> JSONResponse:
    return JSONResponse({"detail": str(error)}, status_code=ERROR_CODES[type(error)])


ERROR_CODES: dict[type[Exception], int] = {
    InvalidCredentials: 401,
    AccessDenied: 403,
    InvalidInput: 422,
    ServiceUnavailable: 503,
}
for error_type in ERROR_CODES:
    app.add_exception_handler(error_type, error_response)

if __name__ == "__main__":
    uvicorn.run(
        "server.main:app",
        host=settings.host,
        port=settings.port,
        log_level=settings.log_level,
        timeout_graceful_shutdown=20,
    )

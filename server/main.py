import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from hmac import compare_digest
from typing import Annotated
from uuid import UUID

import uvicorn
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from clickhouse_connect import get_async_client
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.exceptions import ClickHouseError
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel

from server.browser_auth import (
    BrowserEvent,
    SessionGrant,
    issue_session,
    read_session,
    require_administrator,
)
from server.core.config import settings
from server.events import ProductEvent
from server.reports import ActivationReport, activation_report

logger = logging.getLogger(__name__)
ingestion_auth = HTTPBearer(
    auto_error=False,
    scheme_name="IngestionToken",
    description="ANALYTICS_INGESTION_TOKEN: приём продуктовых событий",
)
report_auth = HTTPBearer(
    auto_error=False,
    scheme_name="ReportToken",
    description="ANALYTICS_REPORT_TOKEN: чтение агрегированных отчётов",
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    app.state.producer = None
    app.state.report_database = None
    async with AsyncExitStack() as stack:
        if settings.kafka_bootstrap_servers is not None and (
            settings.ingestion_token is not None or settings.session_secret is not None
        ):
            app.state.producer = await stack.enter_async_context(
                AIOKafkaProducer(
                    bootstrap_servers=settings.kafka_bootstrap_servers,
                    enable_idempotence=True,
                    request_timeout_ms=5000,
                )
            )
        if settings.clickhouse_host is not None and (
            settings.report_token is not None or settings.auth_service_token is not None
        ):
            password = settings.clickhouse_password
            app.state.report_database = await stack.enter_async_context(
                await get_async_client(
                    host=settings.clickhouse_host,
                    port=settings.clickhouse_port,
                    database=settings.clickhouse_database,
                    username=settings.clickhouse_user,
                    password=password.get_secret_value() if password else "",
                    secure=settings.clickhouse_secure,
                    connect_timeout=5,
                    send_receive_timeout=10,
                )
            )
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


def get_event_producer(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(ingestion_auth)],
) -> AIOKafkaProducer:
    producer: AIOKafkaProducer | None = request.app.state.producer
    token = settings.ingestion_token
    if token is None or producer is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Event ingestion is disabled")

    if credentials is None or not compare_digest(
        credentials.credentials.encode(), token.get_secret_value().encode()
    ):
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            "Invalid service credentials",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return producer


class AcceptedEvent(BaseModel):
    event_id: UUID


@app.post(
    "/internal/v1/events",
    status_code=status.HTTP_202_ACCEPTED,
    tags=["events"],
    summary="Поставить событие в журнал Kafka",
)
async def publish_event(
    event: ProductEvent,
    producer: Annotated[AIOKafkaProducer, Depends(get_event_producer)],
) -> AcceptedEvent:
    try:
        async with asyncio.timeout(5):
            await producer.send_and_wait(
                settings.kafka_topic,
                key=event.actor_id.encode(),
                value=event.model_dump_json().encode(),
            )
    except (KafkaError, TimeoutError) as error:
        logger.warning("Kafka delivery was not confirmed (%s)", type(error).__name__)
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, "Kafka delivery was not confirmed"
        ) from error

    return AcceptedEvent(event_id=event.event_id)


@app.post(
    "/api/v1/telegram/analytics/session",
    response_model=SessionGrant,
    tags=["browser events"],
    summary="Mini App: получить сессию аналитики до регистрации",
)
async def create_browser_session(
    init_data: Annotated[str | None, Header(alias="X-Telegram-Init-Data")] = None,
) -> SessionGrant:
    return await issue_session(init_data, datetime.now(UTC))


@app.post(
    "/api/v1/events",
    status_code=202,
    tags=["browser events"],
    summary="Mini App: открытие приложения или начало регистрации",
)
async def publish_browser_event(
    event: BrowserEvent,
    request: Request,
    session: Annotated[str | None, Header(alias="X-Analytics-Session")] = None,
) -> AcceptedEvent:
    now = datetime.now(UTC)
    claims = read_session(session, now)
    occurred_at = datetime.fromtimestamp(claims.issued_at_ms / 1000, UTC) + timedelta(
        milliseconds=event.elapsed_ms
    )
    if occurred_at > now:
        raise HTTPException(422, "Event elapsed time is ahead of the server clock")
    producer: AIOKafkaProducer | None = request.app.state.producer
    if producer is None:
        raise HTTPException(503, "Event ingestion is disabled")
    return await publish_event(
        ProductEvent(
            schema_version=1,
            event_id=event.event_id,
            event_name=event.event_name,
            actor_id=claims.actor_id,
            channel="mini_app",
            occurred_at=occurred_at,
        ),
        producer,
    )


async def get_browser_report_database(
    request: Request,
    access_token: Annotated[str | None, Header(alias="X-Access-Token")] = None,
    token_version: Annotated[str | None, Header(alias="X-Token-Version")] = None,
) -> AsyncClient:
    await require_administrator(access_token, token_version, datetime.now(UTC))
    database: AsyncClient | None = request.app.state.report_database
    if database is None:
        raise HTTPException(503, "Reports are disabled")
    return database


def get_report_database(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(report_auth)],
) -> AsyncClient:
    database: AsyncClient | None = request.app.state.report_database
    token = settings.report_token
    if token is None or database is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Reports are disabled")
    if credentials is None or not compare_digest(
        credentials.credentials.encode(), token.get_secret_value().encode()
    ):
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            "Invalid service credentials",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return database


@app.get(
    "/internal/v1/reports/activation",
    response_model=ActivationReport,
    tags=["reports"],
    summary="Воронка первого открытия, начала регистрации и завершения анкеты",
)
async def get_activation_report(
    database: Annotated[AsyncClient, Depends(get_report_database)],
    from_date: Annotated[date, Query(alias="from", ge=date(1900, 1, 1), le=date(2299, 12, 30))],
    to_date: Annotated[date, Query(alias="to", ge=date(1900, 1, 1), le=date(2299, 12, 30))],
) -> ActivationReport:
    if not 0 <= (to_date - from_date).days < 366:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "Period must be 1 to 366 days")
    try:
        async with asyncio.timeout(15):
            return await activation_report(database, from_date, to_date, datetime.now(UTC))
    except (ClickHouseError, TimeoutError, OSError) as error:
        logger.warning("Activation report failed (%s)", type(error).__name__)
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, "Report storage is unavailable"
        ) from error


@app.get(
    "/api/v1/reports/activation",
    response_model=ActivationReport,
    tags=["browser reports"],
    summary="Администратор: воронка регистрации",
)
async def browser_activation_report(
    database: Annotated[AsyncClient, Depends(get_browser_report_database)],
    from_date: Annotated[date, Query(alias="from", ge=date(1900, 1, 1), le=date(2299, 12, 30))],
    to_date: Annotated[date, Query(alias="to", ge=date(1900, 1, 1), le=date(2299, 12, 30))],
) -> ActivationReport:
    return await get_activation_report(database, from_date, to_date)


if __name__ == "__main__":
    uvicorn.run(
        "server.main:app",
        host=settings.host,
        port=settings.port,
        log_level=settings.log_level,
        timeout_graceful_shutdown=20,
    )

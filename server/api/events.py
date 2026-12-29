from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from pydantic import BaseModel, ConfigDict, Field

from server.api.dependencies import get_event_publisher, get_identity
from server.application.events import BrowserEvent, SessionGrant, browser_event
from server.application.ports import EventPublisher
from server.domain.events import ProductEvent

router = APIRouter()


class AcceptedEvent(BaseModel):
    event_id: UUID


class AccountSessionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_id: Annotated[int, Field(strict=True, gt=0, lt=2**63)]


@router.post(
    "/internal/v1/events",
    status_code=status.HTTP_202_ACCEPTED,
    tags=["events"],
    summary="Поставить событие в журнал Kafka",
    description="Для backend-события profile_completed обязательны profile_id и search_type (JUST_PLAY или REAL_MEETING).",
)
async def publish_event(
    event: ProductEvent,
    publisher: Annotated[EventPublisher, Depends(get_event_publisher)],
) -> AcceptedEvent:
    await publisher.publish(event)
    return AcceptedEvent(event_id=event.event_id)


@router.post(
    "/api/v1/telegram/analytics/session",
    response_model=SessionGrant,
    tags=["browser events"],
    summary="Mini App: получить сессию аналитики для запуска или аккаунта",
)
async def create_browser_session(
    request: Request,
    init_data: Annotated[str | None, Header(alias="X-Telegram-Init-Data")] = None,
    account: AccountSessionRequest | None = None,
    access_token: Annotated[str | None, Header(alias="X-Access-Token")] = None,
    token_version: Annotated[str | None, Header(alias="X-Token-Version")] = None,
) -> SessionGrant:
    identity = get_identity(request)
    now = datetime.now(UTC)
    if account is not None:
        return await identity.issue_account_session(
            access_token, token_version, account.user_id, now
        )
    return await identity.issue_session(init_data, now)


@router.post(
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
    claims = get_identity(request).read_session(session, now)
    product_event = browser_event(event, claims, now)
    publisher: EventPublisher | None = request.app.state.publisher
    if publisher is None:
        raise HTTPException(503, "Event ingestion is disabled")
    await publisher.publish(product_event)
    return AcceptedEvent(event_id=event.event_id)

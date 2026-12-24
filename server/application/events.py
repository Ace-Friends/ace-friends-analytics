from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from server.application.errors import InvalidInput
from server.domain.events import ProductEvent

SESSION_TTL_MS = 2 * 60 * 60 * 1000


class SessionGrant(BaseModel):
    session_token: str
    issued_at: datetime
    expires_at: datetime


class SessionClaims(BaseModel):
    model_config = ConfigDict(extra="forbid")
    actor_id: str = Field(pattern=r"^(tg|user)_[1-9][0-9]{0,18}$")
    issued_at_ms: int = Field(strict=True, ge=0)
    session_id: UUID


class BrowserEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: UUID
    event_name: Literal["app_opened", "onboarding_started", "registered_app_opened"]
    elapsed_ms: Annotated[int, Field(strict=True, ge=0, lt=SESSION_TTL_MS)]


def browser_event(event: BrowserEvent, claims: SessionClaims, now: datetime) -> ProductEvent:
    registered_event = event.event_name == "registered_app_opened"
    if registered_event != claims.actor_id.startswith("user_"):
        raise InvalidInput("Event does not match the analytics session")

    occurred_at = datetime.fromtimestamp(claims.issued_at_ms / 1000, UTC) + timedelta(
        milliseconds=event.elapsed_ms
    )
    if occurred_at > now:
        raise InvalidInput("Event elapsed time is ahead of the server clock")
    return ProductEvent(
        schema_version=1,
        event_id=event.event_id,
        event_name=event.event_name,
        actor_id=claims.actor_id,
        channel="mini_app",
        occurred_at=occurred_at,
    )

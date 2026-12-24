from datetime import datetime
from typing import Protocol

from server.application.events import SessionClaims, SessionGrant
from server.domain.activation import ActivationPeriod, ActivationTotals, EventCounts
from server.domain.events import ProductEvent


class EventPublisher(Protocol):
    async def publish(self, event: ProductEvent) -> None: ...


class ActivationReader(Protocol):
    async def totals(self, period: ActivationPeriod, as_of: datetime) -> ActivationTotals: ...

    async def registration_activity(
        self, period: ActivationPeriod, as_of: datetime
    ) -> EventCounts: ...


class BrowserIdentity(Protocol):
    async def issue_session(self, init_data: str | None, now: datetime) -> SessionGrant: ...

    async def issue_account_session(
        self, token: str | None, version: str | None, user_id: int, now: datetime
    ) -> SessionGrant: ...

    def read_session(self, token: str | None, now: datetime) -> SessionClaims: ...

    async def require_administrator(
        self, token: str | None, version: str | None, now: datetime
    ) -> None: ...

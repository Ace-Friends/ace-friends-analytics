from datetime import UTC, datetime
from hmac import compare_digest
from typing import Annotated

from fastapi import Depends, Header, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import SecretStr

from server.application.ports import ActivationReader, BrowserIdentity, EventPublisher
from server.core.config import settings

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


def require_service_token(
    credentials: HTTPAuthorizationCredentials | None, token: SecretStr
) -> None:
    if credentials is None or not compare_digest(
        credentials.credentials.encode(), token.get_secret_value().encode()
    ):
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            "Invalid service credentials",
            headers={"WWW-Authenticate": "Bearer"},
        )


def get_event_publisher(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(ingestion_auth)],
) -> EventPublisher:
    publisher: EventPublisher | None = request.app.state.publisher
    token = settings.ingestion_token
    if token is None or publisher is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Event ingestion is disabled")

    require_service_token(credentials, token)
    return publisher


def get_identity(request: Request) -> BrowserIdentity:
    identity: BrowserIdentity = request.app.state.identity
    return identity


async def get_browser_reader(
    request: Request,
    access_token: Annotated[str | None, Header(alias="X-Access-Token")] = None,
    token_version: Annotated[str | None, Header(alias="X-Token-Version")] = None,
) -> ActivationReader:
    await get_identity(request).require_administrator(
        access_token, token_version, datetime.now(UTC)
    )
    reader: ActivationReader | None = request.app.state.reader
    if reader is None:
        raise HTTPException(503, "Reports are disabled")
    return reader


def get_internal_reader(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(report_auth)],
) -> ActivationReader:
    reader: ActivationReader | None = request.app.state.reader
    token = settings.report_token
    if token is None or reader is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Reports are disabled")
    require_service_token(credentials, token)
    return reader

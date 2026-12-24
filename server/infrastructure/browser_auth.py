from datetime import datetime

from server.application.errors import AccessDenied, InvalidCredentials, ServiceUnavailable
from server.application.events import SessionGrant
from server.core.config import settings
from server.infrastructure.auth import verify_with_auth
from server.infrastructure.identity import telegram_identity, validate_admin_claims
from server.infrastructure.sessions import read_session as read_session
from server.infrastructure.sessions import session_key, sign_session


async def issue_session(init_data: str | None, now: datetime) -> SessionGrant:
    key = session_key()
    if not init_data:
        raise InvalidCredentials("Telegram init data is required")
    telegram_id = telegram_identity(init_data, now)
    await verify_with_auth("/telegram/verify", {"X-Telegram-Init-Data": init_data}, {})
    return sign_session(f"tg_{telegram_id}", now, key)


async def issue_account_session(
    token: str | None, version: str | None, user_id: int, now: datetime
) -> SessionGrant:
    key = session_key()
    if not token or len(token) > 16384 or not version or len(version) > 64:
        raise InvalidCredentials("User access token and version are required")
    service_token = settings.auth_service_token
    if service_token is None:
        raise ServiceUnavailable("Account analytics sessions are disabled")

    user = await verify_with_auth(
        "/jwt/verify",
        {"X-Access-Token": service_token.get_secret_value()},
        {"access_token": token, "token_version": version},
        require_admin=False,
    )
    verified_user_id = user.get("user_id")
    if type(verified_user_id) is not int or verified_user_id != user_id:
        raise AccessDenied("Analytics session account does not match the profile")
    if user.get("is_blocked") is not False:
        raise AccessDenied("Account access is restricted")
    return sign_session(f"user_{verified_user_id}", now, key)


async def require_administrator(token: str | None, version: str | None, now: datetime) -> None:
    if not token or len(token) > 16384 or not version:
        raise InvalidCredentials("User access token and version are required")
    if version != "ADMIN_V1":
        raise AccessDenied("Administrator access is required")
    service_token = settings.auth_service_token
    if service_token is None:
        raise ServiceUnavailable("Administrator authentication is disabled")
    await verify_with_auth(
        "/jwt/verify",
        {"X-Access-Token": service_token.get_secret_value()},
        {"access_token": token, "token_version": version},
    )
    validate_admin_claims(token, now)

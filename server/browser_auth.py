"""Browser identities verified by Auth; no service credentials are given to browsers."""

import asyncio
import base64
import hashlib
import hmac
import json
import math
import urllib.error
import urllib.request
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal
from urllib.parse import parse_qsl
from uuid import UUID, uuid4

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from server.core.config import settings

SESSION_TTL_MS = 2 * 60 * 60 * 1000
INIT_DATA_MAX_AGE_SECONDS = 5 * 60
CLOCK_SKEW_SECONDS = 30


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: object,
        code: int,
        msg: str,
        headers: object,
        newurl: str,
    ) -> None:
        return None


def _post_auth(path: str, headers: dict[str, str], body: dict[str, str]) -> None:
    if settings.auth_api_url is None:
        raise HTTPException(503, "Browser authentication is disabled")
    request = urllib.request.Request(
        settings.auth_api_url.rstrip("/") + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", **headers},
        method="POST",
    )
    # A redirect must never forward a user credential or our service credential.
    opener = urllib.request.build_opener(NoRedirect(), urllib.request.ProxyHandler({}))
    try:
        with opener.open(request, timeout=5) as response:
            payload = json.loads(response.read(4097))
            if (
                response.status != 200
                or not isinstance(payload, dict)
                or not payload.get("message")
            ):
                raise HTTPException(503, "Invalid authentication service response")
            if path == "/jwt/verify":
                role = payload.get("role")
                if type(role) is not int or role != 3 or payload.get("is_blocked") is not False:
                    raise HTTPException(403, "Administrator access is required")
    except urllib.error.HTTPError as error:
        # On /jwt/verify, 401 concerns the server's service credential, not the JWT.
        if error.code in (400, 403, 422) or (error.code == 401 and path == "/telegram/verify"):
            raise HTTPException(401, "Invalid or expired user credentials") from None
        raise HTTPException(503, "Authentication service is unavailable") from None
    except (OSError, ValueError) as error:
        raise HTTPException(503, "Authentication service is unavailable") from error


async def verify_with_auth(path: str, headers: dict[str, str], body: dict[str, str]) -> None:
    await asyncio.to_thread(_post_auth, path, headers, body)


def _unique_object(pairs: Iterable[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate field")
        result[key] = value
    return result


def _decode_object(value: str) -> dict[str, object]:
    obj: object = json.loads(value, object_pairs_hook=_unique_object)
    if not isinstance(obj, dict):
        raise ValueError("Expected an object")
    return obj


def _telegram_identity(init_data: str, now: datetime) -> int:
    try:
        if not 1 <= len(init_data) <= 16384:
            raise ValueError("Invalid size")
        if init_data.lstrip().startswith("{"):
            data = _decode_object(init_data)
        else:
            data = _unique_object(
                parse_qsl(
                    init_data,
                    keep_blank_values=True,
                    strict_parsing=True,
                    max_num_fields=32,
                )
            )
        user = data.get("user")
        if isinstance(user, str):
            user = _decode_object(user)
        if not isinstance(user, dict):
            raise ValueError("Missing user")
        telegram_id = user.get("id")
        if type(telegram_id) is not int or not 0 < telegram_id < 2**63:
            raise ValueError("Invalid identity")
        auth_date = data.get("auth_date")
        if not isinstance(auth_date, (str, int)) or isinstance(auth_date, bool):
            raise ValueError("Invalid auth date")
        issued_at = int(auth_date)
        age = now.timestamp() - issued_at
        if not -CLOCK_SKEW_SECONDS <= age <= INIT_DATA_MAX_AGE_SECONDS:
            raise ValueError("Expired init data")
        return telegram_id
    except (ValueError, TypeError, OverflowError):
        raise HTTPException(401, "Invalid or expired Telegram init data") from None


class SessionClaims(BaseModel):
    model_config = ConfigDict(extra="forbid")
    actor_id: str = Field(pattern=r"^tg_[1-9][0-9]{0,18}$")
    issued_at_ms: int = Field(strict=True, ge=0)
    session_id: UUID


class SessionGrant(BaseModel):
    session_token: str
    issued_at: datetime
    expires_at: datetime


def _encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode().rstrip("=")


def _decode(value: str) -> bytes:
    return base64.b64decode(value + "=" * (-len(value) % 4), altchars=b"-_", validate=True)


def _session_key() -> bytes:
    secret = settings.session_secret
    if secret is None or len(secret.get_secret_value()) < 32:
        raise HTTPException(503, "Analytics sessions are disabled")
    return secret.get_secret_value().encode()


async def issue_session(init_data: str | None, now: datetime) -> SessionGrant:
    key = _session_key()
    if not init_data:
        raise HTTPException(401, "Telegram init data is required")
    telegram_id = _telegram_identity(init_data, now)
    await verify_with_auth("/telegram/verify", {"X-Telegram-Init-Data": init_data}, {})
    claims = SessionClaims(
        actor_id=f"tg_{telegram_id}", issued_at_ms=int(now.timestamp() * 1000), session_id=uuid4()
    )
    payload = _encode(claims.model_dump_json().encode())
    signature = _encode(hmac.digest(key, ("analytics-v1." + payload).encode(), hashlib.sha256))
    issued_at = datetime.fromtimestamp(claims.issued_at_ms / 1000, UTC)
    return SessionGrant(
        session_token=payload + "." + signature,
        issued_at=issued_at,
        expires_at=issued_at + timedelta(milliseconds=SESSION_TTL_MS),
    )


def read_session(token: str | None, now: datetime) -> SessionClaims:
    key = _session_key()
    if not token or len(token) > 2048:
        raise HTTPException(401, "Analytics session is required")
    try:
        payload, signature = token.split(".")
        expected = hmac.digest(key, ("analytics-v1." + payload).encode(), hashlib.sha256)
        if not hmac.compare_digest(_decode(signature), expected):
            raise ValueError("Invalid signature")
        claims = SessionClaims.model_validate_json(_decode(payload))
        age_ms = now.timestamp() * 1000 - claims.issued_at_ms
        if not 0 <= age_ms < SESSION_TTL_MS:
            raise ValueError("Expired session")
        return claims
    except (ValueError, ValidationError):
        raise HTTPException(401, "Invalid or expired analytics session") from None


class BrowserEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: UUID
    event_name: Literal["app_opened", "onboarding_started"]
    elapsed_ms: Annotated[int, Field(strict=True, ge=0, lt=SESSION_TTL_MS)]


async def require_administrator(token: str | None, version: str | None, now: datetime) -> None:
    if not token or len(token) > 16384 or not version:
        raise HTTPException(401, "User access token and version are required")
    if version != "ADMIN_V1":
        raise HTTPException(403, "Administrator access is required")
    service_token = settings.auth_service_token
    if service_token is None:
        raise HTTPException(503, "Administrator authentication is disabled")
    await verify_with_auth(
        "/jwt/verify",
        {"X-Access-Token": service_token.get_secret_value()},
        {"access_token": token, "token_version": version},
    )
    # Decode claims only after Auth has verified this exact JWT and version.
    try:
        _, encoded, _ = token.split(".")
        claims = _decode_object(_decode(encoded).decode())
        exp = claims.get("exp")
        if (
            not isinstance(exp, (int, float))
            or isinstance(exp, bool)
            or not math.isfinite(exp)
            or exp <= now.timestamp()
        ):
            raise ValueError("Expired token")
        if claims.get("token_type") != "ACCESS" or claims.get("token_version") != "ADMIN_V1":
            raise ValueError("Wrong token purpose")
        user_id = claims.get("user_id")
        if type(user_id) is not int or user_id <= 0:
            raise ValueError("Invalid subject")
        if type(claims.get("user_role")) is not int or claims["user_role"] != 3:
            raise HTTPException(403, "Administrator access is required")
    except (ValueError, TypeError, UnicodeError):
        raise HTTPException(401, "Invalid or expired administrator token") from None

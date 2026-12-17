import base64
import hashlib
import hmac
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from pydantic import ValidationError

from server.application.errors import InvalidCredentials, ServiceUnavailable
from server.application.events import SESSION_TTL_MS, SessionClaims, SessionGrant
from server.core.config import settings
from server.infrastructure.identity import decode_base64


def _encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode().rstrip("=")


def session_key() -> bytes:
    secret = settings.session_secret
    if secret is None or len(secret.get_secret_value()) < 32:
        raise ServiceUnavailable("Analytics sessions are disabled")
    return secret.get_secret_value().encode()


def sign_session(telegram_id: int, now: datetime, key: bytes) -> SessionGrant:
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
    key = session_key()
    if not token or len(token) > 2048:
        raise InvalidCredentials("Analytics session is required")
    try:
        payload, signature = token.split(".")
        expected = hmac.digest(key, ("analytics-v1." + payload).encode(), hashlib.sha256)
        if not hmac.compare_digest(decode_base64(signature), expected):
            raise ValueError("Invalid signature")
        claims = SessionClaims.model_validate_json(decode_base64(payload))
        age_ms = now.timestamp() * 1000 - claims.issued_at_ms
        if not 0 <= age_ms < SESSION_TTL_MS:
            raise ValueError("Expired session")
        return claims
    except (ValueError, ValidationError):
        raise InvalidCredentials("Invalid or expired analytics session") from None

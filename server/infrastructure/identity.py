import base64
import json
import math
from collections.abc import Iterable
from datetime import datetime
from typing import cast
from urllib.parse import parse_qsl

from server.application.errors import AccessDenied, InvalidCredentials

INIT_DATA_MAX_AGE_SECONDS = 5 * 60
CLOCK_SKEW_SECONDS = 30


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
    return cast(dict[str, object], obj)


def telegram_identity(init_data: str, now: datetime) -> int:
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
        telegram_id = cast(dict[str, object], user).get("id")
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
        raise InvalidCredentials("Invalid or expired Telegram init data") from None


def decode_base64(value: str) -> bytes:
    return base64.b64decode(value + "=" * (-len(value) % 4), altchars=b"-_", validate=True)


def validate_admin_claims(token: str, now: datetime) -> None:
    # Decode claims only after Auth has verified this exact JWT and version.
    try:
        _, encoded, _ = token.split(".")
        claims = _decode_object(decode_base64(encoded).decode())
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
            raise AccessDenied("Administrator access is required")
    except (ValueError, TypeError, UnicodeError):
        raise InvalidCredentials("Invalid or expired administrator token") from None

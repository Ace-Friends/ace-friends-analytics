import asyncio
import json
import urllib.error
import urllib.request
from typing import cast

from server.application.errors import AccessDenied, InvalidCredentials, ServiceUnavailable
from server.core.config import settings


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


def _post_auth(
    path: str, headers: dict[str, str], body: dict[str, str], *, require_admin: bool = True
) -> dict[str, object]:
    if settings.auth_api_url is None:
        raise ServiceUnavailable("Browser authentication is disabled")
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
            raw: object = json.loads(response.read(4097))
            if not isinstance(raw, dict):
                raise ServiceUnavailable("Invalid authentication service response")
            payload = cast(dict[str, object], raw)
            if response.status != 200 or not payload.get("message"):
                raise ServiceUnavailable("Invalid authentication service response")
            if path == "/jwt/verify" and require_admin:
                role = payload.get("role")
                if type(role) is not int or role != 3 or payload.get("is_blocked") is not False:
                    raise AccessDenied("Administrator access is required")
            return payload
    except urllib.error.HTTPError as error:
        # On /jwt/verify, 401 concerns the server's service credential, not the JWT.
        if error.code in (400, 403, 422) or (error.code == 401 and path == "/telegram/verify"):
            raise InvalidCredentials("Invalid or expired user credentials") from None
        raise ServiceUnavailable("Authentication service is unavailable") from None
    except (OSError, ValueError) as error:
        raise ServiceUnavailable("Authentication service is unavailable") from error


async def verify_with_auth(
    path: str, headers: dict[str, str], body: dict[str, str], *, require_admin: bool = True
) -> dict[str, object]:
    return await asyncio.to_thread(_post_auth, path, headers, body, require_admin=require_admin)

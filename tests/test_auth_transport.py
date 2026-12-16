import io
import json
import urllib.error
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi import HTTPException

from server import browser_auth
from server.core.config import settings


class Reply(io.BytesIO):
    status = 200


@pytest.fixture
def upstream(monkeypatch):
    monkeypatch.setattr(settings, "auth_api_url", "http://auth.test")
    opener = SimpleNamespace(open=Mock(return_value=Reply(b'{"message":"valid","role":3,"is_blocked":false}')))
    monkeypatch.setattr(browser_auth.urllib.request, "build_opener", Mock(return_value=opener))
    return opener


def test_auth_contract_sends_service_token_separately_from_user_token(upstream):
    browser_auth._post_auth(
        "/jwt/verify",
        {"X-Access-Token": "server-only-token"},
        {"access_token": "user-jwt", "token_version": "ADMIN_V1"},
    )
    request = upstream.open.call_args.args[0]
    assert request.full_url == "http://auth.test/jwt/verify"
    assert request.get_header("X-access-token") == "server-only-token"
    assert json.loads(request.data) == {"access_token": "user-jwt", "token_version": "ADMIN_V1"}
    assert upstream.open.call_args.kwargs["timeout"] == 5


@pytest.mark.parametrize(
    "path,code,expected",
    [
        ("/telegram/verify", 401, 401),
        ("/telegram/verify", 400, 401),
        ("/telegram/verify", 403, 401),
        ("/jwt/verify", 401, 503),
        ("/jwt/verify", 403, 401),
        ("/jwt/verify", 422, 401),
        ("/jwt/verify", 302, 503),
        ("/jwt/verify", 500, 503),
    ],
)
def test_upstream_rejections_and_configuration_errors_fail_closed(upstream, path, code, expected):
    upstream.open.side_effect = urllib.error.HTTPError(
        "http://auth.test", code, "private", {}, None
    )
    with pytest.raises(HTTPException) as exc:
        browser_auth._post_auth(path, {}, {})
    assert exc.value.status_code == expected
    assert "private" not in exc.value.detail


@pytest.mark.parametrize("body", [b"not JSON", b"{}", b"[]", b'{"message":false}'])
def test_malformed_success_is_not_authentication(upstream, body):
    upstream.open.return_value = Reply(body)
    with pytest.raises(HTTPException) as exc:
        browser_auth._post_auth("/jwt/verify", {}, {})
    assert exc.value.status_code == 503


def test_upstream_timeout_is_service_error(upstream):
    upstream.open.side_effect = TimeoutError("private address")
    with pytest.raises(HTTPException) as exc:
        browser_auth._post_auth("/jwt/verify", {}, {})
    assert exc.value.status_code == 503


def test_redirect_handler_does_not_forward_credentials():
    assert (
        browser_auth.NoRedirect().redirect_request(
            None, None, 302, "redirect", {}, "https://different-host.test"
        )
        is None
    )


@pytest.mark.parametrize("role,blocked", [(2, False), (3, True), (None, False), (3, None)])
def test_report_requires_current_unblocked_admin_role(upstream, role, blocked):
    upstream.open.return_value = Reply(
        json.dumps({"message": "valid", "role": role, "is_blocked": blocked}).encode()
    )
    with pytest.raises(HTTPException) as exc:
        browser_auth._post_auth("/jwt/verify", {}, {})
    assert exc.value.status_code == 403

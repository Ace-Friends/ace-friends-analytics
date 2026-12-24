import base64
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import urlencode
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from server.application.errors import InvalidCredentials, ServiceUnavailable
from server.core.config import settings
from server.infrastructure import browser_auth
from server.infrastructure.activation import ClickHouseActivationReader
from server.infrastructure.publisher import KafkaPublisher
from server.infrastructure.sessions import read_session
from server.main import app


def launch(when=None, user_id=123):
    return urlencode(
        {
            "auth_date": int((when or datetime.now(UTC)).timestamp()),
            "user": json.dumps({"id": user_id, "first_name": "Test"}),
            "hash": "verified-by-auth-in-tests",
        }
    )


def jwt(**changes):
    payload = {
        "user_id": 1,
        "user_role": 3,
        "token_type": "ACCESS",
        "token_version": "ADMIN_V1",
        "exp": int((datetime.now(UTC) + timedelta(hours=1)).timestamp()),
    } | changes
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return "header." + encoded + ".signature"


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(settings, "kafka_bootstrap_servers", None)
    monkeypatch.setattr(settings, "clickhouse_host", None)
    monkeypatch.setattr(settings, "session_secret", SecretStr("test-session-secret-" * 3))
    monkeypatch.setattr(settings, "auth_service_token", SecretStr("test-auth-service-token"))
    monkeypatch.setattr(settings, "auth_api_url", "http://auth.test")
    monkeypatch.setattr(browser_auth, "verify_with_auth", AsyncMock())
    with TestClient(app) as client:
        app.state.producer = SimpleNamespace(send_and_wait=AsyncMock())
        app.state.report_database = SimpleNamespace(
            query=AsyncMock(return_value=SimpleNamespace(result_rows=[(2, 1, 1, 0)]))
        )
        app.state.publisher = KafkaPublisher(app.state.producer, settings.kafka_topic)
        app.state.reader = ClickHouseActivationReader(app.state.report_database)
        yield client


def session(client, init=None):
    response = client.post(
        "/api/v1/telegram/analytics/session", headers={"X-Telegram-Init-Data": init or launch()}
    )
    assert response.status_code == 200, response.text
    return response.json()["session_token"]


def test_preregistration_session_binds_identity_and_time(client):
    token = session(client)
    browser_auth.verify_with_auth.assert_awaited_once()
    event = {"event_id": str(uuid4()), "event_name": "app_opened", "elapsed_ms": 0}
    for _ in range(2):
        response = client.post("/api/v1/events", json=event, headers={"X-Analytics-Session": token})
        assert response.status_code == 202
    calls = app.state.producer.send_and_wait.call_args_list
    assert calls[0].kwargs["key"] == b"tg_123"
    assert calls[0].kwargs["value"] == calls[1].kwargs["value"]
    stored = json.loads(calls[0].kwargs["value"])
    assert stored["actor_id"] == "tg_123" and stored["channel"] == "mini_app"
    assert "test-auth-service-token" not in token


@pytest.mark.parametrize(
    "body",
    [
        {"event_name": "profile_completed"},
        {"actor_id": "another-user"},
        {"channel": "bot"},
        {"occurred_at": "2025-10-01T00:00:00Z"},
        {"elapsed_ms": True},
        {"elapsed_ms": -1},
        {"elapsed_ms": 7200000},
    ],
)
def test_browser_cannot_complete_profile_or_forge_identity_and_clock(client, body):
    token = session(client)
    event = {"event_id": str(uuid4()), "event_name": "app_opened", "elapsed_ms": 0} | body
    assert (
        client.post(
            "/api/v1/events", json=event, headers={"X-Analytics-Session": token}
        ).status_code
        == 422
    )
    app.state.producer.send_and_wait.assert_not_called()


def test_future_elapsed_time_is_rejected(client):
    token = session(client)
    event = {"event_id": str(uuid4()), "event_name": "app_opened", "elapsed_ms": 60000}
    assert (
        client.post(
            "/api/v1/events", json=event, headers={"X-Analytics-Session": token}
        ).status_code
        == 422
    )


def test_both_browser_events_supported(client):
    token = session(client)
    for name in ["app_opened", "onboarding_started"]:
        assert (
            client.post(
                "/api/v1/events",
                json={"event_id": str(uuid4()), "event_name": name, "elapsed_ms": 0},
                headers={"X-Analytics-Session": token},
            ).status_code
            == 202
        )


@pytest.mark.parametrize(
    "init",
    [
        "",
        "garbage",
        launch(datetime.now(UTC) - timedelta(minutes=6)),
        launch(datetime.now(UTC) + timedelta(minutes=2)),
        launch(user_id=-1),
        launch(user_id=True),
        launch() + "&auth_date=1",
    ],
)
def test_invalid_telegram_launch_rejected_before_upstream(client, init):
    assert (
        client.post(
            "/api/v1/telegram/analytics/session", headers={"X-Telegram-Init-Data": init}
        ).status_code
        == 401
    )
    browser_auth.verify_with_auth.assert_not_awaited()


def test_auth_rejecting_signature_prevents_session(client):
    browser_auth.verify_with_auth.side_effect = InvalidCredentials("Invalid signature")
    assert (
        client.post(
            "/api/v1/telegram/analytics/session", headers={"X-Telegram-Init-Data": launch()}
        ).status_code
        == 401
    )


def test_auth_outage_does_not_issue_session(client):
    browser_auth.verify_with_auth.side_effect = ServiceUnavailable("Auth unavailable")
    assert (
        client.post(
            "/api/v1/telegram/analytics/session", headers={"X-Telegram-Init-Data": launch()}
        ).status_code
        == 503
    )


def test_session_tampering_and_missing_session(client):
    token = session(client)
    payload, signature = token.split(".")
    modified = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    modified["actor_id"] = "tg_999"
    new_payload = base64.urlsafe_b64encode(json.dumps(modified).encode()).decode().rstrip("=")
    event = {"event_id": str(uuid4()), "event_name": "app_opened", "elapsed_ms": 0}
    for headers in [
        {},
        {"X-Analytics-Session": new_payload + "." + signature},
        {"X-Analytics-Session": "bad"},
        {"X-Analytics-Session": token + "x"},
    ]:
        assert client.post("/api/v1/events", json=event, headers=headers).status_code == 401
    app.state.producer.send_and_wait.assert_not_called()


def test_session_expiration(client):
    token = session(client)
    claims = read_session(token, datetime.now(UTC))
    expiry = datetime.fromtimestamp(claims.issued_at_ms / 1000, UTC) + timedelta(hours=2)
    with pytest.raises(InvalidCredentials):
        read_session(token, expiry)


def test_admin_report_accepts_user_jwt_only_after_auth_verifies(client):
    token = jwt()
    response = client.get(
        "/api/v1/reports/activation?from=2025-10-01&to=2025-10-01",
        headers={"X-Access-Token": token, "X-Token-Version": "ADMIN_V1"},
    )
    assert response.status_code == 200
    assert response.json()["counts"] == {"opened": 2, "started": 1, "completed": 1}
    browser_auth.verify_with_auth.assert_awaited_once_with(
        "/jwt/verify",
        {"X-Access-Token": "test-auth-service-token"},
        {"access_token": token, "token_version": "ADMIN_V1"},
    )


@pytest.mark.parametrize(
    "claims,code",
    [
        ({"user_role": 0}, 403),
        ({"user_role": 1}, 403),
        ({"user_role": True}, 403),
        ({"token_type": "REFRESH"}, 401),
        ({"token_version": "USER_V1"}, 401),
        ({"user_id": False}, 401),
        ({"exp": 0}, 401),
    ],
)
def test_non_admin_or_wrong_purpose_cannot_read_report(client, claims, code):
    response = client.get(
        "/api/v1/reports/activation?from=2025-10-01&to=2025-10-01",
        headers={"X-Access-Token": jwt(**claims), "X-Token-Version": "ADMIN_V1"},
    )
    assert response.status_code == code
    app.state.report_database.query.assert_not_called()


def test_forged_admin_claims_are_not_trusted(client):
    browser_auth.verify_with_auth.side_effect = InvalidCredentials("Invalid JWT signature")
    response = client.get(
        "/api/v1/reports/activation?from=2025-10-01&to=2025-10-01",
        headers={"X-Access-Token": jwt(), "X-Token-Version": "ADMIN_V1"},
    )
    assert response.status_code == 401
    app.state.report_database.query.assert_not_called()


@pytest.mark.parametrize(
    "headers,code",
    [
        ({}, 401),
        ({"Authorization": "Bearer test-report-token"}, 401),
        ({"X-Access-Token": jwt(), "X-Token-Version": "USER_V1"}, 403),
    ],
)
def test_user_report_requires_admin_headers_not_service_token(client, headers, code):
    assert (
        client.get(
            "/api/v1/reports/activation?from=2025-10-01&to=2025-10-01", headers=headers
        ).status_code
        == code
    )
    browser_auth.verify_with_auth.assert_not_awaited()


def test_disabled_browser_sessions_fail_closed(client, monkeypatch):
    monkeypatch.setattr(settings, "session_secret", None)
    assert (
        client.post(
            "/api/v1/telegram/analytics/session", headers={"X-Telegram-Init-Data": launch()}
        ).status_code
        == 503
    )


def test_account_opening_uses_verified_user_id_without_a_second_auth_check(client):
    browser_auth.verify_with_auth.return_value = {"user_id": 42, "is_blocked": False}
    grant = client.post(
        "/api/v1/telegram/analytics/session",
        json={"user_id": 42},
        headers={"X-Access-Token": "account-token", "X-Token-Version": "USER_V1"},
    )
    assert grant.status_code == 200
    browser_auth.verify_with_auth.assert_awaited_once_with(
        "/jwt/verify",
        {"X-Access-Token": "test-auth-service-token"},
        {"access_token": "account-token", "token_version": "USER_V1"},
        require_admin=False,
    )

    headers = {"X-Analytics-Session": grant.json()["session_token"]}
    event = {"event_id": str(uuid4()), "event_name": "registered_app_opened", "elapsed_ms": 0}
    assert client.post("/api/v1/events", json=event, headers=headers).status_code == 202
    assert client.post("/api/v1/events", json=event, headers=headers).status_code == 202
    for call in app.state.producer.send_and_wait.call_args_list:
        assert call.kwargs["key"] == b"user_42"
        assert json.loads(call.kwargs["value"])["actor_id"] == "user_42"
    browser_auth.verify_with_auth.assert_awaited_once()

    assert (
        client.post(
            "/api/v1/events", json=event | {"event_name": "onboarding_started"}, headers=headers
        ).status_code
        == 422
    )


@pytest.mark.parametrize(
    "verified,requested_user_id",
    [({"user_id": 42, "is_blocked": False}, 43), ({"user_id": 42, "is_blocked": True}, 42)],
)
def test_account_session_requires_matching_unblocked_identity(client, verified, requested_user_id):
    browser_auth.verify_with_auth.return_value = verified
    response = client.post(
        "/api/v1/telegram/analytics/session",
        json={"user_id": requested_user_id},
        headers={"X-Access-Token": "account-token", "X-Token-Version": "USER_V1"},
    )
    assert response.status_code == 403
    assert "session_token" not in response.json()


def test_telegram_session_cannot_claim_a_registered_opening(client):
    token = session(client)
    event = {"event_id": str(uuid4()), "event_name": "registered_app_opened", "elapsed_ms": 0}
    response = client.post("/api/v1/events", json=event, headers={"X-Analytics-Session": token})
    assert response.status_code == 422
    app.state.producer.send_and_wait.assert_not_awaited()

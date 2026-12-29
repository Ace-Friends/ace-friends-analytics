"""Exercise HTTP -> Kafka -> consumer -> ClickHouse -> report in isolated resources."""

import asyncio
import os
from contextlib import suppress
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from clickhouse_connect import get_async_client

from server.consumer import consume
from server.core.config import settings
from server.main import app

HOST = os.getenv("ANALYTICS_TEST_CLICKHOUSE_HOST")
KAFKA = os.getenv("ANALYTICS_TEST_KAFKA_BOOTSTRAP_SERVERS")
pytestmark = pytest.mark.skipif(not HOST or not KAFKA, reason="Set test ClickHouse and Kafka hosts")


@pytest.mark.parametrize("browser", [False, True])
def test_full_pipeline_and_rejected_partition_key(monkeypatch, browser):
    suffix = uuid4().hex
    database_name = "test_pipeline_" + suffix
    topic = "test.activation." + suffix
    monkeypatch.setattr(settings, "kafka_bootstrap_servers", KAFKA)
    monkeypatch.setattr(settings, "kafka_topic", topic)
    monkeypatch.setattr(settings, "kafka_group_id", "test-" + suffix)
    monkeypatch.setattr(settings, "clickhouse_host", HOST)
    monkeypatch.setattr(settings, "clickhouse_port", 8123)
    monkeypatch.setattr(settings, "clickhouse_database", database_name)
    from pydantic import SecretStr

    monkeypatch.setattr(
        settings,
        "clickhouse_password",
        SecretStr(os.getenv("ANALYTICS_TEST_CLICKHOUSE_PASSWORD", "analytics-local")),
    )

    if browser:
        from unittest.mock import AsyncMock

        from server.infrastructure import browser_auth

        monkeypatch.setattr(browser_auth, "verify_with_auth", AsyncMock())
        monkeypatch.setattr(settings, "session_secret", SecretStr("pipeline-session-secret-" * 3))
        monkeypatch.setattr(settings, "auth_service_token", SecretStr("test-auth-service-token"))

    async def scenario():
        admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA)
        await admin.start()
        try:
            await admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
            async with await get_async_client(
                host=HOST,
                username="analytics",
                password=settings.clickhouse_password.get_secret_value(),
            ) as database:
                await database.command(f"CREATE DATABASE {database_name}")
                try:
                    for statement in Path("db/001_product_events.sql").read_text().split(";"):
                        if statement.strip():
                            await database.command(
                                statement.replace(
                                    "product_events", f"{database_name}.product_events"
                                ).replace("rejected_events", f"{database_name}.rejected_events")
                            )
                    worker = asyncio.create_task(consume())
                    try:
                        async with app.router.lifespan_context(app):
                            async with httpx.AsyncClient(
                                transport=httpx.ASGITransport(app=app), base_url="http://test"
                            ) as client:
                                events = [
                                    {
                                        "schema_version": 1,
                                        "event_id": str(uuid4()),
                                        "event_name": stage,
                                        "actor_id": "pipeline-user",
                                        "channel": "mini_app",
                                        "occurred_at": "2025-10-01T00:00:00Z",
                                    }
                                    for stage in [
                                        "app_opened",
                                        "onboarding_started",
                                        "profile_completed",
                                    ]
                                ]
                                report_url = (
                                    "/internal/v1/reports/activation?from=2025-10-01&to=2025-10-01"
                                )
                                report_headers = {"Authorization": "Bearer test-report-token"}
                                if browser:
                                    import base64
                                    import json
                                    from datetime import UTC, datetime, timedelta
                                    from urllib.parse import urlencode
                                    from zoneinfo import ZoneInfo

                                    now = datetime.now(UTC)
                                    init_data = urlencode(
                                        {
                                            "user": json.dumps({"id": 123}),
                                            "auth_date": int(now.timestamp()),
                                        }
                                    )
                                    grant_response = await client.post(
                                        "/api/v1/telegram/analytics/session",
                                        headers={"X-Telegram-Init-Data": init_data},
                                    )
                                    assert grant_response.status_code == 200
                                    grant = grant_response.json()
                                    for payload in events:
                                        payload["actor_id"] = "tg_123"
                                        payload["occurred_at"] = grant["issued_at"]
                                    for payload in [events[0], events[0], events[1]]:
                                        accepted = await client.post(
                                            "/api/v1/events",
                                            json={
                                                "event_id": payload["event_id"],
                                                "event_name": payload["event_name"],
                                                "elapsed_ms": 0,
                                            },
                                            headers={"X-Analytics-Session": grant["session_token"]},
                                        )
                                        assert accepted.status_code == 202
                                    claims = {
                                        "user_id": 1,
                                        "user_role": 3,
                                        "token_type": "ACCESS",
                                        "token_version": "ADMIN_V1",
                                        "exp": int((now + timedelta(hours=1)).timestamp()),
                                    }
                                    encoded = (
                                        base64.urlsafe_b64encode(json.dumps(claims).encode())
                                        .decode()
                                        .rstrip("=")
                                    )
                                    report_headers = {
                                        "X-Access-Token": "header." + encoded + ".sig",
                                        "X-Token-Version": "ADMIN_V1",
                                    }
                                    day = (
                                        datetime.fromisoformat(
                                            grant["issued_at"].replace("Z", "+00:00")
                                        )
                                        .astimezone(ZoneInfo("Europe/Moscow"))
                                        .date()
                                    )
                                    report_url = f"/api/v1/reports/activation?from={day}&to={day}"
                                for payload in [events[2]] if browser else [events[0], *events]:
                                    response = await client.post(
                                        "/internal/v1/events",
                                        json=payload,
                                        headers={"Authorization": "Bearer test-ingestion-token"},
                                    )
                                    assert response.status_code == 202
                                async with AIOKafkaProducer(bootstrap_servers=KAFKA) as producer:
                                    import json

                                    await producer.send_and_wait(
                                        topic,
                                        key=b"wrong-user",
                                        value=json.dumps(events[0]).encode(),
                                    )
                                for _ in range(100):
                                    if worker.done():
                                        worker.result()
                                    response = await client.get(
                                        report_url,
                                        headers=report_headers,
                                    )
                                    assert response.status_code == 200
                                    rejected = await database.query(
                                        f"SELECT count() FROM {database_name}.rejected_events FINAL"
                                    )
                                    if (
                                        response.json()["counts"]["completed"] == 1
                                        and rejected.result_rows[0][0] == 1
                                    ):
                                        break
                                    await asyncio.sleep(0.1)
                                else:
                                    pytest.fail("Consumer did not persist events within 10 seconds")
                                assert response.json()["counts"] == {
                                    "opened": 1,
                                    "started": 1,
                                    "completed": 1,
                                }
                                counts = await database.query(
                                    f"SELECT count() FROM {database_name}.product_events"
                                )
                                assert counts.result_rows[0][0] == 3
                                if not browser:
                                    await check_profile_modes(client, report_headers)
                    finally:
                        worker.cancel()
                        with suppress(asyncio.CancelledError):
                            await worker
                finally:
                    await database.command(f"DROP DATABASE {database_name} SYNC")
        finally:
            await admin.delete_topics([topic])
            await admin.close()

    asyncio.run(scenario())


async def check_profile_modes(client, report_headers):
    first = {
        "schema_version": 1,
        "event_name": "profile_completed",
        "channel": "backend",
        "actor_id": "user_55",
        "event_id": str(uuid4()),
        "occurred_at": "2025-09-01T00:00:00Z",
        "profile_id": 41,
        "search_type": "REAL_MEETING",
    }
    second = first | {
        "event_id": str(uuid4()),
        "occurred_at": "2025-10-01T00:00:00Z",
        "profile_id": 42,
        "search_type": "JUST_PLAY",
    }
    # Deliver the older registration last, with a retry of the second mode.
    for payload in (second, second, first):
        response = await client.post(
            "/internal/v1/events",
            json=payload,
            headers={"Authorization": "Bearer test-ingestion-token"},
        )
        assert response.status_code == 202

    url = "/internal/v1/reports/profile-modes?from=2025-10-01&to=2025-10-01"
    for _ in range(100):
        report = await client.get(url, headers=report_headers)
        assert report.status_code == 200
        data = report.json()
        if data["totals"]["secondModeUsers"] == 1:
            break
        await asyncio.sleep(0.1)
    else:
        pytest.fail("Second mode missing from profile report")
    assert data["totals"]["firstRegistrations"] == 0
    assert data["totals"]["createdProfiles"] == 1
    assert data["byMode"]["JUST_PLAY"]["secondModeUsers"] == 1
    assert data["byMode"]["REAL_MEETING"]["createdProfiles"] == 0

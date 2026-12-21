from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiokafka.errors import KafkaError
from clickhouse_connect.driver.exceptions import DatabaseError
from fastapi.testclient import TestClient

from server.core.config import settings
from server.domain.activation import WINDOW_DAYS
from server.domain.events import ProductEvent
from server.infrastructure.activation import ClickHouseActivationReader
from server.infrastructure.publisher import KafkaPublisher
from server.main import app

INGEST = {"Authorization": "Bearer test-ingestion-token"}
REPORT = {"Authorization": "Bearer test-report-token"}
URL = "/internal/v1/reports/activation?from=2025-10-01&to=2025-10-07"


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(settings, "kafka_bootstrap_servers", None)
    monkeypatch.setattr(settings, "clickhouse_host", None)
    with TestClient(app) as client:
        app.state.producer = SimpleNamespace(send_and_wait=AsyncMock())
        app.state.report_database = SimpleNamespace(
            query=AsyncMock(return_value=SimpleNamespace(result_rows=[(3, 2, 1, 0)]))
        )
        app.state.publisher = KafkaPublisher(app.state.producer, settings.kafka_topic)
        app.state.reader = ClickHouseActivationReader(app.state.report_database)
        yield client


def event(name="app_opened"):
    return {
        "schema_version": 1,
        "event_id": str(uuid4()),
        "event_name": name,
        "actor_id": "test-user",
        "channel": "mini_app",
        "occurred_at": "2025-10-01T00:00:00Z",
    }


@pytest.mark.parametrize("name", ["app_opened", "onboarding_started", "profile_completed"])
def test_ingestion_supports_each_stage(client, name):
    payload = event(name)
    response = client.post("/internal/v1/events", json=payload, headers=INGEST)
    assert response.status_code == 202
    assert response.json() == {"event_id": payload["event_id"]}
    call = app.state.producer.send_and_wait.call_args
    assert call.kwargs["key"] == b"test-user"
    assert ProductEvent.model_validate_json(call.kwargs["value"]).event_name == name


@pytest.mark.parametrize(
    "change",
    [
        {"event_name": "like_sent"},
        {"channel": "bot"},
        {"extra": "unsupported"},
        {"schema_version": 2},
        {"schema_version": True},
        {"actor_id": ""},
        {"occurred_at": "2025-10-01T00:00:00"},
        {"event_id": "invalid"},
    ],
)
def test_invalid_events_rejected(client, change):
    assert (
        client.post("/internal/v1/events", json=event() | change, headers=INGEST).status_code == 422
    )
    app.state.producer.send_and_wait.assert_not_called()


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong"}, REPORT])
def test_ingestion_requires_its_own_token(client, headers):
    assert client.post("/internal/v1/events", json=event(), headers=headers).status_code == 401


def test_ingestion_broker_failure(client):
    app.state.producer.send_and_wait.side_effect = KafkaError("test failure")
    assert client.post("/internal/v1/events", json=event(), headers=INGEST).status_code == 503


def test_report_response_contract(client):
    response = client.get(URL, headers=REPORT)
    assert response.status_code == 200
    data = response.json()
    assert data["from"] == "2025-10-01" and data["to"] == "2025-10-07"
    assert data["counts"] == {"opened": 3, "started": 2, "completed": 1}
    assert data["conversion"] == {
        "openToStart": 66.67,
        "startToComplete": 50.0,
        "openToComplete": 33.33,
    }
    assert data["status"] == "ready" and data["observingUsers"] == 0
    assert data["timezone"] == "Europe/Moscow" and data["windowDays"] == 7
    assert data["cohortBasis"] == "first_observed_app_opened"
    assert data["channel"] == "mini_app" and data["asOf"].endswith("Z")
    params = app.state.report_database.query.call_args.kwargs["parameters"]
    assert params["window_days"] == data["windowDays"] == WINDOW_DAYS
    assert params["period_start"].isoformat() == "2025-09-30T21:00:00+00:00"
    assert params["period_end"].isoformat() == "2025-10-07T21:00:00+00:00"


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong"}, INGEST])
def test_reports_require_separate_token(client, headers):
    assert client.get(URL, headers=headers).status_code == 401
    app.state.report_database.query.assert_not_called()


@pytest.mark.parametrize(
    "query",
    [
        "",
        "?from=bad&to=2025-10-01",
        "?from=2025-10-02&to=2025-10-01",
        "?from=2025-01-01&to=2026-01-02",
        "?from=0001-01-01&to=0001-01-01",
        "?from=9999-12-31&to=9999-12-31",
    ],
)
def test_report_period_validation(client, query):
    assert client.get("/internal/v1/reports/activation" + query, headers=REPORT).status_code == 422
    app.state.report_database.query.assert_not_called()


@pytest.mark.parametrize(
    "opened,started,completed,observing,status",
    [
        (0, 0, 0, 0, "no_data"),
        (2, 0, 0, 0, "ready"),
        (2, 1, 1, 1, "observing"),
    ],
)
def test_report_empty_and_observing(client, opened, started, completed, observing, status):
    app.state.report_database.query.return_value.result_rows = [
        (opened, started, completed, observing)
    ]
    data = client.get(URL, headers=REPORT).json()
    assert data["status"] == status and data["observingUsers"] == observing
    if not opened:
        assert all(value is None for value in data["conversion"].values())
    if not started:
        assert data["conversion"]["startToComplete"] is None


def test_report_unavailable_does_not_return_fake_zeros(client):
    app.state.report_database.query.side_effect = DatabaseError("private connection details")
    response = client.get(URL, headers=REPORT)
    assert response.status_code == 503
    assert "private" not in response.text and "counts" not in response.json()


def test_disabled_services(client, monkeypatch):
    monkeypatch.setattr(settings, "report_token", None)
    assert client.get(URL, headers=REPORT).status_code == 503
    monkeypatch.setattr(settings, "ingestion_token", None)
    assert client.post("/internal/v1/events", json=event(), headers=INGEST).status_code == 503


def test_swagger_separates_ingestion_and_report_credentials(client):
    schema = client.get("/openapi.json").json()
    paths = schema["paths"]
    assert paths["/internal/v1/events"]["post"]["security"] == [{"IngestionToken": []}]
    assert paths["/internal/v1/reports/activation"]["get"]["security"] == [{"ReportToken": []}]


def test_ready_requires_initialized_dependencies(client):
    app.state.producer = None
    assert client.get("/ready").status_code == 503
    assert client.get("/ping").status_code == 200


def test_ready_checks_topic_leaders_and_report_view(client, monkeypatch):
    monkeypatch.setattr(settings, "color", "green")
    monkeypatch.setattr(settings, "revision", "d" * 40)
    metadata = SimpleNamespace(
        partitions_for_topic=lambda _: {0, 1},
        available_partitions_for_topic=lambda _: {0, 1},
    )
    fetch = AsyncMock(return_value=metadata)
    app.state.producer.client = SimpleNamespace(fetch_all_metadata=fetch)
    response = client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {"status": "ready", "color": "green", "revision": "d" * 40}
    app.state.report_database.query.assert_awaited_once_with(
        "SELECT event_id FROM product_events LIMIT 0"
    )

    metadata.available_partitions_for_topic = lambda _: {1}
    assert client.get("/ready").status_code == 503
    metadata.partitions_for_topic = lambda _: None
    assert client.get("/ready").status_code == 503
    fetch.side_effect = KafkaError("private broker")
    assert client.get("/ready").status_code == 503


@pytest.mark.parametrize("error", [DatabaseError("private host"), TimeoutError()])
def test_ready_hides_database_failures(client, error):
    metadata = SimpleNamespace(
        partitions_for_topic=lambda _: {0},
        available_partitions_for_topic=lambda _: {0},
    )
    app.state.producer.client = SimpleNamespace(fetch_all_metadata=AsyncMock(return_value=metadata))
    app.state.report_database.query.side_effect = error
    response = client.get("/ready")
    assert response.status_code == 503
    assert "private" not in response.text

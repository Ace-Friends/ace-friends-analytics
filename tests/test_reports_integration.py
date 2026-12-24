"""Real ClickHouse tests in a temporary database; no product tables are modified."""

import asyncio
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from clickhouse_connect import get_async_client

from server.application.activation import activation_report, registration_activity_report
from server.infrastructure.activation import ClickHouseActivationReader

HOST = os.getenv("ANALYTICS_TEST_CLICKHOUSE_HOST")
pytestmark = pytest.mark.skipif(not HOST, reason="Set ANALYTICS_TEST_CLICKHOUSE_HOST")
AS_OF = datetime(2025, 10, 20, tzinfo=UTC)
OPEN = datetime(2025, 10, 1, tzinfo=UTC)


def run_scenario(
    events,
    from_date=date(2025, 10, 1),
    to_date=date(2025, 10, 1),
    as_of=AS_OF,
    reporter=activation_report,
):
    async def scenario():
        name = "test_activation_" + uuid4().hex
        options = dict(
            host=HOST,
            port=int(os.getenv("ANALYTICS_TEST_CLICKHOUSE_PORT", "8123")),
            username=os.getenv("ANALYTICS_TEST_CLICKHOUSE_USER", "analytics"),
            password=os.getenv("ANALYTICS_TEST_CLICKHOUSE_PASSWORD", "analytics-local"),
        )
        async with await get_async_client(**options) as admin:
            await admin.command(f"CREATE DATABASE {name}")
            try:
                async with await get_async_client(**options, database=name) as db:
                    for statement in Path("db/001_product_events.sql").read_text().split(";"):
                        if statement.strip():
                            await db.command(statement)
                    if events:
                        rows = []
                        for item in events:
                            actor, stage, when, *event_ids = item
                            rows.append(
                                (
                                    event_ids[0] if event_ids else uuid4(),
                                    1,
                                    stage,
                                    actor,
                                    event_ids[1] if len(event_ids) > 1 else "mini_app",
                                    when,
                                    "test",
                                    0,
                                    len(rows),
                                )
                            )
                        await db.insert(
                            "product_events_raw",
                            rows,
                            column_names=[
                                "event_id",
                                "schema_version",
                                "event_name",
                                "actor_id",
                                "channel",
                                "occurred_at",
                                "topic",
                                "partition_id",
                                "kafka_offset",
                            ],
                        )
                    return await reporter(ClickHouseActivationReader(db), from_date, to_date, as_of)
            finally:
                await admin.command(f"DROP DATABASE {name} SYNC")

    return asyncio.run(scenario())


def test_empty_history():
    report = run_scenario([])
    assert report.status == "no_data"
    assert report.counts.model_dump() == {"opened": 0, "started": 0, "completed": 0}
    assert report.conversion.openToComplete is None


def test_three_stage_funnel_and_immutable_retries():
    event_id = uuid4()
    report = run_scenario(
        [
            ("a", "app_opened", OPEN, event_id),
            ("a", "app_opened", OPEN, event_id),
            ("b", "app_opened", OPEN),
            ("c", "app_opened", OPEN),
            ("a", "onboarding_started", OPEN + timedelta(hours=1)),
            ("a", "onboarding_started", OPEN + timedelta(hours=2)),
            ("b", "onboarding_started", OPEN + timedelta(hours=1)),
            ("a", "profile_completed", OPEN + timedelta(hours=3)),
            ("a", "profile_completed", OPEN + timedelta(hours=4)),
        ]
    )
    assert report.counts.model_dump() == {"opened": 3, "started": 2, "completed": 1}
    assert report.conversion.openToStart == 66.67
    assert report.status == "ready"


def test_returns_do_not_create_new_cohort_and_history_is_read_before_period():
    report = run_scenario(
        [
            ("old", "app_opened", OPEN - timedelta(days=1)),
            ("old", "app_opened", OPEN),
            ("old", "onboarding_started", OPEN),
            ("new", "app_opened", OPEN),
            ("new", "app_opened", OPEN + timedelta(days=1)),
            ("orphan", "onboarding_started", OPEN),
            ("orphan", "profile_completed", OPEN),
        ]
    )
    assert report.counts.model_dump() == {"opened": 1, "started": 0, "completed": 0}


def test_order_equal_timestamps_and_7_day_boundaries():
    deadline = OPEN + timedelta(days=7)
    report = run_scenario(
        [
            ("equal", "app_opened", OPEN),
            ("equal", "onboarding_started", OPEN),
            ("equal", "profile_completed", OPEN),
            ("edge", "app_opened", OPEN),
            ("edge", "onboarding_started", deadline),
            ("edge", "profile_completed", deadline),
            ("late", "app_opened", OPEN),
            ("late", "onboarding_started", deadline + timedelta(microseconds=1)),
            ("late", "profile_completed", deadline + timedelta(microseconds=2)),
            ("reverse", "app_opened", OPEN),
            ("reverse", "profile_completed", OPEN + timedelta(hours=1)),
            ("reverse", "onboarding_started", OPEN + timedelta(hours=2)),
            ("before", "app_opened", OPEN),
            ("before", "onboarding_started", OPEN - timedelta(microseconds=1)),
            ("before", "profile_completed", OPEN + timedelta(hours=1)),
        ]
    )
    assert report.counts.model_dump() == {"opened": 5, "started": 3, "completed": 2}


def test_moscow_day_boundaries():
    start = OPEN - timedelta(hours=3)
    end = start + timedelta(days=1)
    report = run_scenario(
        [
            ("before", "app_opened", start - timedelta(microseconds=1)),
            ("start", "app_opened", start),
            ("end", "app_opened", end - timedelta(microseconds=1)),
            ("after", "app_opened", end),
        ]
    )
    assert report.counts.opened == 2


def test_observation_and_future_events():
    now = OPEN + timedelta(hours=1)
    report = run_scenario(
        [
            ("a", "app_opened", OPEN),
            ("a", "onboarding_started", now),
            ("a", "profile_completed", now + timedelta(microseconds=1)),
            ("future", "app_opened", now + timedelta(microseconds=1)),
        ],
        as_of=now,
    )
    assert report.counts.model_dump() == {"opened": 1, "started": 1, "completed": 0}
    assert report.status == "observing" and report.observingUsers == 1


def test_window_is_anchored_to_first_opening_and_not_restarted():
    report = run_scenario(
        [
            ("a", "app_opened", OPEN),
            ("a", "app_opened", OPEN + timedelta(days=6)),
            ("a", "onboarding_started", OPEN + timedelta(days=6)),
            ("a", "profile_completed", OPEN + timedelta(days=8)),
        ]
    )
    assert report.counts.model_dump() == {"opened": 1, "started": 1, "completed": 0}


def test_deadline_closes_observation():
    report = run_scenario([("a", "app_opened", OPEN)], as_of=OPEN + timedelta(days=7))
    assert report.status == "ready" and report.observingUsers == 0


def test_event_date_report_counts_returns_and_completions_in_their_own_period():
    later = OPEN + timedelta(days=31)
    completed = ("user_42", "profile_completed", later, uuid4(), "backend")
    report = run_scenario(
        [
            ("tg_7", "app_opened", OPEN),
            ("tg_7", "app_opened", later),
            ("tg_7", "app_opened", later + timedelta(hours=1)),
            ("tg_9", "onboarding_started", later),
            ("tg_7", "profile_completed", later),
            completed,
            completed,
            ("user_42", "profile_completed", later, uuid4(), "backend"),
            ("user_99", "profile_completed", later, uuid4(), "backend"),
            ("user_13", "profile_completed", later + timedelta(days=1), uuid4(), "backend"),
        ],
        from_date=later.date(),
        to_date=later.date(),
        as_of=later + timedelta(hours=12),
        reporter=registration_activity_report,
    )
    assert report.counts.model_dump() == {"opened": 1, "started": 1, "completed": 2}

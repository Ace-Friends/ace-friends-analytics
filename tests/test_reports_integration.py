"""Real ClickHouse tests in a temporary database; no product tables are modified."""

import asyncio
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from clickhouse_connect import get_async_client

from server.application.activation import (
    activation_report,
    profile_modes_report,
    registration_activity_report,
)
from server.infrastructure.activation import ClickHouseActivationReader

HOST = os.getenv("ANALYTICS_TEST_CLICKHOUSE_HOST")
pytestmark = pytest.mark.skipif(not HOST, reason="Set ANALYTICS_TEST_CLICKHOUSE_HOST")
AS_OF = datetime(2025, 10, 20, tzinfo=UTC)
OPEN = datetime(2025, 10, 1, tzinfo=UTC)


def event_row(
    offset, actor, stage, when, event_id=None, channel="mini_app", profile_id=None, mode=""
):
    return (
        event_id or uuid4(),
        1,
        stage,
        actor,
        channel,
        profile_id,
        mode,
        when,
        "test",
        0,
        offset,
    )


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
                        rows = [event_row(offset, *item) for offset, item in enumerate(events)]
                        await db.insert(
                            "product_events_raw",
                            rows,
                            column_names=[
                                "event_id",
                                "schema_version",
                                "event_name",
                                "actor_id",
                                "channel",
                                "profile_id",
                                "search_type",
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


def completion(user, profile, mode, when=OPEN):
    return (f"user_{user}", "profile_completed", when, uuid4(), "backend", profile, mode)


def test_event_date_report_counts_returns_and_completions_in_their_own_period():
    later = OPEN + timedelta(days=31)
    completed = completion(42, 1, "JUST_PLAY", later)
    report = run_scenario(
        [
            ("tg_7", "app_opened", OPEN),
            ("tg_7", "app_opened", later),
            ("tg_7", "app_opened", later + timedelta(hours=1)),
            ("tg_9", "onboarding_started", later),
            ("tg_7", "profile_completed", later),
            completed,
            completed,
            completion(42, 2, "JUST_PLAY", later),
            completion(99, 3, "JUST_PLAY", later),
            completion(77, 4, "REAL_MEETING", later),
            ("user_101", "profile_completed", later, uuid4(), "backend"),
            completion(13, 5, "JUST_PLAY", later + timedelta(days=1)),
        ],
        from_date=later.date(),
        to_date=later.date(),
        as_of=later + timedelta(hours=12),
        reporter=registration_activity_report,
    )
    assert report.counts.model_dump() == {"opened": 1, "started": 1, "completed": 2}


def test_modes_count_creations_once_and_classify_both_directions():
    later = OPEN + timedelta(hours=1)
    first = completion(1, 10, "JUST_PLAY")
    report = run_scenario(
        [
            completion(1, 11, "REAL_MEETING", later),
            first,
            first,
            completion(1, 10, "JUST_PLAY"),
            completion(1, 12, "JUST_PLAY", later),
            completion(2, 20, "REAL_MEETING"),
            completion(2, 21, "JUST_PLAY", later),
            completion(2, 22, "REAL_MEETING", later),
        ],
        reporter=profile_modes_report,
    )
    assert report.totals.model_dump() == {
        "createdProfiles": 6,
        "uniqueCreators": 2,
        "firstRegistrations": 2,
        "secondModeUsers": 2,
        "recreatedProfiles": 2,
    }
    for mode in ("JUST_PLAY", "REAL_MEETING"):
        assert report.byMode[mode].model_dump() == {
            "createdProfiles": 3,
            "uniqueCreators": 2,
            "firstRegistrations": 1,
            "secondModeUsers": 1,
            "recreatedProfiles": 1,
        }


def test_history_precedes_moscow_period_and_second_mode_survives_recreation():
    start = OPEN - timedelta(hours=3)
    end = start + timedelta(days=1)
    report = run_scenario(
        [
            completion(1, 10, "JUST_PLAY", start - timedelta(days=31)),
            completion(1, 11, "JUST_PLAY", start),
            completion(1, 12, "REAL_MEETING", end - timedelta(microseconds=1)),
            completion(2, 20, "REAL_MEETING", end),
        ],
        reporter=profile_modes_report,
    )
    assert report.totals.firstRegistrations == 0
    assert report.totals.uniqueCreators == 1
    assert report.totals.createdProfiles == 2
    assert report.byMode["JUST_PLAY"].recreatedProfiles == 1
    assert report.byMode["REAL_MEETING"].secondModeUsers == 1


def test_equal_timestamps_use_profile_id_and_events_after_as_of_are_excluded():
    report = run_scenario(
        [
            completion(1, 11, "JUST_PLAY"),
            completion(1, 10, "REAL_MEETING"),
            completion(2, 12, "JUST_PLAY", OPEN + timedelta(microseconds=1)),
        ],
        as_of=OPEN,
        reporter=profile_modes_report,
    )
    assert report.totals.createdProfiles == 2
    assert report.byMode["REAL_MEETING"].firstRegistrations == 1
    assert report.byMode["JUST_PLAY"].secondModeUsers == 1


def test_unattributed_and_browser_completions_are_excluded():
    report = run_scenario(
        [
            ("user_1", "profile_completed", OPEN, uuid4(), "backend"),
            ("user_2", "profile_completed", OPEN, uuid4(), "backend", None, "JUST_PLAY"),
            ("user_3", "profile_completed", OPEN, uuid4(), "backend", 3, ""),
            ("user_4", "profile_completed", OPEN, uuid4(), "mini_app", 4, "REAL_MEETING"),
        ],
        reporter=profile_modes_report,
    )
    assert set(report.totals.model_dump().values()) == {0}
    assert set(report.byMode) == {"JUST_PLAY", "REAL_MEETING"}
    assert report.byMode["JUST_PLAY"] == report.byMode["REAL_MEETING"] == report.totals

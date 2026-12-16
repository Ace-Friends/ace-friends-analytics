"""Activation cohorts based on the first observed Mini App opening."""

from datetime import UTC, date, datetime, time, timedelta
from typing import Literal
from zoneinfo import ZoneInfo

from clickhouse_connect.driver.asyncclient import AsyncClient
from pydantic import BaseModel, Field

MOSCOW = ZoneInfo("Europe/Moscow")
WINDOW_DAYS = 7

# Read all available openings before filtering the cohort. Filtering the raw
# events by the requested dates would turn returning users into new users.
ACTIVATION_SQL = """
WITH
    events AS (
        SELECT actor_id, event_name, occurred_at
        FROM product_events
        WHERE channel = 'mini_app'
          AND occurred_at <= {as_of:DateTime64(6, 'UTC')}
    ),
    openings AS (
        SELECT actor_id, min(occurred_at) AS opened_at
        FROM events
        WHERE event_name = 'app_opened'
        GROUP BY actor_id
    ),
    cohort AS (
        SELECT actor_id, opened_at FROM openings
        WHERE opened_at >= {period_start:DateTime64(6, 'UTC')}
          AND opened_at < {period_end:DateTime64(6, 'UTC')}
    ),
    starts AS (
        SELECT c.actor_id AS actor_id, c.opened_at AS opened_at,
            minOrNullIf(e.occurred_at,
                e.event_name = 'onboarding_started'
                AND e.occurred_at >= c.opened_at
                AND e.occurred_at <= c.opened_at + INTERVAL 7 DAY
            ) AS started_at
        FROM cohort AS c INNER JOIN events AS e ON c.actor_id = e.actor_id
        GROUP BY c.actor_id, c.opened_at
    ),
    progression AS (
        SELECT s.actor_id AS actor_id, s.opened_at AS opened_at,
            s.started_at AS started_at,
            countIf(e.event_name = 'profile_completed'
                AND e.occurred_at >= s.started_at
                AND e.occurred_at <= s.opened_at + INTERVAL 7 DAY
            ) > 0 AS completed
        FROM starts AS s INNER JOIN events AS e ON s.actor_id = e.actor_id
        GROUP BY s.actor_id, s.opened_at, s.started_at
    )
SELECT count() AS opened,
    countIf(started_at IS NOT NULL) AS started,
    countIf(completed) AS completed,
    countIf(opened_at + INTERVAL 7 DAY > {as_of:DateTime64(6, 'UTC')}) AS observing
FROM progression
"""


class FunnelCounts(BaseModel):
    opened: int
    started: int
    completed: int


class FunnelConversion(BaseModel):
    openToStart: float | None
    startToComplete: float | None
    openToComplete: float | None


class ActivationReport(BaseModel):
    from_date: date = Field(serialization_alias="from")
    to_date: date = Field(serialization_alias="to")
    timezone: Literal["Europe/Moscow"] = "Europe/Moscow"
    channel: Literal["mini_app"] = "mini_app"
    windowDays: int = WINDOW_DAYS
    cohortBasis: Literal["first_observed_app_opened"] = "first_observed_app_opened"
    asOf: datetime
    status: Literal["no_data", "observing", "ready"]
    observingUsers: int
    counts: FunnelCounts
    conversion: FunnelConversion


def percentage(numerator: int, denominator: int) -> float | None:
    return round(numerator / denominator * 100, 2) if denominator else None


async def activation_report(
    database: AsyncClient, from_date: date, to_date: date, as_of: datetime
) -> ActivationReport:
    start = datetime.combine(from_date, time.min, MOSCOW).astimezone(UTC)
    end = datetime.combine(to_date + timedelta(days=1), time.min, MOSCOW).astimezone(UTC)
    result = await database.query(
        ACTIVATION_SQL,
        parameters={"period_start": start, "period_end": end, "as_of": as_of},
    )
    opened, started, completed, observing = map(int, result.result_rows[0])
    return ActivationReport(
        from_date=from_date,
        to_date=to_date,
        asOf=as_of,
        status="no_data" if opened == 0 else "observing" if observing else "ready",
        observingUsers=observing,
        counts=FunnelCounts(opened=opened, started=started, completed=completed),
        conversion=FunnelConversion(
            openToStart=percentage(started, opened),
            startToComplete=percentage(completed, started),
            openToComplete=percentage(completed, opened),
        ),
    )

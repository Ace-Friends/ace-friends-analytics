from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, Field

from server.domain.events import SearchType

MOSCOW = ZoneInfo("Europe/Moscow")
WINDOW_DAYS = 7


class EventCounts(BaseModel):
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
    counts: EventCounts
    conversion: FunnelConversion


class RegistrationActivityReport(BaseModel):
    from_date: date = Field(serialization_alias="from")
    to_date: date = Field(serialization_alias="to")
    timezone: Literal["Europe/Moscow"] = "Europe/Moscow"
    basis: Literal["event_date"] = "event_date"
    asOf: datetime
    counts: EventCounts


def percentage(numerator: int, denominator: int) -> float | None:
    return round(numerator / denominator * 100, 2) if denominator else None


@dataclass(frozen=True)
class ActivationPeriod:
    start: date
    end: date

    def __post_init__(self) -> None:
        if not 0 <= (self.end - self.start).days < 366:
            raise ValueError("Period must be 1 to 366 days")

    def utc_bounds(self) -> tuple[datetime, datetime]:
        start = datetime.combine(self.start, time.min, MOSCOW)
        end = datetime.combine(self.end + timedelta(days=1), time.min, MOSCOW)
        return start.astimezone(UTC), end.astimezone(UTC)


@dataclass(frozen=True)
class ActivationTotals:
    opened: int
    started: int
    completed: int
    observing: int

    def report(self, period: ActivationPeriod, as_of: datetime) -> ActivationReport:
        status: Literal["no_data", "observing", "ready"] = "ready"
        if not self.opened:
            status = "no_data"
        elif self.observing:
            status = "observing"
        return ActivationReport(
            from_date=period.start,
            to_date=period.end,
            asOf=as_of,
            status=status,
            observingUsers=self.observing,
            counts=EventCounts(opened=self.opened, started=self.started, completed=self.completed),
            conversion=FunnelConversion(
                openToStart=percentage(self.started, self.opened),
                startToComplete=percentage(self.completed, self.started),
                openToComplete=percentage(self.completed, self.opened),
            ),
        )


class ProfileCounts(BaseModel):
    createdProfiles: int = 0
    uniqueCreators: int = 0
    firstRegistrations: int = 0
    secondModeUsers: int = 0
    recreatedProfiles: int = 0


class ProfileModeTotals(BaseModel):
    totals: ProfileCounts
    byMode: dict[SearchType, ProfileCounts]


class ProfileModesReport(ProfileModeTotals):
    from_date: date = Field(serialization_alias="from")
    to_date: date = Field(serialization_alias="to")
    timezone: Literal["Europe/Moscow"] = "Europe/Moscow"
    basis: Literal["first_observed_profile"] = "first_observed_profile"
    asOf: datetime

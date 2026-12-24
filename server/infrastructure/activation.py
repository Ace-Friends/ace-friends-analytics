import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.exceptions import ClickHouseError

from server.application.errors import ServiceUnavailable
from server.domain.activation import WINDOW_DAYS, ActivationPeriod, ActivationTotals, EventCounts

logger = logging.getLogger(__name__)
SQL_DIR = Path(__file__).parent / "sql"
ACTIVATION_SQL = (SQL_DIR / "activation.sql").read_text(encoding="utf-8")
REGISTRATION_ACTIVITY_SQL = (SQL_DIR / "registration_activity.sql").read_text(encoding="utf-8")


@dataclass
class ClickHouseActivationReader:
    database: AsyncClient

    async def totals(self, period: ActivationPeriod, as_of: datetime) -> ActivationTotals:
        opened, started, completed, observing = await self._counts(
            ACTIVATION_SQL, period, as_of, window_days=WINDOW_DAYS
        )
        return ActivationTotals(opened, started, completed, observing)

    async def registration_activity(self, period: ActivationPeriod, as_of: datetime) -> EventCounts:
        opened, started, completed = await self._counts(REGISTRATION_ACTIVITY_SQL, period, as_of)
        return EventCounts(opened=opened, started=started, completed=completed)

    async def _counts(
        self, query: str, period: ActivationPeriod, as_of: datetime, **options: int
    ) -> tuple[int, ...]:
        start, end = period.utc_bounds()
        parameters: dict[str, int | datetime] = {
            "period_start": start,
            "period_end": end,
            "as_of": as_of,
            **options,
        }
        try:
            async with asyncio.timeout(15):
                result = await self.database.query(  # pyright: ignore[reportUnknownMemberType]
                    query, parameters=parameters
                )
        except (ClickHouseError, TimeoutError, OSError) as error:
            logger.warning("Activation report failed (%s)", type(error).__name__)
            raise ServiceUnavailable("Report storage is unavailable") from error
        return tuple(map(int, result.result_rows[0]))

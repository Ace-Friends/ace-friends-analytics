import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.exceptions import ClickHouseError

from server.application.errors import ServiceUnavailable
from server.domain.activation import WINDOW_DAYS, ActivationPeriod, ActivationTotals

logger = logging.getLogger(__name__)
ACTIVATION_SQL = (Path(__file__).parent / "sql" / "activation.sql").read_text(encoding="utf-8")


@dataclass
class ClickHouseActivationReader:
    database: AsyncClient

    async def totals(self, period: ActivationPeriod, as_of: datetime) -> ActivationTotals:
        start, end = period.utc_bounds()
        try:
            async with asyncio.timeout(15):
                result = await self.database.query(  # pyright: ignore[reportUnknownMemberType]
                    ACTIVATION_SQL,
                    parameters={
                        "period_start": start,
                        "period_end": end,
                        "as_of": as_of,
                        "window_days": WINDOW_DAYS,
                    },
                )
        except (ClickHouseError, TimeoutError, OSError) as error:
            logger.warning("Activation report failed (%s)", type(error).__name__)
            raise ServiceUnavailable("Report storage is unavailable") from error
        return ActivationTotals(*map(int, result.result_rows[0]))

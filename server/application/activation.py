from datetime import date, datetime

from server.application.errors import InvalidInput
from server.application.ports import ActivationReader
from server.domain.activation import ActivationPeriod, ActivationReport


async def activation_report(
    reader: ActivationReader, from_date: date, to_date: date, as_of: datetime
) -> ActivationReport:
    try:
        period = ActivationPeriod(from_date, to_date)
    except ValueError as error:
        raise InvalidInput(str(error)) from error
    totals = await reader.totals(period, as_of)
    return totals.report(period, as_of)

from datetime import date, datetime

from server.application.errors import InvalidInput
from server.application.ports import ActivationReader
from server.domain.activation import (
    ActivationPeriod,
    ActivationReport,
    ProfileModesReport,
    RegistrationActivityReport,
)


def _period(from_date: date, to_date: date) -> ActivationPeriod:
    try:
        return ActivationPeriod(from_date, to_date)
    except ValueError as error:
        raise InvalidInput(str(error)) from error


async def activation_report(
    reader: ActivationReader, from_date: date, to_date: date, as_of: datetime
) -> ActivationReport:
    period = _period(from_date, to_date)
    totals = await reader.totals(period, as_of)
    return totals.report(period, as_of)


async def registration_activity_report(
    reader: ActivationReader, from_date: date, to_date: date, as_of: datetime
) -> RegistrationActivityReport:
    counts = await reader.registration_activity(_period(from_date, to_date), as_of)
    return RegistrationActivityReport(
        from_date=from_date, to_date=to_date, asOf=as_of, counts=counts
    )


async def profile_modes_report(
    reader: ActivationReader, from_date: date, to_date: date, as_of: datetime
) -> ProfileModesReport:
    period = _period(from_date, to_date)
    result = await reader.profile_modes(period, as_of)
    return ProfileModesReport(
        from_date=from_date, to_date=to_date, asOf=as_of, totals=result.totals, byMode=result.byMode
    )

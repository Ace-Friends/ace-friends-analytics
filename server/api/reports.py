from datetime import UTC, date, datetime
from typing import Annotated

from annotated_types import Ge, Le
from fastapi import APIRouter, Depends, Query

from server.api.dependencies import get_browser_reader, get_internal_reader
from server.application.activation import (
    activation_report,
    profile_modes_report,
    registration_activity_report,
)
from server.application.ports import ActivationReader
from server.domain.activation import (
    ActivationReport,
    ProfileModesReport,
    RegistrationActivityReport,
)

router = APIRouter()
ReportDate = Annotated[date, Ge(date(1900, 1, 1)), Le(date(2299, 12, 30))]
FromDate = Annotated[ReportDate, Query(alias="from")]
ToDate = Annotated[ReportDate, Query(alias="to")]


@router.get(
    "/internal/v1/reports/activation",
    response_model=ActivationReport,
    tags=["reports"],
    summary="Воронка первого открытия, начала регистрации и завершения анкеты",
)
async def get_activation_report(
    reader: Annotated[ActivationReader, Depends(get_internal_reader)],
    from_date: FromDate,
    to_date: ToDate,
) -> ActivationReport:
    return await activation_report(reader, from_date, to_date, datetime.now(UTC))


@router.get(
    "/api/v1/reports/activation",
    response_model=ActivationReport,
    tags=["browser reports"],
    summary="Администратор: воронка регистрации",
)
async def browser_activation_report(
    reader: Annotated[ActivationReader, Depends(get_browser_reader)],
    from_date: FromDate,
    to_date: ToDate,
) -> ActivationReport:
    return await activation_report(reader, from_date, to_date, datetime.now(UTC))


@router.get(
    "/internal/v1/reports/registration-activity",
    response_model=RegistrationActivityReport,
    tags=["reports"],
    summary="Уникальные открытия, начала регистрации и созданные игровые анкеты за период",
)
async def get_registration_activity(
    reader: Annotated[ActivationReader, Depends(get_internal_reader)],
    from_date: FromDate,
    to_date: ToDate,
) -> RegistrationActivityReport:
    return await registration_activity_report(reader, from_date, to_date, datetime.now(UTC))


@router.get(
    "/internal/v1/reports/profile-modes",
    response_model=ProfileModesReport,
    tags=["reports"],
    summary="Первые регистрации, подключение второго режима и повторные создания анкет",
)
async def get_profile_modes(
    reader: Annotated[ActivationReader, Depends(get_internal_reader)],
    from_date: FromDate,
    to_date: ToDate,
) -> ProfileModesReport:
    return await profile_modes_report(reader, from_date, to_date, datetime.now(UTC))

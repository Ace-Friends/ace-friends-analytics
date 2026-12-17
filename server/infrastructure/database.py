import clickhouse_connect
from clickhouse_connect.driver.asyncclient import AsyncClient

from server.core.config import settings


async def connect_database() -> AsyncClient:
    password = settings.clickhouse_password
    return await clickhouse_connect.get_async_client(  # pyright: ignore[reportUnknownMemberType]
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        database=settings.clickhouse_database,
        username=settings.clickhouse_user,
        password=password.get_secret_value() if password else "",
        secure=settings.clickhouse_secure,
        connect_timeout=5,
        send_receive_timeout=10,
        settings={"async_insert": 0},
    )

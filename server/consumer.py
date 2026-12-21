import asyncio
import logging
import os
import signal
from pathlib import Path

from aiokafka import AIOKafkaConsumer

from server.core.config import settings
from server.infrastructure.database import connect_database
from server.infrastructure.event_store import ClickHouseEventStore
from server.infrastructure.kafka import run_consumer

logger = logging.getLogger(__name__)


async def consume() -> None:
    if settings.kafka_bootstrap_servers is None or settings.clickhouse_host is None:
        raise RuntimeError(
            "ANALYTICS_KAFKA_BOOTSTRAP_SERVERS and ANALYTICS_CLICKHOUSE_HOST required"
        )

    async with (
        await connect_database() as database,
        AIOKafkaConsumer(
            settings.kafka_topic,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=settings.kafka_group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        ) as consumer,
    ):
        logger.info("Subscribed to %s as %s", settings.kafka_topic, settings.kafka_group_id)
        marker = os.getenv("ANALYTICS_HEARTBEAT")
        if marker:
            Path(marker).unlink(missing_ok=True)
            for table in ("product_events_raw", "rejected_events"):
                await database.query(f"DESCRIBE TABLE {table}")
            await run_consumer(consumer, ClickHouseEventStore(database), Path(marker).touch)
        else:
            await run_consumer(consumer, ClickHouseEventStore(database))


async def main() -> None:
    task = asyncio.create_task(consume())
    loop = asyncio.get_running_loop()
    if os.name == "posix":
        loop.add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        logger.info("Consumer stopped")


if __name__ == "__main__":
    logging.basicConfig(level=settings.log_level.upper().replace("TRACE", "DEBUG"))
    asyncio.run(main())

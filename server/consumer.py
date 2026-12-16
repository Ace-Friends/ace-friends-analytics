import asyncio
import logging

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import CommitFailedError
from clickhouse_connect import get_async_client

from server.core.config import settings
from server.events import ProductEvent

logger = logging.getLogger(__name__)
MAX_BATCH_SIZE = 1000
POLL_INTERVAL_SECONDS = 1


async def consume() -> None:
    if settings.kafka_bootstrap_servers is None or settings.clickhouse_host is None:
        raise RuntimeError(
            "ANALYTICS_KAFKA_BOOTSTRAP_SERVERS and ANALYTICS_CLICKHOUSE_HOST required"
        )

    password = settings.clickhouse_password
    async with (
        await get_async_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            database=settings.clickhouse_database,
            username=settings.clickhouse_user,
            password=password.get_secret_value() if password else "",
            secure=settings.clickhouse_secure,
            connect_timeout=5,
            send_receive_timeout=10,
            settings={"async_insert": 0},
        ) as database,
        AIOKafkaConsumer(
            settings.kafka_topic,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=settings.kafka_group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        ) as consumer,
    ):
        logger.info("Subscribed to %s as %s", settings.kafka_topic, settings.kafka_group_id)
        while True:
            records = await consumer.getmany(
                timeout_ms=1000 * POLL_INTERVAL_SECONDS, max_records=MAX_BATCH_SIZE
            )
            if not records:
                continue

            events = []
            rejected = []
            offsets = {}
            for partition, messages in records.items():
                for message in messages:
                    coordinates = (message.topic, message.partition, message.offset)
                    try:
                        event = ProductEvent.model_validate_json(message.value)
                        if message.key != event.actor_id.encode():
                            raise ValueError("unexpected partition key")
                    except ValueError:
                        rejected.append(coordinates)
                        logger.warning("Rejected unsupported event at %s/%d/%d", *coordinates)
                    else:
                        events.append(
                            (
                                event.event_id,
                                event.schema_version,
                                event.event_name,
                                event.actor_id,
                                event.channel,
                                event.occurred_at,
                                *coordinates,
                            )
                        )
                offsets[partition] = messages[-1].offset + 1

            if events:
                await database.insert(
                    "product_events_raw",
                    events,
                    column_names=(
                        "event_id",
                        "schema_version",
                        "event_name",
                        "actor_id",
                        "channel",
                        "occurred_at",
                        "topic",
                        "partition_id",
                        "kafka_offset",
                    ),
                )
            if rejected:
                await database.insert(
                    "rejected_events",
                    rejected,
                    column_names=("topic", "partition_id", "kafka_offset"),
                )

            try:
                await consumer.commit(offsets)
            except CommitFailedError:
                logger.info("Partition ownership changed before committing %s", offsets)

            # Let the fetcher accumulate another batch on a sparse stream.
            if len(events) + len(rejected) < MAX_BATCH_SIZE:
                await asyncio.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    logging.basicConfig(level=settings.log_level.upper().replace("TRACE", "DEBUG"))
    asyncio.run(consume())

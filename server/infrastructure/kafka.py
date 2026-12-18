import asyncio
import logging
from collections.abc import Callable

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import CommitFailedError
from aiokafka.structs import ConsumerRecord, TopicPartition

from server.application.batch import Coordinates, EventStore, StoredEvent
from server.domain.events import ProductEvent

logger = logging.getLogger(__name__)
MAX_BATCH_SIZE = 1000
POLL_INTERVAL_SECONDS = 1


async def store_batch(
    store: EventStore, records: dict[TopicPartition, list[ConsumerRecord[bytes, bytes]]]
) -> dict[TopicPartition, int]:
    """Return next offsets only after both inserts have succeeded."""
    events: list[StoredEvent] = []
    rejected: list[Coordinates] = []
    offsets: dict[TopicPartition, int] = {}
    for partition, messages in records.items():
        if not messages:
            continue
        for message in messages:
            coordinates = (message.topic, message.partition, message.offset)
            try:
                if message.value is None:
                    raise ValueError("Missing event body")
                event = ProductEvent.model_validate_json(message.value)
                if message.key != event.actor_id.encode():
                    raise ValueError("unexpected partition key")
            except ValueError:
                rejected.append(coordinates)
                logger.warning("Rejected unsupported event at %s/%d/%d", *coordinates)
            else:
                events.append(StoredEvent(event, coordinates))
        offsets[partition] = messages[-1].offset + 1

    if offsets:
        await store.insert_batch(events, rejected)
    return offsets


async def run_consumer(
    consumer: AIOKafkaConsumer, store: EventStore, heartbeat: Callable[[], None] | None = None
) -> None:
    while True:
        records = await consumer.getmany(
            timeout_ms=1000 * POLL_INTERVAL_SECONDS, max_records=MAX_BATCH_SIZE
        )
        if heartbeat and consumer.assignment():
            heartbeat()
        if not records:
            continue

        offsets = await store_batch(store, records)
        if not offsets:
            continue

        try:
            await consumer.commit(offsets)
        except CommitFailedError:
            logger.info("Partition ownership changed before committing %s", offsets)

        # Let the fetcher accumulate another batch on a sparse stream.
        if sum(map(len, records.values())) < MAX_BATCH_SIZE:
            await asyncio.sleep(POLL_INTERVAL_SECONDS)

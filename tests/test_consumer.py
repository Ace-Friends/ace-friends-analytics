import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiokafka.structs import TopicPartition

from server.domain.events import ProductEvent
from server.infrastructure.event_store import ClickHouseEventStore
from server.infrastructure.kafka import run_consumer, store_batch


def message(offset, value):
    return SimpleNamespace(topic="events", partition=1, key=b"demo", offset=offset, value=value)


def test_batch_skips_empty_partitions_and_records_missing_payload():
    database = SimpleNamespace(insert=AsyncMock())
    partition = TopicPartition("events", 1)
    event = ProductEvent.model_validate(
        dict(
            schema_version=1,
            event_id=uuid4(),
            event_name="app_opened",
            actor_id="demo",
            channel="mini_app",
            occurred_at="2026-01-01T00:00:00Z",
        )
    )
    records = {
        TopicPartition("events", 0): [],
        partition: [message(4, event.model_dump_json().encode()), message(7, None)],
    }
    assert asyncio.run(store_batch(ClickHouseEventStore(database), records)) == {partition: 8}
    valid, rejected = database.insert.await_args_list
    assert valid.args[0] == "product_events_raw"
    assert valid.args[1][0][0] == event.event_id
    assert rejected.args == ("rejected_events", [("events", 1, 7)])


def test_storage_failure_prevents_returning_offsets():
    database = SimpleNamespace(insert=AsyncMock(side_effect=OSError("unavailable")))
    with pytest.raises(OSError):
        asyncio.run(
            store_batch(
                ClickHouseEventStore(database), {TopicPartition("events", 1): [message(0, b"bad")]}
            )
        )


def test_consumer_heartbeat_requires_an_assignment():
    consumer = SimpleNamespace(
        getmany=AsyncMock(side_effect=[{}, {}, asyncio.CancelledError()]),
        assignment=iter([set(), {TopicPartition("events", 0)}]).__next__,
    )
    polls = []
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(
            run_consumer(consumer, None, lambda: polls.append(consumer.getmany.await_count))
        )
    assert polls == [2]

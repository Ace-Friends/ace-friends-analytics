"""Subset of aiokafka 0.15 used with default byte serializers."""

from types import TracebackType
from typing import Self

from .structs import ConsumerRecord as ConsumerRecord
from .structs import TopicPartition as TopicPartition

class _KafkaClient:
    async def __aenter__(self) -> Self: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None: ...

class AIOKafkaProducer(_KafkaClient):
    def __init__(
        self,
        *,
        bootstrap_servers: str,
        enable_idempotence: bool = ...,
        request_timeout_ms: int = ...,
    ) -> None: ...
    async def send_and_wait(
        self, topic: str, value: bytes | None = ..., key: bytes | None = ...
    ) -> object: ...

class AIOKafkaConsumer(_KafkaClient):
    def __init__(
        self,
        *topics: str,
        bootstrap_servers: str,
        group_id: str,
        enable_auto_commit: bool,
        auto_offset_reset: str,
    ) -> None: ...
    async def getmany(
        self, *, timeout_ms: int, max_records: int
    ) -> dict[TopicPartition, list[ConsumerRecord[bytes, bytes]]]: ...
    async def commit(self, offsets: dict[TopicPartition, int]) -> None: ...

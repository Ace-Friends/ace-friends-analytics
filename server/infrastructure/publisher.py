import asyncio
import logging
from dataclasses import dataclass

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from server.application.errors import ServiceUnavailable
from server.domain.events import ProductEvent

logger = logging.getLogger(__name__)


@dataclass
class KafkaPublisher:
    producer: AIOKafkaProducer
    topic: str

    async def publish(self, event: ProductEvent) -> None:
        try:
            async with asyncio.timeout(5):
                await self.producer.send_and_wait(
                    self.topic,
                    key=event.actor_id.encode(),
                    value=event.model_dump_json(exclude_none=True).encode(),
                )
        except (KafkaError, TimeoutError) as error:
            logger.warning("Kafka delivery was not confirmed (%s)", type(error).__name__)
            raise ServiceUnavailable("Kafka delivery was not confirmed") from error

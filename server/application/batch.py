from dataclasses import dataclass
from typing import Protocol

from server.domain.events import ProductEvent

Coordinates = tuple[str, int, int]


@dataclass(frozen=True)
class StoredEvent:
    event: ProductEvent
    coordinates: Coordinates


class EventStore(Protocol):
    async def insert_batch(
        self, events: list[StoredEvent], rejected: list[Coordinates]
    ) -> None: ...

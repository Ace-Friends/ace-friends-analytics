from typing import NamedTuple

class TopicPartition(NamedTuple):
    topic: str
    partition: int

class ConsumerRecord[K, V]:
    topic: str
    partition: int
    offset: int
    key: K | None
    value: V | None

from dataclasses import dataclass

from clickhouse_connect.driver.asyncclient import AsyncClient

from server.application.batch import Coordinates, StoredEvent


@dataclass
class ClickHouseEventStore:
    database: AsyncClient

    async def insert_batch(self, events: list[StoredEvent], rejected: list[Coordinates]) -> None:
        rows: list[tuple[object, ...]] = []
        for record in events:
            event = record.event
            rows.append(
                (
                    event.event_id,
                    event.schema_version,
                    event.event_name,
                    event.actor_id,
                    event.channel,
                    event.occurred_at,
                    event.profile_id,
                    event.search_type or "",
                    *record.coordinates,
                )
            )
        if events:
            await self.database.insert(
                "product_events_raw",
                rows,
                column_names=(
                    "event_id",
                    "schema_version",
                    "event_name",
                    "actor_id",
                    "channel",
                    "occurred_at",
                    "profile_id",
                    "search_type",
                    "topic",
                    "partition_id",
                    "kafka_offset",
                ),
            )
        if rejected:
            await self.database.insert(
                "rejected_events",
                rejected,
                column_names=("topic", "partition_id", "kafka_offset"),
            )

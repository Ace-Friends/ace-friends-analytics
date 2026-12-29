CREATE TABLE IF NOT EXISTS product_events_raw (
    event_id UUID,
    schema_version UInt16,
    event_name LowCardinality(String),
    actor_id String,
    channel LowCardinality(String),
    occurred_at DateTime64(6, 'UTC'),
    stored_at DateTime64(6, 'UTC') DEFAULT now64(6),
    topic LowCardinality(String),
    partition_id UInt32,
    kafka_offset UInt64
)
ENGINE = ReplacingMergeTree(stored_at)
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (toDate32(occurred_at), event_name, actor_id, event_id);

ALTER TABLE product_events_raw
    ADD COLUMN IF NOT EXISTS profile_id Nullable(UInt64),
    ADD COLUMN IF NOT EXISTS search_type LowCardinality(String) DEFAULT '';

CREATE OR REPLACE VIEW product_events AS
SELECT event_id, schema_version, event_name, actor_id, channel, occurred_at, stored_at,
    profile_id, search_type
FROM product_events_raw FINAL;

CREATE TABLE IF NOT EXISTS rejected_events (
    topic LowCardinality(String),
    partition_id UInt32,
    kafka_offset UInt64,
    stored_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(stored_at)
ORDER BY (topic, partition_id, kafka_offset);

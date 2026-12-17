CREATE TABLE IF NOT EXISTS sensor_events (
    id BIGSERIAL PRIMARY KEY,
    sensor_id INTEGER NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    temperature DOUBLE PRECISION NOT NULL,
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_sensor_events_time ON sensor_events (event_time);
CREATE INDEX IF NOT EXISTS idx_sensor_events_sensor ON sensor_events (sensor_id);

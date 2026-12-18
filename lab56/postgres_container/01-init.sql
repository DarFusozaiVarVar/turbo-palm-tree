CREATE TABLE IF NOT EXISTS sensor_events (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    sequence BIGINT NOT NULL,
    sensor_id INTEGER NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    temperature DOUBLE PRECISION NOT NULL,
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);

CREATE TABLE IF NOT EXISTS sensor_cumulative (
    sensor_id INTEGER PRIMARY KEY,
    measurement_amount BIGINT NOT NULL DEFAULT 0,
    temperature_average DOUBLE PRECISION NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pipeline_accounting (
    name TEXT PRIMARY KEY,
    value BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO pipeline_accounting (name, value) VALUES
    ('unique_processed', 0),
    ('duplicates_suppressed', 0),
    ('dlq_messages', 0)
ON CONFLICT (name) DO NOTHING;

CREATE INDEX IF NOT EXISTS idx_sensor_events_time ON sensor_events (event_time);
CREATE INDEX IF NOT EXISTS idx_sensor_events_sensor ON sensor_events (sensor_id);
CREATE INDEX IF NOT EXISTS idx_sensor_events_sequence ON sensor_events (sequence);

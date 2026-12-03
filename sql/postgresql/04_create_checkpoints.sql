
CREATE TABLE IF NOT EXISTS analytics.consumer_checkpoints (
    consumer_name   VARCHAR(100) NOT NULL,
    shard_id        VARCHAR(64) NOT NULL,
    sequence_number VARCHAR(128) NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (consumer_name, shard_id)
);

-- Timestamp aproximado en el que Kinesis recibió el evento.
ALTER TABLE analytics.stock_events
ADD COLUMN IF NOT EXISTS kinesis_arrival_timestamp TIMESTAMPTZ;

-- El consumidor puede gestionar sus checkpoints.
GRANT SELECT, INSERT, UPDATE
ON analytics.consumer_checkpoints
TO stock_consumer;

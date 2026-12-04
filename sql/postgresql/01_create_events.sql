CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.stock_events (
    shard_id          VARCHAR(64) NOT NULL,
    sequence_number   VARCHAR(128) NOT NULL,
    symbol            VARCHAR(16) NOT NULL,
    price             NUMERIC(18, 4) NOT NULL,
    event_timestamp   TIMESTAMPTZ NOT NULL,
    arrival_timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (shard_id, sequence_number),

    CONSTRAINT positive_price CHECK (price > 0)
);

CREATE INDEX IF NOT EXISTS idx_stock_events_symbol_timestamp
    ON analytics.stock_events (symbol, event_timestamp);

CREATE INDEX IF NOT EXISTS idx_stock_events_arrival
    ON analytics.stock_events (arrival_timestamp);

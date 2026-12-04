
-- Consumer: only insert events and read/update its checkpoints
CREATE ROLE stock_consumer LOGIN PASSWORD 'consumer_local_password';

-- Analyst: read-only access to analytics
CREATE ROLE stock_analyst LOGIN PASSWORD 'analyst_local_password';

-- Schema access
GRANT USAGE ON SCHEMA analytics TO stock_consumer;
GRANT USAGE ON SCHEMA analytics TO stock_analyst;

-- Consumer permissions
GRANT INSERT ON analytics.stock_events TO stock_consumer;

GRANT SELECT (shard_id, sequence_number)
ON analytics.stock_events
TO stock_consumer;

-- Analyst permissions
GRANT SELECT ON analytics.stock_events TO stock_analyst;
GRANT SELECT ON analytics.stock_ohlc_1m TO stock_analyst;

-- Consumer checkpoint permissions
GRANT SELECT, INSERT, UPDATE
ON analytics.consumer_checkpoints
TO stock_consumer;
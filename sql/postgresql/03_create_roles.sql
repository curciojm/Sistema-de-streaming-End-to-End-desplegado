
CREATE ROLE stock_consumer LOGIN PASSWORD 'consumer_local_password';

CREATE ROLE stock_analyst LOGIN PASSWORD 'analyst_local_password';

GRANT USAGE ON SCHEMA analytics TO stock_consumer;
GRANT USAGE ON SCHEMA analytics TO stock_analyst;

GRANT INSERT ON analytics.stock_events TO stock_consumer;

GRANT SELECT (shard_id, sequence_number)
ON analytics.stock_events
TO stock_consumer;

GRANT SELECT ON analytics.stock_events TO stock_analyst;
GRANT SELECT ON analytics.stock_ohlc_1m TO stock_analyst;

GRANT SELECT, INSERT, UPDATE
ON analytics.consumer_checkpoints
TO stock_consumer;
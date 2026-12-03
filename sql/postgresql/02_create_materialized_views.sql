
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.stock_ohlc_1m AS
SELECT
    symbol,
    date_trunc('minute', event_timestamp) AS window_start,
    date_trunc('minute', event_timestamp)
        + INTERVAL '1 minute' AS window_end,

    (ARRAY_AGG(price ORDER BY event_timestamp, shard_id, sequence_number))[1]
        AS open,

    MAX(price) AS high,
    MIN(price) AS low,

    (ARRAY_AGG(price ORDER BY event_timestamp DESC, shard_id DESC, sequence_number DESC))[1]
        AS close,

    COUNT(*) AS event_count,

    MAX(arrival_timestamp) AS last_arrival_timestamp

FROM analytics.stock_events
GROUP BY
    symbol,
    date_trunc('minute', event_timestamp)
WITH DATA;

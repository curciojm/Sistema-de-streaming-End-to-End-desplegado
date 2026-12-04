SELECT
    symbol,
    COUNT(*) AS total_events,

    ROUND(
        AVG(EXTRACT(EPOCH FROM (
            kinesis_arrival_timestamp - event_timestamp
        )) * 1000)::numeric, 2
    ) AS producer_to_kinesis_ms,

    ROUND(
        AVG(EXTRACT(EPOCH FROM (
            arrival_timestamp - kinesis_arrival_timestamp
        )) * 1000)::numeric, 2
    ) AS kinesis_to_postgres_ms,

    ROUND(
        MAX(EXTRACT(EPOCH FROM (
            arrival_timestamp - kinesis_arrival_timestamp
        )) * 1000)::numeric, 2
    ) AS max_ingestion_latency_ms

FROM analytics.stock_events

WHERE kinesis_arrival_timestamp >= NOW() - INTERVAL '5 minutes'

GROUP BY symbol
ORDER BY symbol;
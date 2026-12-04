WITH expected_ohlc AS (
    SELECT
        symbol,
        date_trunc('minute', event_timestamp) AS window_start,

        (ARRAY_AGG(
            price ORDER BY event_timestamp, shard_id, sequence_number
        ))[1] AS expected_open,

        MAX(price) AS expected_high,
        MIN(price) AS expected_low,

        (ARRAY_AGG(
            price ORDER BY event_timestamp DESC, shard_id DESC, sequence_number DESC
        ))[1] AS expected_close,

        COUNT(*) AS expected_event_count

    FROM analytics.stock_events

    GROUP BY
        symbol,
        date_trunc('minute', event_timestamp)
),

checks AS (

    SELECT
        'OHLC_PRICE_BOUNDS' AS check_name,
        COUNT(*) AS violations
    FROM analytics.stock_ohlc_1m
    WHERE low > high
       OR open < low
       OR open > high
       OR close < low
       OR close > high

    UNION ALL

    SELECT
        'WINDOW_DURATION',
        COUNT(*)
    FROM analytics.stock_ohlc_1m
    WHERE window_end - window_start <> INTERVAL '1 minute'

    UNION ALL


    SELECT
        'POSITIVE_EVENT_COUNT',
        COUNT(*)
    FROM analytics.stock_ohlc_1m
    WHERE event_count <= 0

    UNION ALL


    SELECT
        'EVENT_COUNT_CONSISTENCY',
        COUNT(*)
    FROM analytics.stock_ohlc_1m actual
    JOIN expected_ohlc expected
      ON actual.symbol = expected.symbol
     AND actual.window_start = expected.window_start
    WHERE actual.event_count <> expected.expected_event_count

    UNION ALL


    SELECT
        'OHLC_VALUE_CONSISTENCY',
        COUNT(*)
    FROM analytics.stock_ohlc_1m actual
    JOIN expected_ohlc expected
      ON actual.symbol = expected.symbol
     AND actual.window_start = expected.window_start
    WHERE actual.open IS DISTINCT FROM expected.expected_open
       OR actual.high IS DISTINCT FROM expected.expected_high
       OR actual.low IS DISTINCT FROM expected.expected_low
       OR actual.close IS DISTINCT FROM expected.expected_close

    UNION ALL


    SELECT
        'MISSING_WINDOWS',
        COUNT(*)
    FROM expected_ohlc expected
    LEFT JOIN analytics.stock_ohlc_1m actual
      ON actual.symbol = expected.symbol
     AND actual.window_start = expected.window_start
    WHERE actual.symbol IS NULL

    UNION ALL


    SELECT
        'EXTRA_WINDOWS',
        COUNT(*)
    FROM analytics.stock_ohlc_1m actual
    LEFT JOIN expected_ohlc expected
      ON actual.symbol = expected.symbol
     AND actual.window_start = expected.window_start
    WHERE expected.symbol IS NULL
)

SELECT
    check_name,
    violations,
    CASE
        WHEN violations = 0 THEN 'PASS'
        ELSE 'FAIL'
    END AS status
FROM checks
ORDER BY check_name;
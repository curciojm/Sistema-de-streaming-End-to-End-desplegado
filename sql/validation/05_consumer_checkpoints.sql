SELECT
    consumer_name,
    shard_id,
    sequence_number,
    updated_at
FROM analytics.consumer_checkpoints
ORDER BY shard_id;
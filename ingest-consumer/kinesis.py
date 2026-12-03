import os
import boto3

## definir el cliente
def get_kinesis_client():
    return boto3.client(
        "kinesis",
        region_name=os.getenv("AWS_REGION", "us-east-2"),
        endpoint_url=os.getenv(
            "KINESIS_ENDPOINT",
            "http://localhost:4566"
        ),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test")
    )
## obtener los shards
def get_shards(client, stream_name):
    response = client.describe_stream(
        StreamName=stream_name
    )

    return response["StreamDescription"]["Shards"]
## determinar el iterador
def get_shard_iterator(client, stream_name, shard_id, checkpoint=None):
    if checkpoint:
        iterator_type = "AFTER_SEQUENCE_NUMBER" ## Empieza en el número de secuencia indicado. porque guardamos el último registro procesado en PostgreSQL
        params = {
            "StartingSequenceNumber": checkpoint
        }
    else:
        iterator_type = "TRIM_HORIZON"
        params = {}

    response = client.get_shard_iterator(
        StreamName=stream_name,
        ShardId=shard_id,
        ShardIteratorType=iterator_type,
        **params
    )

    return response["ShardIterator"]
## leer los registros
def get_records(client, shard_iterator, limit=100):
    response = client.get_records(
        ShardIterator=shard_iterator,
        Limit=limit
    )

    return {
        "records": response["Records"],
        "next_iterator": response["NextShardIterator"],
        "millis_behind_latest": response["MillisBehindLatest"]
    }
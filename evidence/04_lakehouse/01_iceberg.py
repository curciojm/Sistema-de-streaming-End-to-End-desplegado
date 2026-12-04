import boto3
import json

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:4566",
    region_name="us-east-2",
    aws_access_key_id="test",
    aws_secret_access_key="test"
)

bucket = "stock-lakehouse-bronze"
prefix = "iceberg/warehouse/market_data.db/stock_aggregates/metadata/"

objects = s3.list_objects_v2(
    Bucket=bucket,
    Prefix=prefix
)["Contents"]

metadata_files = [
    obj for obj in objects
    if obj["Key"].endswith(".metadata.json")
]

latest_metadata = max(metadata_files, key=lambda obj: obj["LastModified"])

metadata = json.loads(
    s3.get_object(
        Bucket=bucket,
        Key=latest_metadata["Key"]
    )["Body"].read()
)

snapshot_id = metadata["current-snapshot-id"]

snapshot = next(
    s for s in metadata["snapshots"]
    if s["snapshot-id"] == snapshot_id
)

manifest_list_path = snapshot["manifest-list"]

print("Snapshot actual:", snapshot_id)
print("Manifest list:", manifest_list_path)
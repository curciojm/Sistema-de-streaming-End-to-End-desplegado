import duckdb
import boto3
import json

# Conexión DuckDB
con = duckdb.connect()
con.execute("INSTALL httpfs")
con.execute("LOAD httpfs")

con.execute("""
SET s3_endpoint='localhost:4566';
SET s3_use_ssl=false;
SET s3_url_style='path';
SET s3_access_key_id='test';
SET s3_secret_access_key='test';
SET s3_region='us-east-2';
""")

# Conexión S3 / LocalStack
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:4566",
    region_name="us-east-2",
    aws_access_key_id="test",
    aws_secret_access_key="test"
)

bucket = "stock-lakehouse-bronze"
prefix = "iceberg/warehouse/market_data.db/stock_aggregates/metadata/"

# Obtener metadatos actuales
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

# Obtener manifests
manifest_list = con.execute(
    "SELECT * FROM read_avro(?)",
    [manifest_list_path]
).fetchall()

manifest_columns = [col[0] for col in con.description]

manifest_paths = [
    row[manifest_columns.index("manifest_path")]
    for row in manifest_list
]

# Obtener archivos Parquet activos
data_files = []

for manifest_path in manifest_paths:
    entries = con.execute(
        "SELECT status, data_file.file_path FROM read_avro(?)",
        [manifest_path]
    ).fetchall()

    for status, file_path in entries:
        if status != 2:
            data_files.append(file_path)

unique_data_files = list(set(data_files))

# Consultar resultados
iceberg_recent = con.execute("""
    SELECT
        symbol, window_start, window_end,
        open, high, low, close, count
    FROM read_parquet(?)
    ORDER BY window_start DESC, symbol
    LIMIT 15
""", [unique_data_files]).fetchall()

print("Snapshot:", snapshot_id)
print("Archivos Parquet:", len(unique_data_files))
print("Resultados OHLC:")

for row in iceberg_recent:
    print(row)
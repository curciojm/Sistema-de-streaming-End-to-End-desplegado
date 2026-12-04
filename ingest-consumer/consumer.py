import os
import json
import time
from datetime import datetime, timezone

from database import get_connection, get_checkpoint, save_batch
from kinesis import (
    get_kinesis_client,
    get_shards,
    get_shard_iterator,
    get_records
)


CONSUMER_NAME = "stock-consumer"
STREAM_NAME = os.getenv("KINESIS_STREAM_NAME", "stock-prices-stream")

def parse_records(raw_records):
    """Transforma registros de Kinesis al formato esperado por PostgreSQL."""
    records = []

    for record in raw_records:
        payload = json.loads(record["Data"].decode("utf-8"))

        event_timestamp = datetime.fromisoformat(
            payload["timestamp"].replace("Z", "+00:00")
        )

        records.append({
            "sequence_number": record["SequenceNumber"],
            "symbol": payload["symbol"],
            "price": payload["price"],
            "event_timestamp": event_timestamp,
            "arrival_timestamp": datetime.now(timezone.utc),
            "kinesis_arrival_timestamp": record.get(
                "ApproximateArrivalTimestamp"
            )
        })

    return records

def main():
    conn = get_connection()
    client = get_kinesis_client()

    try:
        shards = get_shards(client, STREAM_NAME)

        # Mantenemos un iterator independiente por shard.
        shard_iterators = {}

        for shard in shards:
            shard_id = shard["ShardId"]

            checkpoint = get_checkpoint(
                conn, CONSUMER_NAME, shard_id
            )

            shard_iterators[shard_id] = get_shard_iterator(
                client,
                STREAM_NAME,
                shard_id,
                checkpoint
            )

            print(f"Shard inicializado: {shard_id}")

        print("Consumer iniciado. Esperando eventos...")

        while True:
            for shard_id, iterator in shard_iterators.items():

                response = get_records(
                    client,
                    iterator,
                    limit=100
                )

                raw_records = response["records"]
                next_iterator = response["next_iterator"]

                shard_iterators[shard_id] = next_iterator

                if raw_records:
                    records = parse_records(raw_records)

                    save_batch(
                        conn,
                        CONSUMER_NAME,
                        shard_id,
                        records
                    )

                    print(
                        f"{len(records)} eventos guardados "
                        f"desde {shard_id}"
                    )

            time.sleep(1)

    finally:
        conn.close()
        print("Conexión PostgreSQL cerrada.")


if __name__ == "__main__":
    main()

# Inicialización

# Se conecta a Kinesis y PostgreSQL.

# Recuperación
# Consulta los checkpoints de cada shard en PostgreSQL.

# Lectura
# Obtiene registros de Kinesis mediante get_records().

# Transformación
# Decodifica el JSON y extrae los timestamps.

# Persistencia
# Guarda los eventos y actualiza el checkpoint dentro de una transacción.

# Repetición
# Vuelve a consultar los shards continuamente.
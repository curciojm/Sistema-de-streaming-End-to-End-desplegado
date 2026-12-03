
import os
import psycopg2
from psycopg2.extras import execute_values


def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "stock_analytics"),
        user=os.getenv("POSTGRES_USER", "stock_consumer"),
        password=os.getenv("POSTGRES_PASSWORD", "consumer_local_password")
    )


def save_batch(conn, consumer_name, shard_id, records):
    """
    Persiste un lote de eventos y actualiza el checkpoint
    dentro de una misma transacción.
    """
    if not records:
        return
## conn guarada la conexion con la db
    with conn: ## cursor permite mantener la conexion con consultas sql y recuperar sus resultados
        with conn.cursor() as cursor:

            rows = [
                (
                    shard_id,
                    record["sequence_number"],
                    record["symbol"],
                    record["price"],
                    record["event_timestamp"],
                    record["arrival_timestamp"],
                    record["kinesis_arrival_timestamp"]
                )
                for record in records
            ]

            execute_values(
                cursor,
                """
                INSERT INTO analytics.stock_events (
                    shard_id,
                    sequence_number,
                    symbol,
                    price,
                    event_timestamp,
                    arrival_timestamp,
                    kinesis_arrival_timestamp
                )
                VALUES %s
                ON CONFLICT (shard_id, sequence_number) DO NOTHING
                """,
                rows
            )

            last_sequence = records[-1]["sequence_number"]

            cursor.execute(
                """
                INSERT INTO analytics.consumer_checkpoints (
                    consumer_name,
                    shard_id,
                    sequence_number,
                    updated_at
                )
                VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (consumer_name, shard_id)
                DO UPDATE SET
                    sequence_number = EXCLUDED.sequence_number,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (consumer_name, shard_id, last_sequence)
            )

# La función consulta PostgreSQL y devuelve el último sequence_number procesado para ese consumidor y shard. 
# Si todavía no existe un checkpoint, devuelve None

def get_checkpoint(conn, consumer_name, shard_id):
    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT sequence_number
            FROM analytics.consumer_checkpoints
            WHERE consumer_name = %s
              AND shard_id = %s
        """, (consumer_name, shard_id))

        result = cursor.fetchone()

    return result[0] if result else None
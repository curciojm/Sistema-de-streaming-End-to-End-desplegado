import boto3
import os
from dotenv import load_dotenv

import json
from datetime import datetime, timezone

import random
import time

# Cargar variables de entorno
load_dotenv()

AWS_REGION = os.getenv("AWS_REGION")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")

KINESIS_ENDPOINT = os.getenv("KINESIS_ENDPOINT")
STREAM_NAME = os.getenv("KINESIS_STREAM_NAME")

# Cliente de Kinesis
kinesis_client = boto3.client(
    "kinesis",
    region_name=AWS_REGION,
    endpoint_url=KINESIS_ENDPOINT,
    aws_access_key_id=AWS_ACCESS_KEY_ID,
    aws_secret_access_key=AWS_SECRET_ACCESS_KEY
)

response = kinesis_client.describe_stream(
    StreamName=STREAM_NAME
)

print("Estado del stream:", response["StreamDescription"]["StreamStatus"])

# Configuración de conexión
AWS_REGION = os.getenv("AWS_REGION", "us-east-2")
KINESIS_ENDPOINT = os.getenv(
    "KINESIS_ENDPOINT",
    "http://localhost:4566"
)

STREAM_NAME = os.getenv(
    "KINESIS_STREAM_NAME",
    "stock-prices-stream"
)

# Cliente de Kinesis
kinesis_client = boto3.client(
    "kinesis",
    region_name=AWS_REGION,
    endpoint_url=KINESIS_ENDPOINT,
    aws_access_key_id="test",
    aws_secret_access_key="test"
)

def publish_event(symbol: str, price: float):
    event = {
        "symbol": symbol,
        "price": price,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

    response = kinesis_client.put_record(
        StreamName=STREAM_NAME,
        Data=json.dumps(event),
        PartitionKey=symbol
    )

    print(
        f"Evento enviado: {event} | "
        f"Shard: {response['ShardId']}"
    )

publish_event("AAPL", 150.25)

# Initial prices for simulated stocks
stock_prices = {
    "AAPL": 150.25,
    "MSFT": 420.50,
    "GOOGL": 175.30,
    "AMZN": 205.75,
    "NVDA": 140.80
}

def simulate_price(symbol: str) -> float:
    current_price = stock_prices[symbol]

    variation = random.uniform(-0.005, 0.005)
    new_price = current_price * (1 + variation)

    stock_prices[symbol] = round(new_price, 2)

    return stock_prices[symbol]

print(f"Conectado al endpoint: {KINESIS_ENDPOINT}")
print(f"Stream configurado: {STREAM_NAME}")

PRODUCER_INTERVAL = float(
    os.getenv("PRODUCER_INTERVAL_SECONDS", "2")
)

MAX_EVENTS = int(
    os.getenv("PRODUCER_MAX_EVENTS", "0")
)

def run_producer():
    events_sent = 0
    symbols = list(stock_prices.keys())

    print("Starting stock price producer...")

    try:
        while MAX_EVENTS == 0 or events_sent < MAX_EVENTS:

            for symbol in symbols:
                price = simulate_price(symbol)

                publish_event(symbol, price)
                events_sent += 1

                if MAX_EVENTS > 0 and events_sent >= MAX_EVENTS:
                    break

            time.sleep(PRODUCER_INTERVAL)

    except KeyboardInterrupt:
        print("\nProducer stopped by user.")

    print(f"Total events sent: {events_sent}")


if __name__ == "__main__":
    run_producer()
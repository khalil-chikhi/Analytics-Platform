import json
import uuid
from ingestion.api_clients.binance_client import get_binance_client
from scripts.config import config
from kafka import KafkaProducer


TOPIC_NAME = "crypto.binance.ticker"


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8")
    )


def build_event(symbol: str, price: str, raw_payload: dict, ingestion_time: str) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "source": "binance",
        "symbol": symbol,
        "price": float(price),
        "event_time": ingestion_time,
        "ingestion_time": ingestion_time,
        "raw_payload": raw_payload
    }


def run():
    client = get_binance_client()
    producer = create_producer()

    response = client.fetch_ticker_prices()
    ingestion_time = response["ingestion_time"]

    for record in response["data"]:
        symbol = record["symbol"]

        event = build_event(
            symbol=symbol,
            price=record["price"],
            raw_payload=record,
            ingestion_time=ingestion_time
        )

        producer.send(
            topic=TOPIC_NAME,
            key=symbol,
            value=event
        )

    producer.flush()
    producer.close()


if __name__ == "__main__":
    run()

import json
from pathlib import Path
from kafka import KafkaConsumer

from scripts.config import config

TOPIC_NAME = "crypto.binance.ticker"


def get_bronze_path(event_time: str) -> Path:
    date = event_time.split("T")[0]

    base_path = Path(config.DATA_LAKE_ROOT)
    return (
        base_path
        / "bronze"
        / "crypto"
        / "binance"
        / "ticker"
        / f"date={date}"
    )


def run():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="bronze-writer"
    )

    for message in consumer:
        event = message.value
        event_time = event["event_time"]

        bronze_path = get_bronze_path(event_time)
        bronze_path.mkdir(parents=True, exist_ok=True)

        file_path = bronze_path / f"{event['event_id']}.json"

        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(event, f)

        print(f"Wrote Bronze event: {file_path}")


if __name__ == "__main__":
    run()

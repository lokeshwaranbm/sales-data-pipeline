#!/usr/bin/env python3
"""Read sales.csv and publish each sales record to the Kafka topic."""

import csv
import json
import os
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaProducer

BASE_DIR = Path(__file__).resolve().parent.parent
CSV_PATH = BASE_DIR / "data" / "sales.csv"

load_dotenv(BASE_DIR / ".env")

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sales_topic")


def main():
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)

    published_count = 0
    try:
        with CSV_PATH.open(mode="r", newline="", encoding="utf-8") as csv_file:
            reader = csv.DictReader(csv_file)

            for row in reader:
                record = {
                    "sale_id": int(row["sale_id"]),
                    "product_name": row["product_name"].strip(),
                    "quantity": int(row["quantity"]),
                    "unit_price": float(row["unit_price"]),
                    "sale_date": row["sale_date"].strip(),
                }

                message = json.dumps(record).encode("utf-8")
                metadata = producer.send(KAFKA_TOPIC, value=message).get(
                    timeout=10
                )
                print(
                    f"Published sale_id={record['sale_id']} "
                    f"product={record['product_name']} "
                    f"to topic={KAFKA_TOPIC} partition={metadata.partition} "
                    f"offset={metadata.offset}"
                )
                published_count += 1
    finally:
        producer.flush()
        producer.close()

    print(f"Finished publishing {published_count} records to {KAFKA_TOPIC}.")


if __name__ == "__main__":
    main()

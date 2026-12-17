#!/usr/bin/env python3
"""Consume sales messages from Kafka and insert them into MySQL."""

import json
import os
from pathlib import Path

import pymysql
from dotenv import load_dotenv
from kafka import KafkaConsumer

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sales_topic")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "sales_consumer_group")

MYSQL_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "sales_db")
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")

INSERT_SQL = """
    INSERT INTO sales (
        sale_id, product_name, quantity, unit_price, sale_date
    )
    VALUES (%s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE sale_id = sale_id
"""


def connect_to_mysql():
    return pymysql.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        charset="utf8mb4",
        autocommit=False,
    )


def main():
    try:
        connection = connect_to_mysql()
    except pymysql.MySQLError as error:
        print(f"Could not connect to MySQL: {error}")
        return

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
    )

    try:
        print(
            f"Listening to Kafka topic '{KAFKA_TOPIC}' as group "
            f"'{KAFKA_GROUP_ID}'. Press Ctrl+C to stop."
        )

        for message in consumer:
            try:
                record = json.loads(message.value.decode("utf-8"))
                if not isinstance(record, dict):
                    raise ValueError("message JSON must be an object")

                values = (
                    int(record["sale_id"]),
                    str(record["product_name"]),
                    int(record["quantity"]),
                    float(record["unit_price"]),
                    str(record["sale_date"]),
                )

                with connection.cursor() as cursor:
                    cursor.execute(INSERT_SQL, values)
                    inserted = cursor.rowcount == 1

                connection.commit()

                if inserted:
                    print(
                        f"Inserted sale_id={values[0]} "
                        f"product={values[1]} into MySQL."
                    )
                else:
                    print(
                        f"Sale sale_id={values[0]} already exists; "
                        "duplicate skipped."
                    )
            except (
                json.JSONDecodeError,
                UnicodeDecodeError,
                KeyError,
                TypeError,
                ValueError,
            ) as error:
                print(
                    f"Skipping malformed message at offset "
                    f"{message.offset}: {error}"
                )
            except pymysql.MySQLError as error:
                connection.rollback()
                print(
                    f"MySQL error for message at offset "
                    f"{message.offset}: {error}"
                )
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()
        connection.close()
        print("Consumer and MySQL connection closed.")


if __name__ == "__main__":
    main()

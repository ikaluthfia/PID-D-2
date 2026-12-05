"""Menyimpan pesan Kafka mentah ke koleksi MongoDB."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from typing import Any


def document_from_message(payload: bytes, ingested_at: datetime) -> dict[str, Any]:
    """Mengubah payload JSON menjadi dokumen dengan waktu penerimaan."""
    message = json.loads(payload.decode("utf-8"))
    if not isinstance(message, dict):
        raise ValueError("Payload Kafka harus berupa objek JSON.")
    return {**message, "ingested_at": ingested_at}


def main() -> None:
    """Mengkonsumsi Kafka dalam batch kecil dan menyimpan dokumen mentah."""
    from kafka import KafkaConsumer
    from pymongo import MongoClient

    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    mongo_client = MongoClient(
        os.environ.get("MONGO_URI", "mongodb://mongodb:27017"),
        serverSelectionTimeoutMS=5000,
    )
    mongo_client.admin.command("ping")
    collection = mongo_client["fleet"]["raw_messages"]
    consumer = KafkaConsumer(
        "telematics.raw",
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        group_id="fleet-mongo-writer",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=100,
    )
    logging.info("Penulis MongoDB siap mengonsumsi telematics.raw")
    try:
        while True:
            polled = consumer.poll(timeout_ms=1000, max_records=100)
            records = [record for partition in polled.values() for record in partition]
            if not records:
                continue
            now = datetime.now(timezone.utc)
            documents = [
                document_from_message(record.value, now) for record in records
            ]
            collection.insert_many(documents, ordered=True)
            consumer.commit()
            logging.info("Menyimpan %d pesan mentah", len(documents))
    finally:
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()

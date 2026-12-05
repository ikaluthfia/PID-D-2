"""Tes fungsi murni penulis Kafka ke MongoDB."""

from datetime import datetime, timezone

from src.bridge.kafka_to_mongo import document_from_message


def test_document_keeps_message_and_adds_ingestion_time() -> None:
    """Dokumen Mongo mempertahankan payload dan menambah ingested_at."""
    payload = b'{"device_id":"TRK-001","seq":1,"data":{"status":"DRIVING"}}'
    ingested_at = datetime(2026, 12, 3, tzinfo=timezone.utc)

    document = document_from_message(payload, ingested_at)

    assert document["device_id"] == "TRK-001"
    assert document["seq"] == 1
    assert document["data"] == {"status": "DRIVING"}
    assert document["ingested_at"] == ingested_at

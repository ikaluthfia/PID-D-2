"""Meneruskan payload MQTT telematika ke Kafka tanpa mengubah isi pesan."""

from __future__ import annotations

import json
import logging
import os
from typing import Any


def device_key(payload: bytes) -> bytes:
    """Mengambil device_id sebagai key Kafka dari payload JSON."""
    message = json.loads(payload)
    device_id = message.get("device_id")
    if not isinstance(device_id, str) or not device_id:
        raise ValueError("Payload MQTT tidak memiliki device_id yang valid.")
    return device_id.encode("utf-8")


def main() -> None:
    """Berlangganan MQTT dan menerbitkan payload mentah ke Kafka."""
    import paho.mqtt.client as mqtt
    from kafka import KafkaProducer

    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    producer = KafkaProducer(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
    )

    def on_connect(
        client: Any,
        userdata: Any,
        flags: Any,
        reason_code: Any,
        properties: Any,
    ) -> None:
        if reason_code.is_failure:
            logging.error("Koneksi MQTT gagal: %s", reason_code)
            return
        result, _ = client.subscribe("fleet/truck/+/telemetry", qos=1)
        if result != mqtt.MQTT_ERR_SUCCESS:
            logging.error("Gagal subscribe MQTT, kode=%s", result)
        else:
            logging.info("Subscribe ke fleet/truck/+/telemetry")

    def on_disconnect(
        client: Any,
        userdata: Any,
        disconnect_flags: Any,
        reason_code: Any,
        properties: Any,
    ) -> None:
        logging.warning("Koneksi MQTT bridge terputus: %s", reason_code)

    def on_message(client: Any, userdata: Any, mqtt_message: Any) -> None:
        try:
            key = device_key(mqtt_message.payload)
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
            logging.error("Payload MQTT tidak valid: %s", error)
            return
        future = producer.send(
            "telematics.raw",
            key=key,
            value=mqtt_message.payload,
        )
        future.add_errback(
            lambda error: logging.error("Pengiriman Kafka gagal: %s", error)
        )

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="fleet-mqtt-kafka-bridge",
    )
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.connect_async(
        os.environ.get("MQTT_HOST", "mosquitto"),
        int(os.environ.get("MQTT_PORT", "1883")),
        keepalive=60,
    )
    try:
        client.loop_forever(retry_first_connection=True)
    finally:
        producer.flush(timeout=15)
        producer.close(timeout=15)


if __name__ == "__main__":
    main()

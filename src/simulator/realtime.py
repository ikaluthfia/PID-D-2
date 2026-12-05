"""Mengirim telematika truk secara terus-menerus ke broker MQTT."""

from __future__ import annotations

import heapq
import json
import logging
import os
import random
import signal
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping, Any

from src.simulator.generate_sample import (
    DEFAULT_DIRTY_PERCENTAGES,
    DIRTY_TYPES,
    apply_dirty_type,
    choose_dirty_type,
    create_message,
    load_config,
    load_routes,
    make_trucks,
)


def dirty_percentages_from_env(environ: Mapping[str, str]) -> dict[str, float]:
    """Membaca persentase data kotor dari lingkungan dengan nilai baku."""
    percentages: dict[str, float] = {}
    for dirty_type in DIRTY_TYPES:
        try:
            value = float(environ.get(f"{dirty_type}_PCT", DEFAULT_DIRTY_PERCENTAGES[dirty_type]))
        except ValueError as error:
            raise ValueError(f"{dirty_type}_PCT harus berupa angka.") from error
        if not 0 <= value <= 100:
            raise ValueError(f"{dirty_type}_PCT harus berada pada 0..100.")
        percentages[dirty_type] = value
    if sum(percentages.values()) > 100:
        raise ValueError("Jumlah persentase data kotor tidak boleh melebihi 100.")
    return percentages


def mqtt_topic(device_id: str) -> str:
    """Membuat topik MQTT telemetri untuk sebuah truk."""
    return f"fleet/truck/{device_id}/telemetry"


def encode_message(message: dict[str, Any]) -> bytes:
    """Mengubah pesan telematika menjadi JSON UTF-8 ringkas."""
    return json.dumps(message, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def main() -> None:
    """Mengirim pesan semua truk satu kali per detik."""
    import paho.mqtt.client as mqtt

    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    config = load_config()
    routes = load_routes()
    rng = random.Random(int(os.environ.get("SIMULATOR_SEED", config.get("seed", 42))))
    percentages = dirty_percentages_from_env(os.environ)
    trucks = make_trucks(routes, rng)
    sequences = [0] * len(trucks)
    step_seconds = 1
    fuel_window_start: dict[str, float] = {}
    pending_late: list[tuple[float, int, str, bytes]] = []
    late_order = 0
    stop_event = threading.Event()
    truth_path = Path("/data/truth_log.jsonl")
    truth_path.parent.mkdir(parents=True, exist_ok=True)

    def request_stop(signum: int, frame: Any) -> None:
        stop_event.set()

    def on_connect(
        client: Any,
        userdata: Any,
        flags: Any,
        reason_code: Any,
        properties: Any,
    ) -> None:
        if reason_code.is_failure:
            logging.error("Koneksi MQTT gagal: %s", reason_code)
        else:
            logging.info("Terhubung ke broker MQTT %s", os.environ.get("MQTT_HOST", "mosquitto"))

    def on_disconnect(
        client: Any,
        userdata: Any,
        disconnect_flags: Any,
        reason_code: Any,
        properties: Any,
    ) -> None:
        logging.warning("Koneksi MQTT terputus: %s; mencoba sambung ulang", reason_code)

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="fleet-realtime-simulator",
    )
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.connect_async(
        os.environ.get("MQTT_HOST", "mosquitto"),
        int(os.environ.get("MQTT_PORT", "1883")),
        keepalive=60,
    )
    client.loop_start()
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    def publish(topic: str, payload: bytes) -> None:
        while not stop_event.is_set():
            if not client.is_connected():
                stop_event.wait(0.25)
                continue
            result = client.publish(topic, payload, qos=1)
            if result.rc == mqtt.MQTT_ERR_SUCCESS:
                return
            logging.warning("Publikasi MQTT gagal (%s); mencoba ulang", result.rc)
            stop_event.wait(0.25)

    try:
        with truth_path.open("a", encoding="utf-8", buffering=1) as truth_file:
            next_tick = time.monotonic()
            while not stop_event.is_set():
                if not client.is_connected():
                    stop_event.wait(0.25)
                    continue
                timestamp = datetime.now(timezone.utc)
                for truck_index, truck in enumerate(trucks):
                    if stop_event.is_set():
                        break
                    sequences[truck_index] += 1
                    message = create_message(
                        truck,
                        sequences[truck_index],
                        timestamp,
                        step_seconds,
                        rng,
                        None,
                        fuel_window_start,
                    )
                    dirty_type = choose_dirty_type(rng, percentages)
                    if dirty_type is not None:
                        message = apply_dirty_type(message, dirty_type)
                        truth_file.write(
                            json.dumps(
                                {
                                    "device_id": message["device_id"],
                                    "seq": message["seq"],
                                    "jenis": dirty_type,
                                },
                                separators=(",", ":"),
                            )
                            + "\n"
                        )
                    topic = mqtt_topic(message["device_id"])
                    payload = encode_message(message)
                    if dirty_type == "LATE_MESSAGE":
                        late_order += 1
                        due = time.monotonic() + rng.uniform(5, 90)
                        heapq.heappush(
                            pending_late, (due, late_order, topic, payload)
                        )
                        continue
                    publish(topic, payload)
                    if dirty_type == "DUPLICATE":
                        publish(topic, payload)

                now = time.monotonic()
                while pending_late and pending_late[0][0] <= now:
                    _, _, topic, payload = heapq.heappop(pending_late)
                    publish(topic, payload)

                next_tick += 1
                delay = next_tick - time.monotonic()
                if delay > 0:
                    stop_event.wait(delay)
                else:
                    next_tick = time.monotonic()
    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()

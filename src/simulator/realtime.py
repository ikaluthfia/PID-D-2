"""Mengirim telematika truk secara terus-menerus ke broker MQTT."""

from __future__ import annotations

import heapq
import json
import logging
import math
import os
import random
import signal
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from src.simulator.generate_sample import (
    DEFAULT_DIRTY_PERCENTAGES,
    DIRTY_TYPES,
    apply_dirty_type,
    choose_dirty_type,
    choose_driving_event,
    create_message,
    driving_event_truth,
    fuel_drop_is_complete,
    fuel_drop_settings,
    fuel_drop_truth,
    inject_event,
    load_config,
    load_routes,
    make_trucks,
    overspeed_speed_at,
    start_fuel_drop,
)

FUEL_DROP_WINDOW_ALIGNMENT_PADDING_SECONDS = 60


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


def realtime_fuel_drop_settings(
    environ: Mapping[str, str], config: dict[str, Any]
) -> dict[str, float]:
    """Membaca persentase dan frekuensi fuel drop real-time."""
    settings = fuel_drop_settings(config)
    try:
        min_drop_pct = float(
            environ.get("FUEL_DROP_MIN_PCT", settings["min_drop_pct"])
        )
        max_drop_pct = float(
            environ.get("FUEL_DROP_MAX_PCT", settings["max_drop_pct"])
        )
        interval_min = float(
            environ.get(
                "FUEL_DROP_INTERVAL_MIN", settings["realtime_interval_min"]
            )
        )
    except ValueError as error:
        raise ValueError("Nilai lingkungan FUEL_DROP harus berupa angka.") from error
    if (
        not math.isfinite(min_drop_pct)
        or not math.isfinite(max_drop_pct)
        or not 0 < min_drop_pct <= max_drop_pct < 100
    ):
        raise ValueError("Persentase fuel drop harus berada di atas 0 dan di bawah 100.")
    if not math.isfinite(interval_min) or interval_min <= 0:
        raise ValueError("FUEL_DROP_INTERVAL_MIN harus lebih besar dari 0.")
    return {
        "min_drop_pct": min_drop_pct,
        "max_drop_pct": max_drop_pct,
        "duration_min": settings["duration_min"],
        "interval_min": interval_min,
    }


def realtime_driving_event_settings(environ: Mapping[str, str]) -> dict[str, float]:
    """Membaca interval event mengemudi dari lingkungan."""
    try:
        interval_min = float(environ.get("DRIVING_EVENT_INTERVAL_MIN", "3"))
        interval_max = float(environ.get("DRIVING_EVENT_INTERVAL_MAX", "6"))
    except ValueError as error:
        raise ValueError("Interval event mengemudi harus berupa angka.") from error
    if (
        not math.isfinite(interval_min)
        or not math.isfinite(interval_max)
        or interval_min <= 0
        or interval_max < interval_min
    ):
        raise ValueError("Rentang interval event harus positif dan berurutan.")
    return {"interval_min": interval_min, "interval_max": interval_max}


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
    fuel_settings = realtime_fuel_drop_settings(os.environ, config)
    driving_event_settings = realtime_driving_event_settings(os.environ)
    trucks = make_trucks(routes, rng)
    sequences = [0] * len(trucks)
    step_seconds = 1
    active_fuel_drops: dict[str, dict[str, Any]] = {}
    active_overspeeds: dict[str, dict[str, Any]] = {}
    next_driving_event_due = {
        truck["device_id"]: time.monotonic()
        + rng.uniform(0, driving_event_settings["interval_max"] * 60)
        for truck in trucks
    }
    next_fuel_drop_due = time.monotonic() + rng.uniform(
        fuel_settings["interval_min"] * 0.85,
        fuel_settings["interval_min"] * 1.25,
    ) * 60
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
        with (
            truth_path.open("a", encoding="utf-8", buffering=1) as truth_file,
            Path("/data/events_truth.jsonl").open(
                "a", encoding="utf-8", buffering=1
            ) as events_truth_file,
        ):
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
                    device_id = truck["device_id"]
                    fuel_drop = active_fuel_drops.get(device_id)
                    overspeed = active_overspeeds.get(device_id)
                    speed_override = None
                    if overspeed is not None:
                        overspeed["elapsed_seconds"] += step_seconds
                        speed_override = overspeed_speed_at(
                            overspeed["start_speed_kmh"],
                            overspeed["target_speed_kmh"],
                            overspeed["elapsed_seconds"],
                            overspeed["ramp_seconds"],
                            overspeed["hold_seconds"],
                        )
                    message = create_message(
                        truck,
                        sequences[truck_index],
                        timestamp,
                        step_seconds,
                        rng,
                        fuel_drop,
                        force_driving=overspeed is not None,
                        speed_kmh_override=speed_override,
                    )
                    if (
                        fuel_drop is None
                        and not active_fuel_drops
                        and time.monotonic() >= next_fuel_drop_due
                        and message["data"]["status"] == "STOPPED"
                    ):
                        fuel_drop = start_fuel_drop(
                            truck,
                            timestamp,
                            rng,
                            fuel_settings["min_drop_pct"],
                            fuel_settings["max_drop_pct"],
                            int(fuel_settings["duration_min"] * 60),
                            stop_padding_seconds=FUEL_DROP_WINDOW_ALIGNMENT_PADDING_SECONDS,
                        )
                        fuel_drop["start_seq"] = message["seq"]
                        active_fuel_drops[truck["device_id"]] = fuel_drop
                        message = create_message(
                            truck,
                            sequences[truck_index],
                            timestamp,
                            step_seconds,
                            rng,
                            fuel_drop,
                        )

                    dirty_type = None
                    if overspeed is None and fuel_drop is None:
                        dirty_type = choose_dirty_type(rng, percentages)

                    if overspeed is not None:
                        message = inject_event(
                            message, "OVERSPEED", speed_kmh=speed_override
                        )
                        if speed_override is not None and speed_override > 90:
                            if not overspeed["truth_written"]:
                                events_truth_file.write(
                                    json.dumps(
                                        driving_event_truth(message, "OVERSPEED"),
                                        separators=(",", ":"),
                                    )
                                    + "\n"
                                )
                                overspeed["truth_written"] = True
                        if overspeed["elapsed_seconds"] >= (
                            2 * overspeed["ramp_seconds"]
                            + overspeed["hold_seconds"]
                        ):
                            active_overspeeds.pop(device_id)
                            interval_seconds = rng.uniform(
                                driving_event_settings["interval_min"] * 60,
                                driving_event_settings["interval_max"] * 60,
                            )
                            next_driving_event_due[device_id] = (
                                time.monotonic() + interval_seconds
                            )
                    elif (
                        dirty_type is None
                        and fuel_drop is None
                        and message["data"]["status"] == "DRIVING"
                        and time.monotonic() >= next_driving_event_due[device_id]
                    ):
                        event_type = choose_driving_event(rng)
                        if event_type == "OVERSPEED":
                            active_overspeeds[device_id] = {
                                "start_speed_kmh": message["data"]["speed_kmh"],
                                "target_speed_kmh": rng.uniform(92.0, 110.0),
                                "ramp_seconds": 12,
                                "hold_seconds": rng.randint(4, 7),
                                "elapsed_seconds": 0,
                                "truth_written": False,
                            }
                        else:
                            message = inject_event(message, event_type, rng)
                            events_truth_file.write(
                                json.dumps(
                                    driving_event_truth(message, event_type),
                                    separators=(",", ":"),
                                )
                                + "\n"
                            )
                            interval_seconds = rng.uniform(
                                driving_event_settings["interval_min"] * 60,
                                driving_event_settings["interval_max"] * 60,
                            )
                            next_driving_event_due[device_id] = (
                                time.monotonic() + interval_seconds
                            )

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
                    if fuel_drop is not None and fuel_drop_is_complete(
                        fuel_drop, timestamp
                    ):
                        fuel_drop["end_seq"] = message["seq"]
                        events_truth_file.write(
                            json.dumps(
                                fuel_drop_truth(fuel_drop, timestamp),
                                separators=(",", ":"),
                            )
                            + "\n"
                        )
                        active_fuel_drops.pop(truck["device_id"])
                        interval_min = fuel_settings["interval_min"]
                        next_fuel_drop_due = time.monotonic() + rng.uniform(
                            interval_min * 0.85, interval_min * 1.25
                        ) * 60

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

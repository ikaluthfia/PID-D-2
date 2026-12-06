"""Membuat data contoh telematika armada truk logistik."""

from __future__ import annotations

import heapq
import json
import math
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml


ROOT = Path(__file__).resolve().parents[2]
SIMULATOR_DIR = Path(__file__).resolve().parent
OUTPUT_DIR = ROOT / "data" / "sample"
DIRTY_TYPES = ("GPS_JUMP", "NULL_COORD", "DUPLICATE", "LATE_MESSAGE")
EVENT_TYPES = ("HARSH_BRAKING", "HARSH_ACCEL", "OVERSPEED")
TRUCK_COUNT = 20
DEFAULT_DIRTY_PERCENTAGES = {
    "GPS_JUMP": 0.5,
    "NULL_COORD": 0.5,
    "DUPLICATE": 1.0,
    "LATE_MESSAGE": 1.0,
}


def load_config() -> dict[str, Any]:
    """Membaca seed dan persentase data kotor dari config.yaml."""
    with (SIMULATOR_DIR / "config.yaml").open(encoding="utf-8") as file:
        config = yaml.safe_load(file)
    if not isinstance(config, dict):
        raise ValueError("config.yaml harus berisi mapping YAML.")
    percentages = config.get("dirty_percentages")
    if not isinstance(percentages, dict):
        raise ValueError("config.yaml harus memiliki dirty_percentages.")
    for dirty_type in DIRTY_TYPES:
        value = percentages.get(dirty_type)
        if not isinstance(value, (int, float)) or not 0 <= value <= 100:
            raise ValueError(f"Persentase {dirty_type} harus berada pada 0..100.")
    return config


def load_routes() -> list[dict[str, Any]]:
    """Membaca dan memvalidasi daftar rute."""
    with (SIMULATOR_DIR / "routes.json").open(encoding="utf-8") as file:
        routes = json.load(file)
    if not isinstance(routes, list) or len(routes) < 3:
        raise ValueError("routes.json harus memuat sedikitnya tiga rute.")
    for route in routes:
        waypoints = route.get("waypoints", [])
        if not 20 <= len(waypoints) <= 50:
            raise ValueError(f"Rute {route.get('route_id')} harus memiliki 20-50 waypoint.")
    return routes


def haversine_km(point_a: tuple[float, float], point_b: tuple[float, float]) -> float:
    """Menghitung jarak dua koordinat dalam kilometer."""
    lat_a, lon_a = map(math.radians, point_a)
    lat_b, lon_b = map(math.radians, point_b)
    delta_lat = lat_b - lat_a
    delta_lon = lon_b - lon_a
    value = (
        math.sin(delta_lat / 2) ** 2
        + math.cos(lat_a) * math.cos(lat_b) * math.sin(delta_lon / 2) ** 2
    )
    return 6371.0 * 2 * math.asin(math.sqrt(value))


class RoutePath:
    """Jalur rute dengan interpolasi linear berdasarkan jarak waypoint."""

    def __init__(self, waypoints: list[list[float]]) -> None:
        self.points = [(float(lat), float(lon)) for lat, lon in waypoints]
        self.segment_lengths = [
            haversine_km(self.points[index], self.points[index + 1])
            for index in range(len(self.points) - 1)
        ]
        self.total_km = sum(self.segment_lengths)

    def position(self, distance_km: float) -> tuple[float, float]:
        """Mengembalikan koordinat pada jarak rute tertentu."""
        remaining = distance_km % (2 * self.total_km)
        if remaining > self.total_km:
            remaining = 2 * self.total_km - remaining
        for index, segment_km in enumerate(self.segment_lengths):
            if remaining <= segment_km:
                ratio = remaining / segment_km if segment_km else 0.0
                start = self.points[index]
                end = self.points[index + 1]
                return (
                    start[0] + (end[0] - start[0]) * ratio,
                    start[1] + (end[1] - start[1]) * ratio,
                )
            remaining -= segment_km
        return self.points[-1]


def rounded_count(total: int, percentage: float) -> int:
    """Membulatkan jumlah sisipan ke bilangan terdekat."""
    return int(total * percentage / 100 + 0.5)


def fuel_drop_settings(config: dict[str, Any]) -> dict[str, float]:
    """Membaca jumlah dan durasi sisipan fuel drop dari konfigurasi."""
    settings = {
        "sample_events_per_3h": 1.0,
        "min_drop_pct": 12.0,
        "max_drop_pct": 25.0,
        "duration_min": 5.0,
        "realtime_interval_min": 12.0,
    }
    configured = config.get("fuel_drop", {})
    if not isinstance(configured, dict):
        raise ValueError("fuel_drop harus berupa mapping YAML.")
    settings.update(configured)
    for key in settings:
        try:
            settings[key] = float(settings[key])
        except (TypeError, ValueError) as error:
            raise ValueError(f"Nilai fuel_drop {key} harus berupa angka.") from error
        if not math.isfinite(settings[key]):
            raise ValueError(f"Nilai fuel_drop {key} harus berupa angka terbatas.")
    if (
        settings["sample_events_per_3h"] < 0
        or not settings["sample_events_per_3h"].is_integer()
    ):
        raise ValueError("sample_events_per_3h harus bilangan bulat non-negatif.")
    if not 0 < settings["min_drop_pct"] <= settings["max_drop_pct"] < 100:
        raise ValueError("Rentang persen fuel drop harus berada di atas 0 dan di bawah 100.")
    if settings["duration_min"] <= 0 or settings["realtime_interval_min"] <= 0:
        raise ValueError("Durasi dan interval fuel drop harus lebih besar dari 0.")
    return settings


def start_fuel_drop(
    truck: dict[str, Any],
    start_time: datetime,
    rng: random.Random,
    min_drop_pct: float = 12.0,
    max_drop_pct: float = 25.0,
    duration_seconds: int = 300,
    stop_padding_seconds: int = 0,
) -> dict[str, Any]:
    """Membuat keadaan fuel drop dengan durasi berhenti opsional setelah penurunan."""
    if not 0 < min_drop_pct <= max_drop_pct < 100:
        raise ValueError("Persentase fuel drop harus berada di atas 0 dan di bawah 100.")
    if duration_seconds <= 0 or stop_padding_seconds < 0:
        raise ValueError("Durasi fuel drop harus positif dan padding tidak negatif.")
    return {
        "device_id": truck["device_id"],
        "start_time": start_time,
        "start_fuel_l": float(truck["fuel_l"]),
        "drop_pct": rng.uniform(min_drop_pct, max_drop_pct),
        "duration_seconds": duration_seconds,
        "stop_duration_seconds": duration_seconds + stop_padding_seconds,
    }


def fuel_drop_fuel_at(state: dict[str, Any], timestamp: datetime) -> float:
    """Menghitung BBM pada waktu tertentu selama penurunan fuel drop."""
    elapsed = max(0.0, (timestamp - state["start_time"]).total_seconds())
    progress = min(elapsed / state["duration_seconds"], 1.0)
    return state["start_fuel_l"] * (
        1 - (state["drop_pct"] / 100) * progress
    )


def fuel_drop_is_complete(state: dict[str, Any], timestamp: datetime) -> bool:
    """Memeriksa apakah durasi fuel drop sudah selesai."""
    return (timestamp - state["start_time"]).total_seconds() >= state.get(
        "stop_duration_seconds", state["duration_seconds"]
    )


def fuel_drop_truth(state: dict[str, Any], end_time: datetime) -> dict[str, Any]:
    """Membentuk catatan truth untuk satu event fuel drop."""
    return {
        "device_id": state["device_id"],
        "seq": state.get("end_seq", state.get("start_seq")),
        "timestamp": timestamp_text(end_time),
        "event_type": "FUEL_DROP",
        "start_time": timestamp_text(state["start_time"]),
        "end_time": timestamp_text(end_time),
        "persen_turun": round(state["drop_pct"], 2),
    }


def choose_dirty_type(
    rng: random.Random, percentages: dict[str, float]
) -> str | None:
    """Memilih satu jenis data kotor berdasarkan persentase kumulatif."""
    total_percentage = sum(float(percentages[item]) for item in DIRTY_TYPES)
    if not 0 <= total_percentage <= 100:
        raise ValueError("Jumlah persentase data kotor harus berada pada 0..100.")
    draw = rng.random() * 100
    boundary = 0.0
    for dirty_type in DIRTY_TYPES:
        boundary += float(percentages[dirty_type])
        if draw < boundary:
            return dirty_type
    return None


def apply_dirty_type(
    message: dict[str, Any], dirty_type: str
) -> dict[str, Any]:
    """Membuat salinan pesan dengan perubahan koordinat untuk data kotor."""
    if dirty_type not in DIRTY_TYPES:
        raise ValueError(f"Jenis data kotor tidak dikenal: {dirty_type}")
    result = {**message, "data": message["data"].copy()}
    if dirty_type == "GPS_JUMP":
        longitude = result["data"]["lon"]
        result["data"]["lon"] = round(
            longitude + 0.6 if longitude <= 112.3 else longitude - 0.6, 6
        )
    elif dirty_type == "NULL_COORD":
        result["data"]["lat"] = None
    return result


def timestamp_text(value: datetime) -> str:
    """Mengubah waktu UTC menjadi format ISO 8601 berakhiran Z."""
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def make_trucks(routes: list[dict[str, Any]], rng: random.Random) -> list[dict[str, Any]]:
    """Membuat armada dengan plat, tangki, rute, dan posisi awal yang unik/acak."""
    route_paths = [RoutePath(route["waypoints"]) for route in routes]
    trucks = []
    for index in range(TRUCK_COUNT):
        route_index = rng.randrange(len(routes))
        route_path = route_paths[route_index]
        trucks.append(
            {
                "device_id": f"TRK-{index + 1:03d}",
                "vehicle_id": f"B {9001 + index} KX",
                "tank_capacity_l": rng.randint(200, 400),
                "fuel_l": rng.uniform(120, 280),
                "route_path": route_path,
                "distance_km": rng.uniform(0, route_path.total_km),
                "route_index": route_index,
            }
        )
        trucks[-1]["fuel_l"] = min(
            trucks[-1]["fuel_l"], float(trucks[-1]["tank_capacity_l"])
        )
    return trucks


def choose_event_targets(
    total: int,
    rng: random.Random,
    include_fuel_drop: bool,
    step_seconds: int = 10,
    start_time: datetime | None = None,
    fuel_drop_events: int = 3,
    min_drop_pct: float = 12.0,
    max_drop_pct: float = 25.0,
    duration_seconds: int = 300,
) -> tuple[dict[int, str], dict[int, dict[str, Any]]]:
    """Memilih indeks pesan untuk event lalu menetapkan rentang FUEL_DROP."""
    event_targets: dict[int, str] = {}
    fuel_windows: dict[int, dict[str, Any]] = {}
    reserved: set[int] = set()
    if include_fuel_drop:
        if step_seconds <= 0 or duration_seconds <= 0 or fuel_drop_events < 0:
            raise ValueError(
                "Interval dan durasi harus positif, serta jumlah event tidak negatif."
            )
        steps = total // TRUCK_COUNT
        duration_steps, remainder = divmod(duration_seconds, step_seconds)
        if remainder:
            raise ValueError("Durasi fuel drop harus kelipatan interval pesan.")
        if fuel_drop_events > max(0, steps - duration_steps):
            raise ValueError("Jumlah fuel drop melebihi slot waktu yang tersedia.")
        if start_time is None:
            start_time = datetime(2026, 12, 2, 21, tzinfo=timezone.utc)

        if fuel_drop_events == 0:
            return event_targets, fuel_windows

        chosen_starts: list[tuple[int, int]] = []
        candidates = [
            (start_step, truck_index)
            for start_step in range(max(1, steps - duration_steps))
            for truck_index in range(TRUCK_COUNT)
        ]
        rng.shuffle(candidates)
        for start_step, truck_index in candidates:
            end_step = start_step + duration_steps
            overlaps = any(
                selected_truck == truck_index
                and not (
                    end_step < selected_start
                    or start_step > selected_start + duration_steps
                )
                for selected_start, selected_truck in chosen_starts
            )
            if overlaps:
                continue
            chosen_starts.append((start_step, truck_index))
            if len(chosen_starts) == fuel_drop_events:
                break
        if len(chosen_starts) != fuel_drop_events:
            raise ValueError("Tidak cukup slot untuk menyisipkan fuel drop.")

        for start_step, truck_index in chosen_starts:
            start_index = start_step * TRUCK_COUNT + truck_index
            event_start = start_time + timedelta(seconds=start_step * step_seconds)
            state = {
                "device_id": f"TRK-{truck_index + 1:03d}",
                "start_time": event_start,
                "start_fuel_l": None,
                "drop_pct": rng.uniform(min_drop_pct, max_drop_pct),
                "duration_seconds": duration_seconds,
            }
            end_index = (start_step + duration_steps) * TRUCK_COUNT + truck_index
            event_targets[end_index] = "FUEL_DROP"
            for offset in range(duration_steps + 1):
                index = start_index + offset * TRUCK_COUNT
                fuel_windows[index] = state
                reserved.add(index)

    if not include_fuel_drop:
        available = [index for index in range(TRUCK_COUNT, total) if index not in reserved]
        for event_type, count in (
            ("HARSH_BRAKING", 40),
            ("HARSH_ACCEL", 30),
            ("OVERSPEED", 40),
        ):
            selected = rng.sample(available, count)
            selected_set = set(selected)
            available = [index for index in available if index not in selected_set]
            for index in selected:
                event_targets[index] = event_type
    return event_targets, fuel_windows


def choose_dirty_targets(
    total: int,
    percentages: dict[str, float],
    rng: random.Random,
    reserved: set[int],
    excluded_late_targets: set[int] | None = None,
    late_spacing_steps: int = 0,
) -> dict[int, str]:
    """Memilih pesan dasar untuk setiap jenis sisipan data kotor."""
    targets: dict[int, str] = {}
    available = [index for index in range(total) if index not in reserved]
    for dirty_type in DIRTY_TYPES:
        candidates = available
        if dirty_type == "GPS_JUMP":
            candidates = [index for index in available if index >= TRUCK_COUNT]
        if dirty_type == "LATE_MESSAGE":
            candidates = [
                index for index in candidates if index < total - TRUCK_COUNT
            ]
            if excluded_late_targets:
                candidates = [
                    index for index in candidates if index not in excluded_late_targets
                ]
        count = rounded_count(total, float(percentages[dirty_type]))
        if count > len(candidates):
            raise ValueError(f"Tidak cukup pesan untuk menyisipkan {dirty_type}.")
        if dirty_type == "LATE_MESSAGE" and late_spacing_steps:
            rng.shuffle(candidates)
            selected = []
            selected_steps: set[tuple[int, int]] = set()
            for index in candidates:
                step, truck_index = divmod(index, TRUCK_COUNT)
                too_close = any(
                    (step + offset, truck_index) in selected_steps
                    for offset in range(-late_spacing_steps, late_spacing_steps + 1)
                )
                if not too_close:
                    selected.append(index)
                    selected_steps.add((step, truck_index))
                    if len(selected) == count:
                        break
            if len(selected) != count:
                raise ValueError(
                    "Tidak cukup pesan untuk menyisipkan LATE_MESSAGE dengan jarak aman."
                )
        else:
            selected = rng.sample(candidates, count)
        selected_set = set(selected)
        for index in selected:
            targets[index] = dirty_type
        available = [index for index in available if index not in selected_set]
    return targets


def create_message(
    truck: dict[str, Any],
    seq: int,
    timestamp: datetime,
    step_seconds: int,
    rng: random.Random,
    fuel_drop: dict[str, Any] | None,
    force_driving: bool = False,
    speed_kmh_override: float | None = None,
    force_status: str | None = None,
) -> dict[str, Any]:
    """Membuat satu pesan telematika dan memperbarui keadaan truk."""
    if force_status not in {None, "DRIVING", "STOPPED", "REFUEL"}:
        raise ValueError("force_status harus DRIVING, STOPPED, atau REFUEL.")
    if force_driving and force_status is not None:
        raise ValueError("force_driving dan force_status tidak boleh dipakai bersama.")

    if fuel_drop is not None:
        if fuel_drop["start_fuel_l"] is None:
            fuel_drop["start_fuel_l"] = float(truck["fuel_l"])
        speed = 0.5
        status = "STOPPED"
        accel = rng.uniform(-0.2, 0.2)
        truck["fuel_l"] = fuel_drop_fuel_at(fuel_drop, timestamp)
    else:
        if force_driving or force_status == "DRIVING":
            status = "DRIVING"
            speed = (
                float(speed_kmh_override)
                if speed_kmh_override is not None
                else rng.uniform(20.0, 88.0)
            )
        elif force_status == "STOPPED":
            status = "STOPPED"
            speed = 0.0
        elif force_status == "REFUEL":
            status = "REFUEL"
            speed = 0.0
            truck["fuel_l"] = min(
                float(truck["tank_capacity_l"]),
                truck["fuel_l"] + step_seconds * 0.1,
            )
        else:
            status_roll = rng.random()
            if status_roll < 0.04:
                status = "STOPPED"
                speed = 0.0
            elif status_roll < 0.0405:
                status = "REFUEL"
                speed = 0.0
                truck["fuel_l"] = min(
                    float(truck["tank_capacity_l"]),
                    truck["fuel_l"] + step_seconds * 0.1,
                )
            else:
                status = "DRIVING"
                speed = rng.uniform(20.0, 88.0)
        if force_driving and speed_kmh_override is not None:
            previous_speed = float(truck.get("last_speed_kmh", speed))
            accel = (speed - previous_speed) / (3.6 * step_seconds)
        else:
            accel = rng.uniform(-3.0, 2.5)
        if status == "DRIVING":
            distance = speed * step_seconds / 3600
            truck["distance_km"] += distance
            truck["fuel_l"] = max(0.0, truck["fuel_l"] - distance * 0.3)
        truck["last_speed_kmh"] = speed

    lat, lon = truck["route_path"].position(truck["distance_km"])
    fuel_l = round(truck["fuel_l"], 2)
    data = {
        "lat": round(lat, 6),
        "lon": round(lon, 6),
        "speed_kmh": round(speed, 2),
        "fuel_l": fuel_l,
        "fuel_pct": round(fuel_l / truck["tank_capacity_l"] * 100, 2),
        "engine_temp_c": round(rng.uniform(80.0, 100.0), 1),
        "rpm": int(round(750 + speed * 24)) if status == "DRIVING" else 750,
        "accel_ms2": round(accel, 2),
        "status": status,
    }
    return {
        "device_id": truck["device_id"],
        "device_type": "telematics",
        "vehicle_id": truck["vehicle_id"],
        "timestamp": timestamp_text(timestamp),
        "seq": seq,
        "data": data,
    }


def choose_driving_event(rng: random.Random) -> str:
    """Memilih satu jenis event mengemudi secara acak."""
    return rng.choice(EVENT_TYPES)


def overspeed_speed_at(
    start_speed_kmh: float,
    target_speed_kmh: float,
    elapsed_seconds: int,
    ramp_seconds: int = 12,
    hold_seconds: int = 5,
) -> float:
    """Menghitung kecepatan overspeed dengan kenaikan dan penurunan bertahap."""
    if (
        not math.isfinite(start_speed_kmh)
        or not math.isfinite(target_speed_kmh)
        or not 0 <= start_speed_kmh <= 110
        or not 92 <= target_speed_kmh <= 110
        or elapsed_seconds < 0
        or ramp_seconds <= 0
        or hold_seconds < 0
    ):
        raise ValueError("Parameter overspeed berada di luar rentang yang diizinkan.")
    if elapsed_seconds < ramp_seconds:
        ratio = elapsed_seconds / ramp_seconds
        return start_speed_kmh + (target_speed_kmh - start_speed_kmh) * ratio
    if elapsed_seconds < ramp_seconds + hold_seconds:
        return target_speed_kmh
    ratio = min((elapsed_seconds - ramp_seconds - hold_seconds) / ramp_seconds, 1.0)
    return target_speed_kmh + (start_speed_kmh - target_speed_kmh) * ratio


def inject_event(
    message: dict[str, Any],
    event_type: str,
    rng: random.Random | None = None,
    speed_kmh: float | None = None,
) -> dict[str, Any]:
    """Menerapkan nilai event sengaja pada pesan."""
    data = message["data"]
    if event_type == "HARSH_BRAKING":
        data["accel_ms2"] = round(rng.uniform(-6.0, -3.8), 2) if rng else -4.5
    elif event_type == "HARSH_ACCEL":
        data["accel_ms2"] = round(rng.uniform(3.2, 5.0), 2) if rng else 3.8
    elif event_type == "OVERSPEED":
        if speed_kmh is None:
            speed_kmh = rng.uniform(92.0, 110.0) if rng else 96.0
        data["speed_kmh"] = round(speed_kmh, 2)
    else:
        raise ValueError(f"Jenis event tidak dikenal: {event_type}")
    return message


def driving_event_truth(message: dict[str, Any], event_type: str) -> dict[str, Any]:
    """Membentuk catatan truth untuk event mengemudi real-time."""
    value_key = "speed_kmh" if event_type == "OVERSPEED" else "accel_ms2"
    return {
        "jenis": event_type,
        "device_id": message["device_id"],
        "seq": message["seq"],
        "timestamp": message["timestamp"],
        "nilai": message["data"][value_key],
    }


def write_jsonl(file: Any, value: dict[str, Any]) -> None:
    """Menulis satu objek JSON sebagai satu baris."""
    file.write(json.dumps(value, separators=(",", ":"), ensure_ascii=False) + "\n")


def generate_dataset(
    name: str,
    start: datetime,
    end: datetime,
    step_seconds: int,
    config: dict[str, Any],
    routes: list[dict[str, Any]],
    seed_offset: int,
    include_fuel_drop: bool = False,
) -> None:
    """Menghasilkan pesan, truth log, dan metadata untuk satu rentang waktu."""
    rng = random.Random(int(config.get("seed", 42)) + seed_offset)
    steps = int((end - start).total_seconds() // step_seconds)
    total = steps * TRUCK_COUNT
    trucks = make_trucks(routes, rng)
    fuel_settings = fuel_drop_settings(config)
    event_targets, fuel_windows = choose_event_targets(
        total,
        rng,
        include_fuel_drop,
        step_seconds=step_seconds,
        start_time=start,
        fuel_drop_events=int(fuel_settings["sample_events_per_3h"]),
        min_drop_pct=fuel_settings["min_drop_pct"],
        max_drop_pct=fuel_settings["max_drop_pct"],
        duration_seconds=int(fuel_settings["duration_min"] * 60),
    )
    dirty_targets = choose_dirty_targets(
        total,
        config["dirty_percentages"],
        rng,
        set(event_targets) | set(fuel_windows),
    )
    sequence = [0] * TRUCK_COUNT
    late_queue: list[tuple[datetime, int, dict[str, Any]]] = []
    dirty_counts = {dirty_type: 0 for dirty_type in DIRTY_TYPES}
    event_counts = {event_type: 0 for event_type in (*EVENT_TYPES, "FUEL_DROP")}
    message_count = 0
    truth_path = OUTPUT_DIR / f"{name}_truth_log.jsonl"
    events_path = OUTPUT_DIR / f"{name}_events_truth.jsonl"
    data_path = OUTPUT_DIR / f"{name}.jsonl"

    with (
        data_path.open("w", encoding="utf-8", newline="\n") as data_file,
        truth_path.open("w", encoding="utf-8", newline="\n") as truth_file,
        events_path.open("w", encoding="utf-8", newline="\n") as events_file,
    ):
        for step in range(steps):
            timestamp = start + timedelta(seconds=step * step_seconds)
            for truck_index, truck in enumerate(trucks):
                index = step * TRUCK_COUNT + truck_index
                sequence[truck_index] += 1
                message = create_message(
                    truck,
                    sequence[truck_index],
                    timestamp,
                    step_seconds,
                    rng,
                    fuel_windows.get(index),
                )
                event_type = event_targets.get(index)
                if event_type and event_type != "FUEL_DROP":
                    inject_event(message, event_type)
                if event_type:
                    event_counts[event_type] += 1
                    if event_type == "FUEL_DROP":
                        fuel_windows[index]["end_seq"] = message["seq"]
                        event_truth = fuel_drop_truth(fuel_windows[index], timestamp)
                        event_truth.update(
                            {
                                "detail": message["data"].copy(),
                            }
                        )
                    else:
                        event_truth = {
                            "device_id": message["device_id"],
                            "seq": message["seq"],
                            "timestamp": message["timestamp"],
                            "event_type": event_type,
                            "detail": message["data"].copy(),
                        }
                    write_jsonl(events_file, event_truth)

                dirty_type = dirty_targets.get(index)
                if dirty_type in ("GPS_JUMP", "NULL_COORD"):
                    message = apply_dirty_type(message, dirty_type)
                elif dirty_type == "LATE_MESSAGE":
                    delay = rng.randint(5, 90)
                    heapq.heappush(
                        late_queue,
                        (timestamp + timedelta(seconds=delay), index, message),
                    )
                if dirty_type:
                    dirty_counts[dirty_type] += 1
                    write_jsonl(
                        truth_file,
                        {
                            "device_id": message["device_id"],
                            "seq": message["seq"],
                            "timestamp": message["timestamp"],
                            "dirty_type": dirty_type,
                            "detail": (
                                f"Ditunda {delay} detik"
                                if dirty_type == "LATE_MESSAGE"
                                else "Koordinat digeser agar kecepatan implisit > 200 km/jam"
                                if dirty_type == "GPS_JUMP"
                                else "Koordinat latitude dibuat null"
                                if dirty_type == "NULL_COORD"
                                else "Pesan dasar ditandai untuk digandakan"
                            ),
                        },
                    )
                if dirty_type == "LATE_MESSAGE":
                    continue

                write_jsonl(data_file, message)
                message_count += 1
                if dirty_type == "DUPLICATE":
                    write_jsonl(data_file, message)
                    message_count += 1
            while late_queue and late_queue[0][0] <= timestamp:
                _, _, delayed_message = heapq.heappop(late_queue)
                write_jsonl(data_file, delayed_message)
                message_count += 1

        while late_queue:
            _, _, delayed_message = heapq.heappop(late_queue)
            write_jsonl(data_file, delayed_message)
            message_count += 1

    meta = {
        "dataset": name,
        "seed": int(config.get("seed", 42)) + seed_offset,
        "base_message_count": total,
        "message_count": message_count,
        "dirty_counts": dirty_counts,
        "event_counts": event_counts,
    }
    with (OUTPUT_DIR / f"{name}_meta.json").open("w", encoding="utf-8") as file:
        json.dump(meta, file, indent=2, ensure_ascii=False)
        file.write("\n")


def main() -> None:
    """Membuat dua set data contoh sesuai rentang waktu kontrak."""
    config = load_config()
    routes = load_routes()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    generate_dataset(
        "week_600s",
        datetime(2026, 11, 26, tzinfo=timezone.utc),
        datetime(2026, 12, 3, tzinfo=timezone.utc),
        600,
        config,
        routes,
        0,
    )
    generate_dataset(
        "last3h_10s",
        datetime(2026, 12, 2, 21, tzinfo=timezone.utc),
        datetime(2026, 12, 3, tzinfo=timezone.utc),
        10,
        config,
        routes,
        1,
        include_fuel_drop=True,
    )


if __name__ == "__main__":
    main()

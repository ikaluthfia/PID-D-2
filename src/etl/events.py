"""Deteksi event mengemudi, alert bahan bakar, dan perjalanan truk."""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

import pandas as pd


DEFAULT_THRESHOLDS: dict[str, float] = {
    "harsh_braking_ms2": -3.5,
    "harsh_accel_ms2": 3.0,
    "overspeed_kmh": 90.0,
    "fuel_drop_pct": 10.0,
    "fuel_window_min": 5.0,
    "stopped_speed_kmh": 2.0,
    "gps_jump_max_kmh": 200.0,
    "late_watermark_min": 2.0,
    "penalty_harsh_braking": 5.0,
    "penalty_harsh_accel": 3.0,
    "penalty_overspeed": 2.0,
    "trip_stop_min": 15.0,
}

DRIVING_EVENT_COLUMNS = ("device_id", "timestamp", "event_type", "nilai")
FUEL_DROP_COLUMNS = (
    "device_id",
    "window_start",
    "window_end",
    "fuel_awal",
    "fuel_akhir",
    "persen_turun",
    "severity",
)
TRIP_COLUMNS = (
    "device_id",
    "trip_id",
    "start_time",
    "end_time",
    "jarak_km",
    "bbm_terpakai_l",
    "km_per_l",
    "n_titik",
)


def _thresholds(values: Mapping[str, float] | None) -> dict[str, float]:
    """Menggabungkan ambang bawaan dengan nilai dari pemanggil."""
    result = DEFAULT_THRESHOLDS.copy()
    if values is not None:
        result.update(values)
    return result


def _number(value: Any) -> float | None:
    """Mengubah angka menjadi float dan mempertahankan nilai kosong."""
    if pd.isna(value):
        return None
    return float(value)


def _ordered_vehicle_rows(df: pd.DataFrame) -> pd.DataFrame:
    """Mengurutkan data per truk berdasarkan waktu dan urutan sumber."""
    if "device_id" not in df.columns or "timestamp" not in df.columns:
        raise ValueError("DataFrame harus memiliki device_id dan timestamp.")
    ordered = df.copy()
    ordered["timestamp"] = pd.to_datetime(ordered["timestamp"], utc=True, errors="raise")
    ordered["_source_order"] = range(len(ordered))
    return ordered.sort_values(
        ["device_id", "timestamp", "_source_order"], kind="mergesort"
    )


def _haversine_km(
    lat_a: float, lon_a: float, lat_b: float, lon_b: float
) -> float:
    """Menghitung jarak antara dua koordinat dalam kilometer."""
    lat_a_rad, lon_a_rad, lat_b_rad, lon_b_rad = map(
        math.radians, (lat_a, lon_a, lat_b, lon_b)
    )
    delta_lat = lat_b_rad - lat_a_rad
    delta_lon = lon_b_rad - lon_a_rad
    value = (
        math.sin(delta_lat / 2) ** 2
        + math.cos(lat_a_rad)
        * math.cos(lat_b_rad)
        * math.sin(delta_lon / 2) ** 2
    )
    return 6371.0 * 2 * math.asin(math.sqrt(value))


def detect_driving_events(
    df: pd.DataFrame, thresholds: Mapping[str, float] | None = None
) -> pd.DataFrame:
    """Mendeteksi pengereman keras, akselerasi keras, dan overspeed."""
    required = {"device_id", "timestamp", "accel_ms2", "speed_kmh"}
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"Kolom wajib tidak tersedia: {', '.join(sorted(missing))}")
    limits = _thresholds(thresholds)
    rows: list[dict[str, Any]] = []
    output_columns = list(DRIVING_EVENT_COLUMNS)
    if "vehicle_id" in df.columns:
        output_columns.append("vehicle_id")

    for row in _ordered_vehicle_rows(df).itertuples(index=False):
        accel = _number(getattr(row, "accel_ms2"))
        speed = _number(getattr(row, "speed_kmh"))
        candidates = (
            ("HARSH_BRAKING", accel, limits["harsh_braking_ms2"], "less"),
            ("HARSH_ACCEL", accel, limits["harsh_accel_ms2"], "greater"),
            ("OVERSPEED", speed, limits["overspeed_kmh"], "greater"),
        )
        for event_type, value, boundary, comparison in candidates:
            if value is None:
                continue
            triggered = (
                value < boundary if comparison == "less" else value > boundary
            )
            if triggered:
                event_row = {
                    "device_id": row.device_id,
                    "timestamp": row.timestamp,
                    "event_type": event_type,
                    "nilai": value,
                }
                if "vehicle_id" in df.columns:
                    event_row["vehicle_id"] = getattr(row, "vehicle_id")
                rows.append(event_row)
    return pd.DataFrame(rows, columns=output_columns)


def detect_fuel_drop(
    df: pd.DataFrame, thresholds: Mapping[str, float] | None = None
) -> pd.DataFrame:
    """Mendeteksi penurunan bahan bakar saat truk berhenti dalam lima menit."""
    required = {"device_id", "timestamp", "fuel_l", "speed_kmh"}
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"Kolom wajib tidak tersedia: {', '.join(sorted(missing))}")
    limits = _thresholds(thresholds)
    window = pd.Timedelta(minutes=limits["fuel_window_min"])
    stopped_speed = limits["stopped_speed_kmh"]
    drop_limit = limits["fuel_drop_pct"]
    alerts: list[dict[str, Any]] = []

    for device_id, group in _ordered_vehicle_rows(df).groupby(
        "device_id", sort=False, dropna=False
    ):
        records = list(group.itertuples(index=False))
        times = [row.timestamp for row in records]
        moving_prefix = [0]
        for row in records:
            speed = _number(row.speed_kmh)
            moving_prefix.append(
                moving_prefix[-1]
                + int(speed is None or speed >= stopped_speed)
            )
        last_alert_end: pd.Timestamp | None = None
        start_index = 0

        for end_index, end_row in enumerate(records):
            window_start = end_row.timestamp - window
            while start_index < end_index and times[start_index] < window_start:
                start_index += 1
            start_row = records[start_index]
            if start_row.timestamp != window_start:
                continue
            if last_alert_end is not None and start_row.timestamp <= last_alert_end:
                continue

            fuel_start = _number(start_row.fuel_l)
            fuel_end = _number(end_row.fuel_l)
            if fuel_start is None or fuel_end is None or fuel_start <= 0:
                continue
            if moving_prefix[end_index + 1] - moving_prefix[start_index] > 0:
                continue

            drop_pct = (fuel_start - fuel_end) / fuel_start * 100
            if drop_pct <= drop_limit:
                continue
            alerts.append(
                {
                    "device_id": device_id,
                    "window_start": start_row.timestamp,
                    "window_end": end_row.timestamp,
                    "fuel_awal": fuel_start,
                    "fuel_akhir": fuel_end,
                    "persen_turun": drop_pct,
                    "severity": "critical",
                }
            )
            last_alert_end = end_row.timestamp

    return pd.DataFrame(alerts, columns=FUEL_DROP_COLUMNS)


def _trip_row(
    device_id: Any,
    vehicle_id: Any,
    trip_number: int,
    points: list[Any],
    thresholds: Mapping[str, float],
) -> dict[str, Any]:
    """Menghitung jarak dan BBM terpakai untuk satu trip selesai."""
    points = points.copy()
    start_time = points[0].timestamp
    end_time = points[-1].timestamp
    distance_km = 0.0
    fuel_used = 0.0
    for previous, current in zip(points, points[1:]):
        previous_lat = _number(previous.lat)
        previous_lon = _number(previous.lon)
        current_lat = _number(current.lat)
        current_lon = _number(current.lon)
        if None not in (previous_lat, previous_lon, current_lat, current_lon):
            distance_km += _haversine_km(
                previous_lat, previous_lon, current_lat, current_lon
            )

        previous_speed = _number(previous.speed_kmh)
        current_speed = _number(current.speed_kmh)
        previous_fuel = _number(previous.fuel_l)
        current_fuel = _number(current.fuel_l)
        if (
            previous_speed is not None
            and current_speed is not None
            and previous_speed >= thresholds["stopped_speed_kmh"]
            and current_speed >= thresholds["stopped_speed_kmh"]
            and previous_fuel is not None
            and current_fuel is not None
            and current_fuel < previous_fuel
        ):
            fuel_used += previous_fuel - current_fuel

    result = {
        "device_id": device_id,
        "trip_id": f"{device_id}-{trip_number:03d}",
        "start_time": start_time,
        "end_time": end_time,
        "jarak_km": distance_km,
        "bbm_terpakai_l": fuel_used,
        "km_per_l": distance_km / fuel_used if fuel_used > 0 else pd.NA,
        "n_titik": len(points),
    }
    if vehicle_id is not None:
        result["vehicle_id"] = vehicle_id
    return result


def build_trips(
    df: pd.DataFrame, thresholds: Mapping[str, float] | None = None
) -> pd.DataFrame:
    """Membentuk trip yang berakhir setelah berhenti minimal lima belas menit."""
    required = {
        "device_id",
        "timestamp",
        "speed_kmh",
        "fuel_l",
        "lat",
        "lon",
    }
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"Kolom wajib tidak tersedia: {', '.join(sorted(missing))}")
    limits = _thresholds(thresholds)
    stop_duration = pd.Timedelta(minutes=limits["trip_stop_min"])
    stopped_speed = limits["stopped_speed_kmh"]
    trips: list[dict[str, Any]] = []
    output_columns = list(TRIP_COLUMNS)
    if "vehicle_id" in df.columns:
        output_columns.append("vehicle_id")

    for device_id, group in _ordered_vehicle_rows(df).groupby(
        "device_id", sort=False, dropna=False
    ):
        vehicle_id = group["vehicle_id"].iloc[0] if "vehicle_id" in group.columns else None
        active_points: list[Any] = []
        stop_started: pd.Timestamp | None = None
        trip_number = 0

        def finish_trip() -> None:
            nonlocal trip_number, active_points
            if not active_points:
                return
            trip_number += 1
            trips.append(
                _trip_row(device_id, vehicle_id, trip_number, active_points, limits)
            )
            active_points = []

        for row in group.itertuples(index=False):
            speed = _number(row.speed_kmh)
            if speed is None:
                continue
            moving = speed >= stopped_speed

            if not active_points:
                if moving:
                    active_points = [row]
                continue

            if moving:
                if (
                    stop_started is not None
                    and row.timestamp - stop_started >= stop_duration
                ):
                    points_to_finish = [
                        point
                        for point in active_points
                        if point.timestamp <= stop_started
                    ]
                    active_points = points_to_finish
                    finish_trip()
                    active_points = [row]
                else:
                    active_points.append(row)
                stop_started = None
                continue

            active_points.append(row)
            if stop_started is None:
                stop_started = row.timestamp
            if row.timestamp - stop_started >= stop_duration:
                active_points = [
                    point
                    for point in active_points
                    if point.timestamp <= stop_started
                ]
                finish_trip()
                stop_started = None

    return pd.DataFrame(trips, columns=output_columns)

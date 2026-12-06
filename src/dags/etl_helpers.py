"""Pemetaan hasil ETL ke bentuk baris fakta warehouse."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime, timezone
from typing import Any

import pandas as pd


FACT_TABLES = (
    "fact_trip",
    "fact_driver_daily",
    "fact_driving_event",
    "fact_alert",
)


def _utc_timestamp(value: Any) -> pd.Timestamp:
    """Mengubah nilai waktu menjadi timestamp UTC."""
    timestamp = pd.Timestamp(value)
    if pd.isna(timestamp):
        raise ValueError("Timestamp fakta tidak boleh kosong.")
    if timestamp.tzinfo is None:
        return timestamp.tz_localize("UTC")
    return timestamp.tz_convert("UTC")


def _date_value(value: Any) -> date:
    """Mengubah tanggal atau timestamp menjadi tanggal UTC."""
    if pd.isna(value):
        raise ValueError("Tanggal fakta tidak boleh kosong.")
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    return _utc_timestamp(value).date()


def _mysql_datetime(value: Any) -> datetime:
    """Mengubah waktu menjadi datetime UTC tanpa zona untuk MySQL."""
    return _utc_timestamp(value).to_pydatetime().replace(tzinfo=None)


def _time_key(value: Any) -> int:
    """Membuat kunci jam UTC sesuai format dim_time."""
    return int(_utc_timestamp(value).strftime("%Y%m%d%H"))


def _assignment_active(row: Mapping[str, Any], day: date) -> bool:
    """Memeriksa apakah rentang assignment mencakup tanggal."""
    valid_from = _date_value(row["valid_from"])
    valid_to = _date_value(row["valid_to"])
    return valid_from <= day <= valid_to


def _find_assignment(
    assignments: pd.DataFrame,
    day: date,
    device_id: Any = None,
    vehicle_id: Any = None,
    driver_id: Any = None,
) -> Mapping[str, Any]:
    """Mencari tepat satu assignment aktif untuk fakta."""
    if device_id is None and vehicle_id is None and driver_id is None:
        raise ValueError("Pencarian assignment memerlukan identitas.")

    matches = []
    for row in assignments.to_dict("records"):
        if driver_id is not None and row["driver_id"] != driver_id:
            continue
        if device_id is not None and row.get("device_id") != device_id:
            continue
        if vehicle_id is not None and row["vehicle_id"] != vehicle_id:
            continue
        if _assignment_active(row, day):
            matches.append(row)

    if not matches:
        raise ValueError(
            "Assignment aktif tidak ditemukan untuk "
            f"device_id={device_id}, vehicle_id={vehicle_id}, driver_id={driver_id}, "
            f"tanggal={day}."
        )
    if len(matches) > 1:
        raise ValueError(
            "Ada lebih dari satu assignment aktif untuk "
            f"device_id={device_id}, vehicle_id={vehicle_id}, driver_id={driver_id}, "
            f"tanggal={day}."
        )
    return matches[0]


def _dimension_key(
    values: Mapping[str, int], natural_key: Any, dimension_name: str
) -> int:
    """Mengambil surrogate key dan melaporkan dimensi yang hilang."""
    if natural_key not in values:
        raise ValueError(f"{dimension_name} tidak ditemukan: {natural_key}.")
    return int(values[natural_key])


def _clean_lookups(
    clean_messages: pd.DataFrame,
) -> tuple[dict[str, str], dict[tuple[str, pd.Timestamp], Mapping[str, Any]]]:
    """Membuat lookup kendaraan dan titik koordinat pesan bersih."""
    device_vehicles: dict[str, str] = {}
    message_points: dict[tuple[str, pd.Timestamp], Mapping[str, Any]] = {}
    for row in clean_messages.to_dict("records"):
        device_id = row.get("device_id")
        vehicle_id = row.get("vehicle_id")
        if pd.isna(device_id) or pd.isna(vehicle_id):
            continue
        device_id = str(device_id)
        vehicle_id = str(vehicle_id)
        existing_vehicle = device_vehicles.get(device_id)
        if existing_vehicle is not None and existing_vehicle != vehicle_id:
            raise ValueError(f"device_id {device_id} memiliki lebih dari satu vehicle_id.")
        device_vehicles[device_id] = vehicle_id
        timestamp = _utc_timestamp(row["timestamp"])
        message_points.setdefault((device_id, timestamp), row)
    return device_vehicles, message_points


def map_fact_rows(
    process_date: date | str,
    clean_messages: pd.DataFrame,
    driving_events: pd.DataFrame,
    fuel_alerts: pd.DataFrame,
    trips: pd.DataFrame,
    scores: pd.DataFrame,
    assignments: pd.DataFrame,
    vehicle_keys: Mapping[str, int],
    driver_keys: Mapping[str, int],
    event_type_keys: Mapping[str, int],
) -> dict[str, list[dict[str, Any]]]:
    """Memetakan hasil analitik ke kolom empat tabel fakta."""
    day = _date_value(process_date)
    device_vehicles, message_points = _clean_lookups(clean_messages)
    clean_by_device: dict[str, pd.DataFrame] = {
        str(device_id): group
        for device_id, group in clean_messages.groupby("device_id", sort=False)
    }
    rows: dict[str, list[dict[str, Any]]] = {
        table: [] for table in FACT_TABLES
    }

    for trip in trips.to_dict("records"):
        start_time = _utc_timestamp(trip["start_time"])
        if start_time.date() != day:
            continue
        device_id = str(trip["device_id"])
        vehicle_id = str(trip.get("vehicle_id") or device_vehicles.get(device_id))
        assignment = _find_assignment(
            assignments, day, device_id=device_id, vehicle_id=vehicle_id
        )
        trip_messages = clean_by_device.get(device_id)
        if trip_messages is None:
            raise ValueError(f"Pesan bersih trip tidak ditemukan: {device_id}.")
        trip_start = _utc_timestamp(trip["start_time"])
        trip_end = _utc_timestamp(trip["end_time"])
        in_trip = trip_messages.loc[
            (pd.to_datetime(trip_messages["timestamp"], utc=True) >= trip_start)
            & (pd.to_datetime(trip_messages["timestamp"], utc=True) <= trip_end)
        ]
        speeds = pd.to_numeric(in_trip["speed_kmh"], errors="coerce").dropna()
        if speeds.empty:
            raise ValueError(f"Kecepatan trip tidak ditemukan: {trip['trip_id']}.")
        source_trip_id = str(trip["trip_id"])
        trip_suffix = source_trip_id.rsplit("-", 1)[-1]
        rows["fact_trip"].append(
            {
                "trip_id": f"{device_id}-{day:%Y%m%d}-{trip_suffix}",
                "vehicle_key": _dimension_key(vehicle_keys, vehicle_id, "vehicle_id"),
                "driver_key": _dimension_key(
                    driver_keys, assignment["driver_id"], "driver_id"
                ),
                "time_key": _time_key(trip_start),
                "start_time": _mysql_datetime(trip_start),
                "end_time": _mysql_datetime(trip_end),
                "distance_km": float(trip["jarak_km"]),
                "fuel_used_l": float(trip["bbm_terpakai_l"]),
                "km_per_l": (
                    None if pd.isna(trip["km_per_l"]) else float(trip["km_per_l"])
                ),
                "avg_speed_kmh": float(speeds.mean()),
                "max_speed_kmh": float(speeds.max()),
            }
        )

    for score in scores.to_dict("records"):
        score_day = _date_value(score["tanggal"])
        if score_day != day:
            continue
        assignment = _find_assignment(
            assignments, day, driver_id=score["driver_id"]
        )
        vehicle_id = assignment["vehicle_id"]
        rows["fact_driver_daily"].append(
            {
                "date": day,
                "driver_key": _dimension_key(
                    driver_keys, score["driver_id"], "driver_id"
                ),
                "vehicle_key": _dimension_key(vehicle_keys, vehicle_id, "vehicle_id"),
                "distance_km": float(score["jarak_km"]),
                "harsh_braking_count": int(score["n_rem"]),
                "harsh_accel_count": int(score["n_akselerasi"]),
                "overspeed_count": int(score["n_overspeed"]),
                "driver_score": float(score["skor"]),
            }
        )

    for event in driving_events.to_dict("records"):
        event_time = _utc_timestamp(event["timestamp"])
        if event_time.date() != day:
            continue
        device_id = str(event["device_id"])
        vehicle_id = str(event.get("vehicle_id") or device_vehicles.get(device_id))
        assignment = _find_assignment(
            assignments, day, device_id=device_id, vehicle_id=vehicle_id
        )
        event_type = str(event["event_type"])
        point = message_points.get((device_id, event_time))
        if point is None:
            raise ValueError(
                f"Pesan bersih untuk event {event_type} tidak ditemukan pada {event_time}."
            )
        rows["fact_driving_event"].append(
            {
                "vehicle_key": _dimension_key(vehicle_keys, vehicle_id, "vehicle_id"),
                "driver_key": _dimension_key(
                    driver_keys, assignment["driver_id"], "driver_id"
                ),
                "time_key": _time_key(event_time),
                "event_time": _mysql_datetime(event_time),
                "event_type_key": _dimension_key(
                    event_type_keys, event_type, "event_type"
                ),
                "value": float(event["nilai"]),
                "lat": None if pd.isna(point["lat"]) else float(point["lat"]),
                "lon": None if pd.isna(point["lon"]) else float(point["lon"]),
            }
        )

    for alert in fuel_alerts.to_dict("records"):
        alert_time = _utc_timestamp(alert["window_end"])
        if alert_time.date() != day:
            continue
        device_id = str(alert["device_id"])
        vehicle_id = str(device_vehicles.get(device_id, ""))
        assignment = _find_assignment(
            assignments, day, device_id=device_id, vehicle_id=vehicle_id
        )
        fuel_start = float(alert["fuel_awal"])
        fuel_end = float(alert["fuel_akhir"])
        rows["fact_alert"].append(
            {
                "vehicle_key": _dimension_key(vehicle_keys, vehicle_id, "vehicle_id"),
                "driver_key": _dimension_key(
                    driver_keys, assignment["driver_id"], "driver_id"
                ),
                "time_key": _time_key(alert_time),
                "alert_time": _mysql_datetime(alert_time),
                "event_type_key": _dimension_key(
                    event_type_keys, "FUEL_DROP", "event_type"
                ),
                "severity": str(alert["severity"]),
                "fuel_drop_l": fuel_start - fuel_end,
                "fuel_drop_pct": float(alert["persen_turun"]),
            }
        )

    return rows

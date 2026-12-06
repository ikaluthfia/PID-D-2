"""Pengolahan data dashboard yang tidak bergantung pada database."""

from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any


ALERT_TYPES = ("HARSH_BRAKING", "HARSH_ACCEL", "OVERSPEED", "FUEL_DROP")
DQ_TYPES = ("GPS_JUMP", "NULL_COORD", "DUPLICATE", "LATE_MESSAGE")


def parse_utc_timestamp(value: Any) -> datetime | None:
    """Membaca waktu dan memastikan hasilnya memakai zona UTC."""
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise TypeError("Timestamp harus berupa string, datetime, atau None.")
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def build_positions(
    messages: Sequence[Mapping[str, Any]],
    alerts: Sequence[Mapping[str, Any]],
    latest_data_timestamp: datetime | None,
    vehicle_ids: Mapping[str, str] | None = None,
    stopped_speed_kmh: float = 2.0,
    alert_minutes: int = 15,
) -> list[dict[str, Any]]:
    """Pilih posisi terbaru per truk dan tentukan warna statusnya."""
    latest_by_device: dict[str, tuple[datetime, Mapping[str, Any]]] = {}
    for message in messages:
        device_id = str(message["device_id"])
        timestamp = parse_utc_timestamp(message["timestamp"])
        if timestamp is None:
            raise ValueError("Pesan posisi harus memiliki timestamp.")
        previous = latest_by_device.get(device_id)
        if previous is None or timestamp >= previous[0]:
            latest_by_device[device_id] = (timestamp, message)

    alert_cutoff = (
        latest_data_timestamp - timedelta(minutes=alert_minutes)
        if latest_data_timestamp is not None
        else None
    )
    alerted_devices = set()
    for alert in alerts:
        timestamp = parse_utc_timestamp(alert["timestamp"])
        device_id = str(alert["device_id"])
        if (
            timestamp is not None
            and alert_cutoff is not None
            and alert_cutoff <= timestamp <= latest_data_timestamp
        ):
            alerted_devices.add(device_id)

    positions = []
    for device_id, (timestamp, message) in sorted(latest_by_device.items()):
        data = message.get("data") or message
        if not isinstance(data, Mapping):
            raise ValueError("Field data pada pesan posisi harus berupa objek.")
        speed = float(data["speed_kmh"])
        if device_id in alerted_devices:
            status = "alert"
        elif speed > stopped_speed_kmh:
            status = "moving"
        else:
            status = "stopped"
        vehicle_id = (
            vehicle_ids.get(device_id)
            if vehicle_ids is not None
            else None
        ) or message.get("vehicle_id")
        positions.append(
            {
                "device_id": device_id,
                "vehicle_id": vehicle_id,
                "timestamp": timestamp.isoformat().replace("+00:00", "Z"),
                "lat": None if data.get("lat") is None else float(data["lat"]),
                "lon": None if data.get("lon") is None else float(data["lon"]),
                "speed_kmh": speed,
                "fuel_pct": (
                    None if data.get("fuel_pct") is None else float(data["fuel_pct"])
                ),
                "status": status,
            }
        )
    return positions


def merge_alerts(
    mongo_alerts: Sequence[Mapping[str, Any]],
    warehouse_alerts: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Gabungkan alert Mongo dan warehouse tanpa menghitung duplikat dua kali."""
    merged: dict[tuple[str, str, str], dict[str, Any]] = {}
    for alert in (*mongo_alerts, *warehouse_alerts):
        alert_type = str(alert.get("alert_type", alert.get("event_type", "")))
        if alert_type not in ALERT_TYPES:
            raise ValueError(f"Jenis alert tidak dikenal: {alert_type}")
        timestamp = parse_utc_timestamp(alert["timestamp"])
        if timestamp is None:
            raise ValueError("Alert harus memiliki timestamp.")
        device_id = str(alert["device_id"])
        timestamp_text = timestamp.isoformat().replace("+00:00", "Z")
        key = (alert_type, device_id, timestamp_text)
        merged.setdefault(
            key,
            {
                "alert_type": alert_type,
                "severity": "critical" if alert_type == "FUEL_DROP" else "warning",
                "device_id": device_id,
                "vehicle_id": alert.get("vehicle_id"),
                "timestamp": timestamp_text,
            },
        )
    return sorted(merged.values(), key=lambda item: item["timestamp"], reverse=True)


def count_alerts_by_type(
    alerts: Sequence[Mapping[str, Any]],
    latest_data_timestamp: datetime | None,
    window_minutes: int = 60,
) -> dict[str, int]:
    """Hitung alert pada rentang yang berakhir di waktu data terbaru."""
    counts = Counter({alert_type: 0 for alert_type in ALERT_TYPES})
    if latest_data_timestamp is None:
        return dict(counts)
    cutoff = latest_data_timestamp - timedelta(minutes=window_minutes)
    for alert in alerts:
        timestamp = parse_utc_timestamp(alert["timestamp"])
        alert_type = str(alert.get("alert_type", alert.get("event_type", "")))
        if alert_type not in ALERT_TYPES:
            raise ValueError(f"Jenis alert tidak dikenal: {alert_type}")
        if timestamp is not None and cutoff <= timestamp <= latest_data_timestamp:
            counts[alert_type] += 1
    return dict(counts)


def average_latest_window(
    aggregate_rows: Sequence[Mapping[str, Any]],
    raw_messages: Sequence[Mapping[str, Any]],
    latest_data_timestamp: datetime | None,
    window_minutes: int = 1,
) -> float | None:
    """Hitung rata-rata kecepatan dari window agregat terbaru atau pesan mentah."""
    if latest_data_timestamp is None:
        return None

    cutoff = latest_data_timestamp - timedelta(minutes=window_minutes)
    eligible_windows = []
    for row in aggregate_rows:
        if int(row.get("window_minutes", window_minutes)) != window_minutes:
            continue
        window_end = parse_utc_timestamp(row["window_end"])
        if (
            window_end is not None
            and cutoff <= window_end <= latest_data_timestamp
        ):
            eligible_windows.append((window_end, float(row["avg_speed_kmh"])))
    if eligible_windows:
        newest_end = max(item[0] for item in eligible_windows)
        newest_rows = [
            row
            for row in aggregate_rows
            if int(row.get("window_minutes", window_minutes)) == window_minutes
            and parse_utc_timestamp(row["window_end"]) == newest_end
        ]
        weighted_speed = sum(
            float(row["avg_speed_kmh"]) * int(row.get("msg_count", 1))
            for row in newest_rows
        )
        total_messages = sum(int(row.get("msg_count", 1)) for row in newest_rows)
        return weighted_speed / total_messages

    speeds = []
    for message in raw_messages:
        timestamp = parse_utc_timestamp(message["timestamp"])
        data = message.get("data") or message
        if (
            timestamp is not None
            and cutoff <= timestamp <= latest_data_timestamp
            and data.get("speed_kmh") is not None
        ):
            speeds.append(float(data["speed_kmh"]))
    return sum(speeds) / len(speeds) if speeds else None


def rank_driver_scores(
    rows: Sequence[Mapping[str, Any]], limit: int = 5
) -> dict[str, Any]:
    """Ambil lima skor terendah dan tertinggi pada tanggal terbaru."""
    if not rows:
        return {"date": None, "lowest": [], "highest": []}
    latest_date = max(str(row["date"]) for row in rows)
    daily_rows = [
        {
            "driver_id": str(row["driver_id"]),
            "name": str(row["name"]),
            "date": latest_date,
            "driver_score": float(row["driver_score"]),
        }
        for row in rows
        if str(row["date"]) == latest_date
    ]
    ordered = sorted(
        daily_rows, key=lambda row: (row["driver_score"], row["driver_id"])
    )
    return {
        "date": latest_date,
        "lowest": ordered[:limit],
        "highest": list(reversed(ordered[-limit:])),
    }


def summarize_dq_documents(
    documents: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Jumlahkan DQ per jenis dari dokumen ringkasan atau laporan harian."""
    if not documents:
        return []
    source_rows: list[Mapping[str, Any]] = []
    for document in documents:
        source_rows.extend(document.get("rows", []))

    totals = {
        event_type: {
            "disisipkan": 0,
            "tertangkap": 0,
            "benar": 0,
            "salah_tangkap": 0,
            "terlewat": 0,
        }
        for event_type in DQ_TYPES
    }
    for row in source_rows:
        event_type = str(row["jenis"])
        if event_type not in totals:
            raise ValueError(f"Jenis DQ tidak dikenal: {event_type}")
        for metric in totals[event_type]:
            totals[event_type][metric] += int(row[metric])

    return [
        {
            "jenis": event_type,
            **totals[event_type],
            "persen_tertangkap": (
                round(
                    totals[event_type]["benar"]
                    / totals[event_type]["disisipkan"]
                    * 100,
                    2,
                )
                if totals[event_type]["disisipkan"]
                else 0.0
            ),
        }
        for event_type in DQ_TYPES
    ]

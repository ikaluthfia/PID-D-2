"""Logika murni untuk validasi pesan dan penentuan alert."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any


DEFAULT_THRESHOLDS = {
    "harsh_braking_ms2": -3.5,
    "harsh_accel_ms2": 3.0,
    "overspeed_kmh": 90.0,
    "fuel_drop_pct": 10.0,
    "fuel_window_min": 5.0,
    "stopped_speed_kmh": 2.0,
    "late_watermark_min": 2.0,
}

THRESHOLD_ENV = {
    "harsh_braking_ms2": "HARSH_BRAKING_MS2",
    "harsh_accel_ms2": "HARSH_ACCEL_MS2",
    "overspeed_kmh": "OVERSPEED_KMH",
    "fuel_drop_pct": "FUEL_DROP_PCT",
    "fuel_window_min": "FUEL_WINDOW_MIN",
    "stopped_speed_kmh": "STOPPED_SPEED_KMH",
    "late_watermark_min": "LATE_WATERMARK_MIN",
}


def thresholds_from_env(environ: Mapping[str, str]) -> dict[str, float]:
    """Membaca ambang streaming dengan nilai baku dari kontrak."""
    thresholds = DEFAULT_THRESHOLDS.copy()
    for key, env_name in THRESHOLD_ENV.items():
        try:
            value = float(environ.get(env_name, thresholds[key]))
        except (TypeError, ValueError) as error:
            raise ValueError(f"{env_name} harus berupa angka.") from error
        if not math.isfinite(value):
            raise ValueError(f"{env_name} harus berupa angka terbatas.")
        thresholds[key] = value

    if thresholds["fuel_window_min"] <= 0 or thresholds["late_watermark_min"] <= 0:
        raise ValueError("Durasi window dan watermark harus lebih besar dari 0.")
    if not 0 <= thresholds["fuel_drop_pct"] < 100:
        raise ValueError("FUEL_DROP_PCT harus berada pada rentang 0 sampai kurang dari 100.")
    if thresholds["stopped_speed_kmh"] < 0:
        raise ValueError("STOPPED_SPEED_KMH tidak boleh negatif.")
    return thresholds


def parse_message(payload: bytes | str) -> dict[str, Any]:
    """Mem-parsing JSON telematika dan memeriksa field utama."""
    try:
        message = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("Payload harus berisi JSON yang valid.") from error
    if not isinstance(message, dict):
        raise ValueError("Pesan telematika harus berupa objek JSON.")
    required = {"device_id", "vehicle_id", "timestamp", "seq", "data"}
    if not required.issubset(message):
        missing = ", ".join(sorted(required.difference(message)))
        raise ValueError(f"Field pesan tidak tersedia: {missing}.")
    if not isinstance(message["data"], dict):
        raise ValueError("Field data harus berupa objek.")
    return message


def timestamp_text(value: datetime | str) -> str:
    """Mengubah waktu menjadi string ISO 8601 UTC berakhiran Z."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as error:
            raise ValueError("Timestamp harus mengikuti format ISO 8601.") from error
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace(
        "+00:00", "Z"
    )


def make_alert_id(device_id: str, message_key: int | str, alert_type: str) -> str:
    """Membuat ID alert deterministik dari perangkat, kunci pesan, dan jenis."""
    return f"{device_id}:{message_key}:{alert_type}"


def window_document_id(
    device_id: str, window_minutes: int, window_start: datetime | str
) -> str:
    """Membuat ID dokumen agregat deterministik."""
    start_text = timestamp_text(window_start)
    return f"{device_id}:{window_minutes}:{start_text}"


def _datetime_utc(value: datetime | str) -> datetime:
    """Mengubah waktu menjadi datetime UTC."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as error:
            raise ValueError("Timestamp harus mengikuti format ISO 8601.") from error
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def detect_fuel_drop_windows(
    messages: Sequence[Mapping[str, Any]],
    thresholds: Mapping[str, float] | None = None,
    window_minutes: int = 5,
    slide_minutes: int = 1,
) -> list[dict[str, Any]]:
    """Mendeteksi penurunan BBM pada window event-time yang saling bergeser."""
    limits = DEFAULT_THRESHOLDS.copy()
    if thresholds is not None:
        limits.update(thresholds)
    if window_minutes <= 0 or slide_minutes <= 0:
        raise ValueError("Durasi dan slide window harus lebih besar dari 0.")

    duration_seconds = window_minutes * 60
    slide_seconds = slide_minutes * 60
    groups: dict[tuple[str, int], list[tuple[datetime, str, float, float]]] = {}
    window_count = (duration_seconds + slide_seconds - 1) // slide_seconds
    for message in messages:
        device_id = message.get("device_id")
        if not isinstance(device_id, str) or not device_id:
            continue
        data = message.get("data", message)
        if not isinstance(data, Mapping):
            continue
        fuel_l = data.get("fuel_l")
        speed_kmh = data.get("speed_kmh")
        timestamp = message.get("timestamp", message.get("event_time"))
        if (
            not isinstance(fuel_l, (int, float))
            or not math.isfinite(float(fuel_l))
            or not isinstance(speed_kmh, (int, float))
            or not math.isfinite(float(speed_kmh))
            or not isinstance(timestamp, (str, datetime))
        ):
            continue
        event_time = _datetime_utc(timestamp)
        last_start = int(event_time.timestamp()) // slide_seconds * slide_seconds
        vehicle_id = message.get("vehicle_id", "")
        for offset in range(window_count):
            start_epoch = last_start - offset * slide_seconds
            start_time = datetime.fromtimestamp(start_epoch, tz=timezone.utc)
            end_time = start_time + timedelta(seconds=duration_seconds)
            if start_time <= event_time < end_time:
                groups.setdefault((device_id, start_epoch), []).append(
                    (event_time, str(vehicle_id), float(fuel_l), float(speed_kmh))
                )

    candidates: list[dict[str, Any]] = []
    for (device_id, start_epoch), points in sorted(groups.items()):
        points.sort(key=lambda point: point[0])
        first = points[0]
        last = points[-1]
        fuel_awal = first[2]
        fuel_akhir = last[2]
        if fuel_awal <= 0:
            continue
        persen_turun = (fuel_awal - fuel_akhir) / fuel_awal * 100
        if (
            persen_turun <= limits["fuel_drop_pct"]
            or max(point[3] for point in points) >= limits["stopped_speed_kmh"]
        ):
            continue
        window_start = datetime.fromtimestamp(start_epoch, tz=timezone.utc)
        candidates.append(
            {
                "device_id": device_id,
                "vehicle_id": first[1],
                "window_start": window_start,
                "window_end": window_start + timedelta(seconds=duration_seconds),
                "fuel_awal": fuel_awal,
                "fuel_akhir": fuel_akhir,
                "persen_turun": round(persen_turun, 2),
            }
        )
    return candidates


def fuel_drop_alert_id(device_id: str, window_start: datetime | str) -> str:
    """Membuat ID fuel drop yang sama untuk window dalam bucket 10 menit."""
    start = _datetime_utc(window_start)
    bucket = start.replace(minute=start.minute // 10 * 10, second=0, microsecond=0)
    return f"{device_id}:FUEL_DROP:{timestamp_text(bucket)}"


def build_fuel_drop_alert(candidate: Mapping[str, Any]) -> dict[str, Any]:
    """Membentuk dokumen alert fuel drop sesuai kontrak."""
    window_start = timestamp_text(candidate["window_start"])
    window_end = timestamp_text(candidate["window_end"])
    fuel_awal = float(candidate["fuel_awal"])
    fuel_akhir = float(candidate["fuel_akhir"])
    persen_turun = float(candidate["persen_turun"])
    return {
        "_id": fuel_drop_alert_id(candidate["device_id"], window_start),
        "alert_type": "FUEL_DROP",
        "severity": "critical",
        "vehicle_id": candidate["vehicle_id"],
        "device_id": candidate["device_id"],
        "timestamp": window_end,
        "window_start": window_start,
        "window_end": window_end,
        "fuel_awal": fuel_awal,
        "fuel_akhir": fuel_akhir,
        "persen_turun": persen_turun,
        "details": {
            "fuel_start_l": fuel_awal,
            "fuel_end_l": fuel_akhir,
            "drop_pct": persen_turun,
        },
    }


def deduplicate_fuel_drop_alerts(
    alerts: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Menyatukan alert window yang memiliki ID kejadian yang sama."""
    by_id: dict[str, dict[str, Any]] = {}
    for alert in alerts:
        document = dict(alert)
        alert_id = document["_id"]
        existing = by_id.get(alert_id)
        if existing is None or document["window_start"] < existing["window_start"]:
            by_id[alert_id] = document
    return [by_id[alert_id] for alert_id in sorted(by_id)]


def classify_driving_alerts(
    message: Mapping[str, Any] | bytes | str,
    thresholds: Mapping[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Menentukan alert mengemudi untuk satu pesan telematika."""
    limits = DEFAULT_THRESHOLDS.copy()
    if thresholds is not None:
        limits.update(thresholds)
    if not isinstance(message, Mapping):
        message = parse_message(message)
    data = message.get("data")
    if not isinstance(data, Mapping):
        raise ValueError("Pesan telematika harus memiliki objek data.")

    device_id = message.get("device_id")
    vehicle_id = message.get("vehicle_id")
    seq = message.get("seq")
    timestamp = message.get("timestamp")
    if not isinstance(device_id, str) or not device_id:
        raise ValueError("device_id harus berupa string yang tidak kosong.")
    if not isinstance(vehicle_id, str) or not vehicle_id:
        raise ValueError("vehicle_id harus berupa string yang tidak kosong.")
    if not isinstance(seq, int):
        raise ValueError("seq harus berupa integer.")
    if not isinstance(timestamp, (str, datetime)):
        raise ValueError("timestamp harus berupa waktu ISO 8601.")
    timestamp_value = timestamp_text(timestamp)

    accel = data.get("accel_ms2")
    speed = data.get("speed_kmh")
    alerts: list[dict[str, Any]] = []
    candidates = (
        ("HARSH_BRAKING", accel, limits["harsh_braking_ms2"], "less"),
        ("HARSH_ACCEL", accel, limits["harsh_accel_ms2"], "greater"),
        ("OVERSPEED", speed, limits["overspeed_kmh"], "greater"),
    )
    for alert_type, value, boundary, comparison in candidates:
        if not isinstance(value, (int, float)):
            continue
        triggered = value < boundary if comparison == "less" else value > boundary
        if not triggered:
            continue
        details = {"accel_ms2": accel, "speed_kmh": speed}
        alerts.append(
            {
                "_id": make_alert_id(device_id, seq, alert_type),
                "alert_type": alert_type,
                "severity": "warning",
                "vehicle_id": vehicle_id,
                "device_id": device_id,
                "timestamp": timestamp_value,
                "details": details,
            }
        )
    return alerts

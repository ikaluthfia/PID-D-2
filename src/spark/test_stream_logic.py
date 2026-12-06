"""Tes logika murni untuk pemrosesan streaming."""

import json
from datetime import datetime, timezone

import pytest

from src.spark.stream_logic import (
    build_fuel_drop_alert,
    classify_driving_alerts,
    deduplicate_fuel_drop_alerts,
    detect_fuel_drop_windows,
    fuel_drop_alert_id,
    make_alert_id,
    parse_message,
    thresholds_from_env,
    timestamp_text,
    window_document_id,
)


def sample_message(
    accel_ms2: float = 0.0, speed_kmh: float = 50.0
) -> dict[str, object]:
    """Membuat satu pesan uji dengan bentuk kontrak."""
    return {
        "device_id": "TRK-001",
        "vehicle_id": "B 9001 KX",
        "seq": 7,
        "timestamp": "2026-12-05T12:00:00Z",
        "data": {"accel_ms2": accel_ms2, "speed_kmh": speed_kmh},
    }


def fuel_message(timestamp: str, fuel_l: float, speed_kmh: float) -> dict[str, object]:
    """Membuat pesan fuel drop uji."""
    return {
        "device_id": "TRK-010",
        "vehicle_id": "B 9010 KX",
        "timestamp": timestamp,
        "data": {"fuel_l": fuel_l, "speed_kmh": speed_kmh},
    }


def test_parse_message_accepts_bytes_and_checks_nested_data() -> None:
    """Parser menerima JSON bytes dan menolak data yang bentuknya salah."""
    message = sample_message()

    assert parse_message(json.dumps(message).encode("utf-8")) == message
    with pytest.raises(ValueError):
        parse_message(b'{"device_id":"TRK-001","data":[]}')
    with pytest.raises(ValueError):
        parse_message(b"{invalid")


def test_threshold_environment_uses_contract_defaults_and_overrides() -> None:
    """Ambang memakai nilai kontrak dan dapat diubah lewat environment."""
    defaults = thresholds_from_env({})
    custom = thresholds_from_env(
        {"HARSH_BRAKING_MS2": "-4", "OVERSPEED_KMH": "95"}
    )

    assert defaults["harsh_braking_ms2"] == -3.5
    assert defaults["late_watermark_min"] == 2
    assert custom["harsh_braking_ms2"] == -4
    assert custom["overspeed_kmh"] == 95
    with pytest.raises(ValueError):
        thresholds_from_env({"FUEL_WINDOW_MIN": "nan"})


def test_driving_alert_types_use_strict_thresholds_and_stable_ids() -> None:
    """Alert hanya muncul di luar batas dan ID per pesan tetap deterministik."""
    braking = classify_driving_alerts(sample_message(accel_ms2=-3.51))
    acceleration = classify_driving_alerts(sample_message(accel_ms2=3.01))
    overspeed = classify_driving_alerts(sample_message(speed_kmh=90.01))
    boundary = classify_driving_alerts(sample_message(accel_ms2=-3.5, speed_kmh=90))
    parsed = classify_driving_alerts(
        json.dumps(sample_message(speed_kmh=91)).encode("utf-8")
    )

    assert [row["alert_type"] for row in braking] == ["HARSH_BRAKING"]
    assert [row["alert_type"] for row in acceleration] == ["HARSH_ACCEL"]
    assert [row["alert_type"] for row in overspeed] == ["OVERSPEED"]
    assert [row["alert_type"] for row in parsed] == ["OVERSPEED"]
    assert boundary == []
    assert braking[0]["_id"] == "TRK-001:7:HARSH_BRAKING"


def test_deterministic_alert_and_window_keys_normalize_utc() -> None:
    """Kunci Mongo stabil dan waktu window dinormalisasi sebagai UTC."""
    start = datetime(2026, 12, 5, 12, tzinfo=timezone.utc)

    assert make_alert_id("TRK-001", 7, "OVERSPEED") == "TRK-001:7:OVERSPEED"
    assert timestamp_text("2026-12-05T19:00:00+07:00") == "2026-12-05T12:00:00Z"
    assert window_document_id("TRK-001", 1, start) == (
        "TRK-001:1:2026-12-05T12:00:00Z"
    )


def test_sliding_fuel_window_detects_drop_split_by_tumbling_windows() -> None:
    """Slide satu menit menemukan penurunan yang window tumbling pecah."""
    messages = [
        fuel_message("2026-12-05T12:30:00Z", 110.0, 50.0),
        fuel_message("2026-12-05T12:30:59Z", 100.0, 0.5),
        fuel_message("2026-12-05T12:31:00Z", 99.8, 0.5),
        fuel_message("2026-12-05T12:34:59Z", 87.0, 0.5),
        fuel_message("2026-12-05T12:36:00Z", 86.9, 50.0),
    ]

    tumbling_candidates = detect_fuel_drop_windows(
        messages, slide_minutes=5
    )
    sliding_candidates = detect_fuel_drop_windows(messages)

    assert tumbling_candidates == []
    assert len(sliding_candidates) == 1
    assert sliding_candidates[0]["window_start"].isoformat() == (
        "2026-12-05T12:31:00+00:00"
    )
    assert sliding_candidates[0]["persen_turun"] > 10


def test_fuel_increase_and_moving_window_do_not_alert() -> None:
    """Kenaikan BBM atau kecepatan di atas ambang membatalkan alert."""
    rising_fuel = [
        fuel_message("2026-12-05T12:31:00Z", 100.0, 0.5),
        fuel_message("2026-12-05T12:35:59Z", 115.0, 0.5),
    ]
    moving_truck = [
        fuel_message("2026-12-05T12:31:00Z", 100.0, 0.5),
        fuel_message("2026-12-05T12:33:00Z", 90.0, 12.0),
        fuel_message("2026-12-05T12:35:59Z", 80.0, 0.5),
    ]

    assert detect_fuel_drop_windows(rising_fuel) == []
    assert detect_fuel_drop_windows(moving_truck) == []


def test_overlapping_fuel_windows_produce_one_alert_document() -> None:
    """Window tumpang tindih untuk satu kejadian memakai satu ID alert."""
    messages = [
        fuel_message(f"2026-12-05T12:{minute:02d}:00Z", fuel, 0.5)
        for minute, fuel in (
            (30, 100.0),
            (31, 98.0),
            (32, 96.0),
            (33, 94.0),
            (34, 92.0),
            (35, 90.0),
            (36, 82.0),
        )
    ]

    candidates = detect_fuel_drop_windows(messages)
    alerts = deduplicate_fuel_drop_alerts(
        [build_fuel_drop_alert(candidate) for candidate in candidates]
    )

    assert len(candidates) > 1
    assert len(alerts) == 1
    assert alerts[0]["_id"] == fuel_drop_alert_id(
        "TRK-010", "2026-12-05T12:32:00Z"
    )
    assert alerts[0]["alert_type"] == "FUEL_DROP"
    assert alerts[0]["severity"] == "critical"
    assert {
        "window_start",
        "window_end",
        "fuel_awal",
        "fuel_akhir",
        "persen_turun",
    }.issubset(alerts[0])

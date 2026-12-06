"""Tes fungsi murni simulator real-time."""

import json
import random

import pytest

from src.simulator.generate_sample import (
    DEFAULT_DIRTY_PERCENTAGES,
    choose_driving_event,
    driving_event_truth,
    inject_event,
    overspeed_speed_at,
)
from src.simulator.realtime import (
    dirty_percentages_from_env,
    encode_message,
    mqtt_topic,
    realtime_driving_event_settings,
    realtime_fuel_drop_settings,
)


def test_dirty_percentage_environment_defaults_and_validation() -> None:
    """Persentase memakai nilai baku dan menolak total yang tidak valid."""
    assert dirty_percentages_from_env({}) == DEFAULT_DIRTY_PERCENTAGES
    assert dirty_percentages_from_env({"GPS_JUMP_PCT": "2"})["GPS_JUMP"] == 2
    with pytest.raises(ValueError):
        dirty_percentages_from_env({"GPS_JUMP_PCT": "101"})
    with pytest.raises(ValueError):
        dirty_percentages_from_env(
            {
                "GPS_JUMP_PCT": "80",
                "NULL_COORD_PCT": "30",
            }
        )


def test_topic_and_json_encoding_preserve_message_fields() -> None:
    """Topik dan encoding mempertahankan bentuk pesan kontrak."""
    message = {
        "device_id": "TRK-001",
        "device_type": "telematics",
        "vehicle_id": "B 9001 KX",
        "timestamp": "2026-12-03T00:00:00Z",
        "seq": 1,
        "data": {"lat": -6.9, "lon": 107.6, "status": "DRIVING"},
    }

    assert mqtt_topic(message["device_id"]) == "fleet/truck/TRK-001/telemetry"
    assert json.loads(encode_message(message)) == message


def test_fuel_drop_settings_can_be_configured_from_environment() -> None:
    """Interval dan batas penurunan dapat dioverride lewat environment."""
    config = {
        "fuel_drop": {
            "min_drop_pct": 12,
            "max_drop_pct": 25,
            "duration_min": 5,
            "realtime_interval_min": 12,
        }
    }

    settings = realtime_fuel_drop_settings(
        {
            "FUEL_DROP_MIN_PCT": "15",
            "FUEL_DROP_MAX_PCT": "20",
            "FUEL_DROP_INTERVAL_MIN": "8",
        },
        config,
    )

    assert settings == {
        "min_drop_pct": 15,
        "max_drop_pct": 20,
        "duration_min": 5,
        "interval_min": 8,
    }
    with pytest.raises(ValueError):
        realtime_fuel_drop_settings({"FUEL_DROP_INTERVAL_MIN": "nan"}, config)


def test_seeded_driving_event_injection_and_truth_values() -> None:
    """Event mengemudi memakai nilai terukur dan truth yang dapat diulang."""
    first_rng = random.Random(42)
    second_rng = random.Random(42)
    first_choices = [choose_driving_event(first_rng) for _ in range(10)]
    second_choices = [choose_driving_event(second_rng) for _ in range(10)]

    assert first_choices == second_choices

    braking = {"device_id": "TRK-001", "seq": 12, "timestamp": "2026-12-05T00:00:00Z",
               "data": {"accel_ms2": 0.0, "speed_kmh": 60.0}}
    acceleration = {"device_id": "TRK-002", "seq": 13, "timestamp": "2026-12-05T00:00:01Z",
                    "data": {"accel_ms2": 0.0, "speed_kmh": 60.0}}
    overspeed = {"device_id": "TRK-003", "seq": 14, "timestamp": "2026-12-05T00:00:02Z",
                 "data": {"accel_ms2": 0.0, "speed_kmh": 60.0}}

    inject_event(braking, "HARSH_BRAKING", random.Random(4))
    inject_event(acceleration, "HARSH_ACCEL", random.Random(5))
    inject_event(overspeed, "OVERSPEED", random.Random(6))

    assert -6.0 <= braking["data"]["accel_ms2"] <= -3.8
    assert 3.2 <= acceleration["data"]["accel_ms2"] <= 5.0
    assert 92.0 <= overspeed["data"]["speed_kmh"] <= 110.0
    assert driving_event_truth(braking, "HARSH_BRAKING") == {
        "jenis": "HARSH_BRAKING",
        "device_id": "TRK-001",
        "seq": 12,
        "timestamp": "2026-12-05T00:00:00Z",
        "nilai": braking["data"]["accel_ms2"],
    }


def test_overspeed_ramps_up_holds_and_returns_smoothly() -> None:
    """Kecepatan overspeed mencapai puncak dan kembali ke kecepatan awal."""
    speeds = [
        overspeed_speed_at(60.0, 100.0, second, ramp_seconds=10, hold_seconds=4)
        for second in range(25)
    ]

    assert speeds[1] > speeds[0]
    assert speeds[10:15] == [100.0] * 5
    assert speeds[15] < speeds[14]
    assert speeds[-1] == 60.0
    assert max(abs(right - left) for left, right in zip(speeds, speeds[1:])) == 4.0


def test_driving_event_interval_settings_defaults_and_validation() -> None:
    """Rentang interval event memakai nilai default dan menolak nilai salah."""
    assert realtime_driving_event_settings({}) == {
        "interval_min": 3.0,
        "interval_max": 6.0,
    }
    assert realtime_driving_event_settings(
        {"DRIVING_EVENT_INTERVAL_MIN": "4", "DRIVING_EVENT_INTERVAL_MAX": "8"}
    ) == {"interval_min": 4.0, "interval_max": 8.0}
    with pytest.raises(ValueError):
        realtime_driving_event_settings(
            {"DRIVING_EVENT_INTERVAL_MIN": "8", "DRIVING_EVENT_INTERVAL_MAX": "4"}
        )

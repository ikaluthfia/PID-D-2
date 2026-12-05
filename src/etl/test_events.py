"""Tes untuk deteksi event, fuel drop, dan pembentukan trip."""

import pandas as pd

from src.etl.events import (
    build_trips,
    detect_driving_events,
    detect_fuel_drop,
)


def make_frame(rows: list[dict]) -> pd.DataFrame:
    """Membuat data berurut dengan timestamp UTC."""
    frame = pd.DataFrame(rows)
    frame["timestamp"] = pd.to_datetime(frame["timestamp"], utc=True)
    return frame


def test_detect_harsh_braking_strict_boundary() -> None:
    """Percepatan tepat di batas -3.5 bukan pengereman keras."""
    frame = make_frame(
        [
            {"device_id": "TRK-001", "timestamp": "2026-11-20T00:00:00Z", "accel_ms2": -3.5, "speed_kmh": 40},
            {"device_id": "TRK-001", "timestamp": "2026-11-20T00:00:01Z", "accel_ms2": -3.51, "speed_kmh": 40},
        ]
    )

    events = detect_driving_events(frame)

    assert events["event_type"].tolist() == ["HARSH_BRAKING"]
    assert events.iloc[0]["nilai"] == -3.51


def test_detect_harsh_acceleration() -> None:
    """Akselerasi di atas ambang menjadi satu event."""
    frame = make_frame(
        [{"device_id": "TRK-001", "timestamp": "2026-11-20T00:00:00Z", "accel_ms2": 3.01, "speed_kmh": 40}]
    )

    events = detect_driving_events(frame)

    assert events["event_type"].tolist() == ["HARSH_ACCEL"]


def test_detect_overspeed() -> None:
    """Kecepatan di atas 90 km/jam menjadi event overspeed."""
    frame = make_frame(
        [{"device_id": "TRK-001", "timestamp": "2026-11-20T00:00:00Z", "accel_ms2": 0, "speed_kmh": 90.01}]
    )

    events = detect_driving_events(frame)

    assert events["event_type"].tolist() == ["OVERSPEED"]


def test_fuel_drop_when_stopped_creates_single_alert() -> None:
    """Penurunan bahan bakar lebih dari 10 persen saat berhenti menjadi alert."""
    frame = make_frame(
        [
            {"device_id": "TRK-001", "timestamp": f"2026-11-20T00:0{minute}:00Z", "fuel_l": fuel, "speed_kmh": 0}
            for minute, fuel in ((0, 100), (1, 98), (2, 96), (3, 94), (4, 92), (5, 89))
        ]
    )

    alerts = detect_fuel_drop(frame)

    assert len(alerts) == 1
    assert alerts.iloc[0]["fuel_awal"] == 100
    assert alerts.iloc[0]["fuel_akhir"] == 89
    assert alerts.iloc[0]["severity"] == "critical"


def test_fuel_drop_while_moving_is_not_alerted() -> None:
    """Penurunan bahan bakar saat bergerak tidak menjadi alert."""
    frame = make_frame(
        [
            {"device_id": "TRK-001", "timestamp": f"2026-11-20T00:0{minute}:00Z", "fuel_l": fuel, "speed_kmh": 30}
            for minute, fuel in ((0, 100), (1, 98), (2, 96), (3, 94), (4, 92), (5, 89))
        ]
    )

    assert detect_fuel_drop(frame).empty


def test_fuel_refill_is_not_alerted() -> None:
    """Kenaikan bahan bakar tidak dianggap sebagai pencurian."""
    frame = make_frame(
        [
            {"device_id": "TRK-001", "timestamp": f"2026-11-20T00:0{minute}:00Z", "fuel_l": fuel, "speed_kmh": 0}
            for minute, fuel in ((0, 100), (1, 102), (2, 105), (3, 107), (4, 109), (5, 112))
        ]
    )

    assert detect_fuel_drop(frame).empty


def test_trip_short_stop_does_not_split_and_long_stop_does() -> None:
    """Berhenti sepuluh menit menyambung trip, berhenti lima belas menit memutus."""
    rows = [
        ("00:00", 30, -6.90, 107.60, 100),
        ("00:01", 0, -6.90, 107.61, 99),
        ("00:11", 30, -6.90, 107.62, 98),
        ("00:20", 0, -6.90, 107.63, 97),
        ("00:35", 30, -6.90, 107.64, 96),
        ("00:36", 0, -6.90, 107.65, 95),
        ("00:51", 0, -6.90, 107.65, 95),
    ]
    frame = make_frame(
        [
            {
                "device_id": "TRK-001",
                "timestamp": f"2026-11-20T{minute}:00Z",
                "speed_kmh": speed,
                "lat": lat,
                "lon": lon,
                "fuel_l": fuel,
            }
            for minute, speed, lat, lon, fuel in rows
        ]
    )

    trips = build_trips(frame)

    assert len(trips) == 2
    assert trips.iloc[0]["start_time"] == pd.Timestamp("2026-11-20T00:00:00Z")
    assert trips.iloc[0]["end_time"] == pd.Timestamp("2026-11-20T00:20:00Z")
    assert trips.iloc[0]["n_titik"] == 4
    assert trips.iloc[1]["start_time"] == pd.Timestamp("2026-11-20T00:35:00Z")


def test_trip_refuel_increase_does_not_reduce_efficiency() -> None:
    """Kenaikan fuel saat jeda diabaikan dari hitungan konsumsi."""
    frame = make_frame(
        [
            {"device_id": "TRK-001", "timestamp": "2026-11-20T00:00:00Z", "speed_kmh": 30, "lat": -6.9, "lon": 107.6, "fuel_l": 100},
            {"device_id": "TRK-001", "timestamp": "2026-11-20T00:01:00Z", "speed_kmh": 30, "lat": -6.9, "lon": 107.61, "fuel_l": 99},
            {"device_id": "TRK-001", "timestamp": "2026-11-20T00:02:00Z", "speed_kmh": 0, "lat": -6.9, "lon": 107.61, "fuel_l": 110},
            {"device_id": "TRK-001", "timestamp": "2026-11-20T00:17:00Z", "speed_kmh": 0, "lat": -6.9, "lon": 107.61, "fuel_l": 110},
        ]
    )

    trips = build_trips(frame)

    assert len(trips) == 1
    assert trips.iloc[0]["bbm_terpakai_l"] == 1
    assert pd.isna(trips.iloc[0]["km_per_l"]) is False

"""Tes pemetaan baris fakta tanpa koneksi layanan."""

from datetime import date, datetime, timezone

import pandas as pd

from src.dags.etl_helpers import map_fact_rows


def test_map_fact_rows_resolves_dimensions_assignments_and_utc_keys() -> None:
    """Empat jenis fakta memakai surrogate key dan timestamp UTC yang tepat."""
    timestamp = pd.Timestamp("2026-11-28T10:15:00Z")
    clean_messages = pd.DataFrame(
        [
            {
                "device_id": "TRK-001",
                "vehicle_id": "B 9001 KX",
                "timestamp": timestamp,
                "lat": -6.9,
                "lon": 107.6,
                "speed_kmh": 60.0,
            },
            {
                "device_id": "TRK-001",
                "vehicle_id": "B 9001 KX",
                "timestamp": pd.Timestamp("2026-11-28T10:30:00Z"),
                "lat": -6.8,
                "lon": 107.7,
                "speed_kmh": 40.0,
            },
        ]
    )
    driving_events = pd.DataFrame(
        [
            {
                "device_id": "TRK-001",
                "vehicle_id": "B 9001 KX",
                "timestamp": timestamp,
                "event_type": "HARSH_BRAKING",
                "nilai": -4.2,
            }
        ]
    )
    fuel_alerts = pd.DataFrame(
        [
            {
                "device_id": "TRK-001",
                "window_start": timestamp,
                "window_end": pd.Timestamp("2026-11-28T10:20:00Z"),
                "fuel_awal": 100.0,
                "fuel_akhir": 85.0,
                "persen_turun": 15.0,
                "severity": "critical",
            }
        ]
    )
    trips = pd.DataFrame(
        [
            {
                "device_id": "TRK-001",
                "vehicle_id": "B 9001 KX",
                "trip_id": "TRK-001-001",
                "start_time": timestamp,
                "end_time": pd.Timestamp("2026-11-28T10:30:00Z"),
                "jarak_km": 10.0,
                "bbm_terpakai_l": 2.0,
                "km_per_l": 5.0,
            }
        ]
    )
    scores = pd.DataFrame(
        [
            {
                "driver_id": "DRV-001",
                "tanggal": date(2026, 11, 28),
                "jarak_km": 10.0,
                "n_rem": 1,
                "n_akselerasi": 0,
                "n_overspeed": 0,
                "skor": 50.0,
            }
        ]
    )
    assignments = pd.DataFrame(
        [
            {
                "device_id": "TRK-001",
                "vehicle_id": "B 9001 KX",
                "driver_id": "DRV-001",
                "valid_from": date(2026, 11, 20),
                "valid_to": date(2026, 12, 10),
            }
        ]
    )

    result = map_fact_rows(
        date(2026, 11, 28),
        clean_messages,
        driving_events,
        fuel_alerts,
        trips,
        scores,
        assignments,
        {"B 9001 KX": 11},
        {"DRV-001": 21},
        {"HARSH_BRAKING": 1, "FUEL_DROP": 4},
    )

    assert len(result["fact_trip"]) == 1
    assert result["fact_trip"][0]["trip_id"] == "TRK-001-20261128-001"
    assert result["fact_trip"][0]["vehicle_key"] == 11
    assert result["fact_trip"][0]["driver_key"] == 21
    assert result["fact_trip"][0]["time_key"] == 2026112810
    assert result["fact_trip"][0]["avg_speed_kmh"] == 50.0
    assert result["fact_driver_daily"][0]["driver_score"] == 50.0
    assert result["fact_driving_event"][0]["event_type_key"] == 1
    assert result["fact_driving_event"][0]["lat"] == -6.9
    assert result["fact_alert"][0]["event_type_key"] == 4
    assert result["fact_alert"][0]["fuel_drop_l"] == 15.0
    assert result["fact_alert"][0]["severity"] == "critical"


def test_map_fact_rows_rejects_missing_active_assignment() -> None:
    """Baris fakta tanpa assignment gagal dengan pesan yang jelas."""
    timestamp = datetime(2026, 11, 28, 10, tzinfo=timezone.utc)
    with pd.option_context("mode.copy_on_write", True):
        clean_messages = pd.DataFrame(
            [
                {
                    "device_id": "TRK-001",
                    "vehicle_id": "B 9001 KX",
                    "timestamp": timestamp,
                    "lat": -6.9,
                    "lon": 107.6,
                }
            ]
        )
    empty = pd.DataFrame(columns=["device_id", "timestamp", "event_type", "nilai"])
    trips = pd.DataFrame(
        [
            {
                "device_id": "TRK-001",
                "vehicle_id": "B 9001 KX",
                "trip_id": "TRK-001-001",
                "start_time": timestamp,
                "end_time": timestamp,
                "jarak_km": 0.0,
                "bbm_terpakai_l": 0.0,
                "km_per_l": pd.NA,
            }
        ]
    )
    assignments = pd.DataFrame(
        columns=["device_id", "vehicle_id", "driver_id", "valid_from", "valid_to"]
    )

    try:
        map_fact_rows(
            date(2026, 11, 28),
            clean_messages,
            empty,
            pd.DataFrame(),
            trips,
            pd.DataFrame(),
            assignments,
            {"B 9001 KX": 11},
            {},
            {},
        )
    except ValueError as error:
        assert "Assignment aktif tidak ditemukan" in str(error)
    else:
        raise AssertionError("Assignment yang hilang harus menghentikan pemetaan.")

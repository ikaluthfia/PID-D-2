"""Tes untuk skor harian pengemudi."""

import pandas as pd

from src.etl.score import driver_daily_score


def test_distance_under_one_km_scores_one_hundred() -> None:
    """Jarak di bawah satu kilometer selalu mendapat skor 100."""
    events = pd.DataFrame(
        [
            {
                "device_id": "TRK-001",
                "timestamp": "2026-11-20T00:01:00Z",
                "event_type": "HARSH_BRAKING",
            }
        ]
    )
    distances = pd.DataFrame(
        [{"device_id": "TRK-001", "tanggal": "2026-11-20", "jarak_km": 0.5}]
    )
    assignments = pd.DataFrame(
        [{"device_id": "TRK-001", "driver_id": "DRV-001", "tanggal": "2026-11-20"}]
    )

    scores = driver_daily_score(events, distances, assignments)

    assert scores.iloc[0]["skor"] == 100
    assert scores.iloc[0]["n_rem"] == 1


def test_score_is_clamped_at_zero_and_contract_assignments_work() -> None:
    """Skor tidak negatif dan assignment vehicle_id memakai valid_from/to."""
    events = pd.DataFrame(
        [
            {
                "device_id": "TRK-001",
                "vehicle_id": "B 9001 KX",
                "timestamp": f"2026-11-20T00:0{minute}:00Z",
                "event_type": "HARSH_BRAKING",
            }
            for minute in range(10)
        ]
    )
    distances = pd.DataFrame(
        [{"device_id": "TRK-001", "vehicle_id": "B 9001 KX", "start_time": "2026-11-20T00:00:00Z", "jarak_km": 1.0}]
    )
    assignments = pd.DataFrame(
        [
            {
                "vehicle_id": "B 9001 KX",
                "driver_id": "DRV-001",
                "valid_from": "2026-11-01",
                "valid_to": "2026-11-30",
            }
        ]
    )

    scores = driver_daily_score(events, distances, assignments)

    assert len(scores) == 1
    assert scores.iloc[0]["driver_id"] == "DRV-001"
    assert scores.iloc[0]["n_rem"] == 10
    assert scores.iloc[0]["skor"] == 0

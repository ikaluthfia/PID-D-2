"""Tes kecil untuk fungsi generator data contoh."""

import random
from datetime import datetime, timezone

from generate_sample import (
    RoutePath,
    choose_dirty_targets,
    choose_event_targets,
    haversine_km,
    inject_event,
    rounded_count,
    timestamp_text,
)


def test_route_interpolation_and_haversine() -> None:
    """Interpolasi rute menghasilkan titik tengah dan jarak wajar."""
    route = RoutePath([[0.0, 0.0], [0.0, 1.0]])
    midpoint = route.position(route.total_km / 2)

    assert midpoint == (0.0, 0.5)
    assert 110 < haversine_km((0.0, 0.0), (0.0, 1.0)) < 112


def test_injection_counts_and_event_separation() -> None:
    """Jumlah sisipan sesuai persentase dan event antar dataset terpisah."""
    percentages = {
        "GPS_JUMP": 0.5,
        "NULL_COORD": 0.5,
        "DUPLICATE": 1.0,
        "LATE_MESSAGE": 1.0,
    }
    dirty = choose_dirty_targets(20_000, percentages, random.Random(42), set())
    assert sum(value == "GPS_JUMP" for value in dirty.values()) == 100
    assert sum(value == "NULL_COORD" for value in dirty.values()) == 100
    assert sum(value == "DUPLICATE" for value in dirty.values()) == 200
    assert sum(value == "LATE_MESSAGE" for value in dirty.values()) == 200
    assert rounded_count(20_160, 0.5) == 101

    weekly_events, _ = choose_event_targets(20_000, random.Random(42), False)
    high_rate_events, fuel_windows = choose_event_targets(21_600, random.Random(42), True)
    assert len(weekly_events) == 110
    assert set(high_rate_events.values()) == {"FUEL_DROP"}
    assert len(high_rate_events) == 3
    assert len(fuel_windows) == 93


def test_event_injection_and_timestamp_uses_utc() -> None:
    """Event memperbarui percepatan dan timestamp tetap berakhiran Z."""
    message = {"data": {"accel_ms2": 0.0, "speed_kmh": 20.0}}

    inject_event(message, "HARSH_BRAKING")

    assert message["data"]["accel_ms2"] < -3.5
    assert timestamp_text(datetime(2026, 12, 3, tzinfo=timezone.utc)) == "2026-12-03T00:00:00Z"

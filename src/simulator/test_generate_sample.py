"""Tes kecil untuk fungsi generator data contoh."""

import random
from datetime import datetime, timezone

from generate_sample import (
    RoutePath,
    apply_dirty_type,
    choose_dirty_type,
    choose_dirty_targets,
    choose_event_targets,
    create_message,
    haversine_km,
    inject_event,
    load_routes,
    make_trucks,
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


def test_realtime_message_and_dirty_choice_are_seeded() -> None:
    """Pesan real-time memakai skema yang sama dan pilihan kotor berulang."""
    rng = random.Random(42)
    truck = make_trucks(load_routes(), rng)[0]
    message = create_message(
        truck,
        1,
        datetime(2026, 12, 3, tzinfo=timezone.utc),
        1,
        rng,
        None,
        {},
    )
    percentages = {
        "GPS_JUMP": 0.5,
        "NULL_COORD": 0.5,
        "DUPLICATE": 1.0,
        "LATE_MESSAGE": 1.0,
    }
    first_rng = random.Random(7)
    second_rng = random.Random(7)
    selections = [choose_dirty_type(first_rng, percentages) for _ in range(1000)]
    repeated = [choose_dirty_type(second_rng, percentages) for _ in range(1000)]

    assert message["device_id"].startswith("TRK-")
    assert message["seq"] == 1
    assert message["data"]["status"] in {"DRIVING", "STOPPED", "REFUEL"}
    assert selections == repeated
    assert 0 < sum(selection is not None for selection in selections) < 1000


def test_dirty_message_transformation_does_not_change_source() -> None:
    """Penyisipan GPS jump dan koordinat null tidak mengubah pesan asal."""
    original = {
        "device_id": "TRK-001",
        "seq": 1,
        "data": {"lat": -6.9, "lon": 107.6},
    }

    jumped = apply_dirty_type(original, "GPS_JUMP")
    null_coordinate = apply_dirty_type(original, "NULL_COORD")

    assert jumped["data"]["lon"] != original["data"]["lon"]
    assert null_coordinate["data"]["lat"] is None
    assert original["data"] == {"lat": -6.9, "lon": 107.6}

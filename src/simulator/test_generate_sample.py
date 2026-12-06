"""Tes kecil untuk fungsi generator data contoh."""

import random
from datetime import datetime, timedelta, timezone
from typing import Any

from generate_sample import (
    RoutePath,
    apply_dirty_type,
    choose_dirty_type,
    choose_dirty_targets,
    choose_event_targets,
    create_message,
    fuel_drop_is_complete,
    fuel_drop_truth,
    haversine_km,
    inject_event,
    load_routes,
    make_trucks,
    rounded_count,
    start_fuel_drop,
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


def test_create_message_can_hold_stop_and_refuel_status() -> None:
    """Status backfill menjaga jarak saat berhenti dan menambah BBM saat isi ulang."""
    rng = random.Random(11)
    truck = make_trucks(load_routes(), rng)[0]
    initial_fuel = truck["fuel_l"]
    initial_distance = truck["distance_km"]
    timestamp = datetime(2026, 12, 1, tzinfo=timezone.utc)

    stopped = create_message(
        truck, 1, timestamp, 60, rng, None, force_status="STOPPED"
    )
    refueling = create_message(
        truck, 2, timestamp + timedelta(minutes=1), 60, rng, None, force_status="REFUEL"
    )

    assert stopped["data"]["status"] == "STOPPED"
    assert stopped["data"]["speed_kmh"] == 0
    assert truck["distance_km"] == initial_distance
    assert refueling["data"]["status"] == "REFUEL"
    assert truck["fuel_l"] == min(truck["tank_capacity_l"], initial_fuel + 6)


def test_fuel_drop_is_seeded_stopped_and_consistent() -> None:
    """Fuel drop berulang dengan seed dan menjaga status serta persentase BBM."""
    start = datetime(2026, 12, 2, 21, tzinfo=timezone.utc)

    def run_event() -> tuple[list[dict[str, Any]], dict[str, Any], int]:
        rng = random.Random(51)
        truck = make_trucks(load_routes(), rng)[0]
        state = start_fuel_drop(truck, start, rng, 12, 25, 300)
        messages = [
            create_message(
                truck,
                seq,
                start + timedelta(seconds=(seq - 1) * 10),
                10,
                rng,
                state,
            )
            for seq in range(1, 32)
        ]
        state["end_seq"] = 31
        return (
            messages,
            fuel_drop_truth(state, start + timedelta(minutes=5)),
            truck["tank_capacity_l"],
        )

    first_messages, first_truth, tank_capacity = run_event()
    second_messages, second_truth, _ = run_event()
    fuel_levels = [message["data"]["fuel_l"] for message in first_messages]

    assert first_messages == second_messages
    assert first_truth == second_truth
    assert all(message["data"]["status"] == "STOPPED" for message in first_messages)
    assert all(
        message["data"]["speed_kmh"] < 2 for message in first_messages
    )
    assert fuel_levels[-1] < fuel_levels[0] * 0.9
    assert all(
        message["data"]["fuel_pct"]
        == round(message["data"]["fuel_l"] / tank_capacity * 100, 2)
        for message in first_messages
    )
    assert first_truth["event_type"] == "FUEL_DROP"
    assert first_truth["seq"] == 31
    assert 12 <= first_truth["persen_turun"] <= 25
    assert fuel_drop_is_complete(
        {"start_time": start, "duration_seconds": 300},
        start + timedelta(minutes=5),
    )


def test_realtime_fuel_drop_holds_stop_for_sliding_window_alignment() -> None:
    """Truk tetap berhenti sesudah fuel drop agar window geser tetap utuh."""
    start = datetime(2026, 12, 5, 12, 30, 39, tzinfo=timezone.utc)
    rng = random.Random(72)
    truck = make_trucks(load_routes(), rng)[0]
    state = start_fuel_drop(
        truck,
        start,
        rng,
        min_drop_pct=15,
        max_drop_pct=15,
        duration_seconds=300,
        stop_padding_seconds=60,
    )
    messages = [
        create_message(
            truck,
            seq,
            start + timedelta(seconds=offset),
            1,
            rng,
            state,
        )
        for seq, offset in enumerate((300, 359, 360), start=1)
    ]

    assert all(message["data"]["status"] == "STOPPED" for message in messages)
    assert messages[0]["data"]["fuel_l"] == messages[-1]["data"]["fuel_l"]
    assert not fuel_drop_is_complete(state, start + timedelta(minutes=5))
    assert fuel_drop_is_complete(state, start + timedelta(minutes=6))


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

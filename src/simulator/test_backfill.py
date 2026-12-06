"""Tes generator telemetri historis."""

import copy
from datetime import datetime, timedelta, timezone

from src.simulator.backfill import generate_backfill_records
from src.simulator.generate_sample import load_config, load_routes


def test_backfill_records_are_seeded_and_include_all_event_classes() -> None:
    """Seed tetap menghasilkan pesan, sisipan, dan truth yang sama."""
    config = copy.deepcopy(load_config())
    config["fuel_drop"]["sample_events_per_3h"] = 1
    start = datetime(2026, 11, 28, tzinfo=timezone.utc)
    end = start + timedelta(hours=3)

    first = list(generate_backfill_records(start, end, config, load_routes(), 73))
    second = list(generate_backfill_records(start, end, config, load_routes(), 73))
    event_types = {
        record.event_truth["event_type"]
        for record in first
        if record.event_truth is not None
    }
    dirty_types = {
        record.dirty_type for record in first if record.dirty_type is not None
    }

    assert first == second
    assert event_types == {
        "HARSH_BRAKING",
        "HARSH_ACCEL",
        "OVERSPEED",
        "FUEL_DROP",
    }
    assert dirty_types == {
        "GPS_JUMP",
        "NULL_COORD",
        "DUPLICATE",
        "LATE_MESSAGE",
    }
    assert len(first) == 3600 + 36
    assert all(record.message["seq"] >= 1 for record in first)
    assert sum(
        record.event_truth["event_type"] == "FUEL_DROP"
        for record in first
        if record.event_truth is not None
    ) == 1

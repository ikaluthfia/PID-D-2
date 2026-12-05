"""Tes fungsi murni simulator real-time."""

import json

import pytest

from src.simulator.generate_sample import DEFAULT_DIRTY_PERCENTAGES
from src.simulator.realtime import dirty_percentages_from_env, encode_message, mqtt_topic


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

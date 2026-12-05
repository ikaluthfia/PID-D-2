"""Tes fungsi murni bridge MQTT ke Kafka."""

import pytest

from src.bridge.mqtt_to_kafka import device_key


def test_device_key_uses_device_id() -> None:
    """Key Kafka berasal dari device_id tanpa memodifikasi payload."""
    payload = b'{"device_id":"TRK-001","seq":1}'

    assert device_key(payload) == b"TRK-001"


def test_device_key_rejects_missing_device_id() -> None:
    """Payload tanpa device_id ditolak secara eksplisit."""
    with pytest.raises(ValueError):
        device_key(b'{"seq":1}')

"""Memeriksa jumlah, truth log, rentang koordinat, dan event data contoh."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
SAMPLE_DIR = ROOT / "data" / "sample"
DIRTY_TYPES = ("GPS_JUMP", "NULL_COORD", "DUPLICATE", "LATE_MESSAGE")


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    """Membaca objek JSON dari berkas JSONL."""
    with path.open(encoding="utf-8") as file:
        return [json.loads(line) for line in file if line.strip()]


def message_key(row: dict[str, Any]) -> tuple[str, int, str]:
    """Membuat kunci pesan berdasarkan device, seq, dan timestamp."""
    return row["device_id"], row["seq"], row["timestamp"]


def inspect_dataset(name: str) -> None:
    """Memeriksa satu set data contoh dan mencetak ringkasan hasilnya."""
    data_path = SAMPLE_DIR / f"{name}.jsonl"
    truth_path = SAMPLE_DIR / f"{name}_truth_log.jsonl"
    events_path = SAMPLE_DIR / f"{name}_events_truth.jsonl"
    meta_path = SAMPLE_DIR / f"{name}_meta.json"
    truth = read_jsonl(truth_path)
    events = read_jsonl(events_path)
    with meta_path.open(encoding="utf-8") as file:
        meta = json.load(file)

    print(f"\n[{name}]")
    for path in (data_path, truth_path, events_path, meta_path):
        with path.open(encoding="utf-8") as file:
            line_count = sum(1 for _ in file)
        print(f"  {path.name}: {line_count} baris")

    truth_counts = Counter(row["dirty_type"] for row in truth)
    print("  Data kotor (truth dibanding meta):")
    for dirty_type in DIRTY_TYPES:
        expected = meta["dirty_counts"].get(dirty_type, 0)
        actual = truth_counts.get(dirty_type, 0)
        result = "OK" if expected == actual else "TIDAK COCOK"
        print(f"    {dirty_type}: {actual} / {expected} [{result}]")

    dirty_keys = {message_key(row) for row in truth}
    event_keys = {message_key(row) for row in events}
    latitudes: list[float] = []
    longitudes: list[float] = []
    unplanned_accel_count = 0
    with data_path.open(encoding="utf-8") as file:
        for line in file:
            if not line.strip():
                continue
            message = json.loads(line)
            key = message_key(message)
            data = message["data"]
            if key not in dirty_keys:
                lat = data["lat"]
                lon = data["lon"]
                if lat is not None and lon is not None and not (lat == 0.0 and lon == 0.0):
                    latitudes.append(float(lat))
                    longitudes.append(float(lon))
            if key not in event_keys and not -3.5 <= data["accel_ms2"] <= 3.0:
                unplanned_accel_count += 1

    if latitudes and longitudes:
        lat_range = (min(latitudes), max(latitudes))
        lon_range = (min(longitudes), max(longitudes))
        in_bounds = (
            -8.5 <= lat_range[0] <= lat_range[1] <= -5.5
            and 105 <= lon_range[0] <= lon_range[1] <= 113
        )
        print(
            f"  Rentang koordinat valid: lat {lat_range[0]:.4f}..{lat_range[1]:.4f}, "
            f"lon {lon_range[0]:.4f}..{lon_range[1]:.4f} [{ 'OK' if in_bounds else 'DI LUAR BATAS' }]"
        )
    else:
        print("  Rentang koordinat valid: tidak ada")
    print(f"  Accel di luar ambang bukan event sengaja: {unplanned_accel_count}")

    event_counts = Counter(row["event_type"] for row in events)
    print("  Event sengaja (truth dibanding meta):")
    for event_type, expected in meta["event_counts"].items():
        actual = event_counts.get(event_type, 0)
        result = "OK" if expected == actual else "TIDAK COCOK"
        print(f"    {event_type}: {actual} / {expected} [{result}]")


def main() -> None:
    """Memeriksa kedua set data yang dihasilkan."""
    for dataset_name in ("week_600s", "last3h_10s"):
        inspect_dataset(dataset_name)


if __name__ == "__main__":
    main()

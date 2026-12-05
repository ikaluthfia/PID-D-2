"""Pemeriksaan dan pelaporan kualitas data telematika."""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from typing import Any

import pandas as pd


DIRTY_FLAGS = {
    "NULL_COORD": "is_null_coord",
    "DUPLICATE": "is_duplicate",
    "LATE_MESSAGE": "is_late",
    "GPS_JUMP": "is_gps_jump",
}
REPORT_TYPES = ("GPS_JUMP", "NULL_COORD", "DUPLICATE", "LATE_MESSAGE")
MESSAGE_COLUMNS = (
    "device_id",
    "device_type",
    "vehicle_id",
    "timestamp",
    "seq",
    "lat",
    "lon",
    "speed_kmh",
    "fuel_l",
    "fuel_pct",
    "engine_temp_c",
    "rpm",
    "accel_ms2",
    "status",
)


def load_messages(path: str | Path) -> pd.DataFrame:
    """Membaca JSONL telematika dan meratakan data menjadi kolom."""
    records: list[dict[str, Any]] = []
    with Path(path).open(encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            if not line.strip():
                continue
            record = json.loads(line)
            if not isinstance(record, dict):
                raise ValueError(f"Baris {line_number} harus berupa objek JSON.")
            data = record.pop("data", {})
            if data is None:
                data = {}
            if not isinstance(data, dict):
                raise ValueError(f"Field data pada baris {line_number} harus berupa objek.")
            records.append({**record, **data})

    frame = pd.DataFrame.from_records(records)
    if "timestamp" not in frame.columns and not frame.empty:
        raise ValueError("Pesan harus memiliki field timestamp.")
    if "timestamp" in frame.columns:
        frame["timestamp"] = pd.to_datetime(frame["timestamp"], utc=True, errors="raise")
    frame["row_id"] = range(len(frame))
    for column in MESSAGE_COLUMNS:
        if column not in frame.columns:
            frame[column] = pd.NA
    ordered_columns = ["row_id", *MESSAGE_COLUMNS]
    extra_columns = [column for column in frame.columns if column not in ordered_columns]
    return frame[ordered_columns + extra_columns]


def _is_missing(value: Any) -> bool:
    """Memeriksa nilai hilang tanpa menganggap array sebagai boolean."""
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _stable_key(value: Any) -> Any:
    """Menghasilkan nilai kunci yang stabil untuk data pandas."""
    if _is_missing(value):
        return None
    if hasattr(value, "item"):
        return value.item()
    return value


def _point_is_null(lat: Any, lon: Any) -> bool:
    """Memeriksa koordinat null sesuai definisi kontrak."""
    return (
        _is_missing(lat)
        or _is_missing(lon)
        or (lat == 0.0 and lon == 0.0)
    )


def _haversine_km(lat_a: float, lon_a: float, lat_b: float, lon_b: float) -> float:
    """Menghitung jarak Haversine dalam kilometer."""
    lat_a_rad, lon_a_rad, lat_b_rad, lon_b_rad = map(
        math.radians, (lat_a, lon_a, lat_b, lon_b)
    )
    delta_lat = lat_b_rad - lat_a_rad
    delta_lon = lon_b_rad - lon_a_rad
    value = (
        math.sin(delta_lat / 2) ** 2
        + math.cos(lat_a_rad)
        * math.cos(lat_b_rad)
        * math.sin(delta_lon / 2) ** 2
    )
    return 6371.0 * 2 * math.asin(math.sqrt(value))


def _arrival_order(df: pd.DataFrame) -> pd.DataFrame:
    """Mengembalikan baris dalam urutan kedatangan yang stabil."""
    if "row_id" not in df.columns:
        raise ValueError("DataFrame harus memiliki kolom row_id.")
    return df.sort_values("row_id", kind="mergesort")


def flag_dirty(df: pd.DataFrame) -> pd.DataFrame:
    """Menandai koordinat null, duplikat, pesan terlambat, dan GPS jump."""
    required = {"row_id", "device_id", "seq", "timestamp", "lat", "lon"}
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"Kolom wajib tidak tersedia: {', '.join(sorted(missing))}")

    flagged = df.copy().reset_index(drop=True)
    flagged["timestamp"] = pd.to_datetime(flagged["timestamp"], utc=True, errors="raise")
    flagged["is_null_coord"] = [
        _point_is_null(lat, lon) for lat, lon in zip(flagged["lat"], flagged["lon"])
    ]
    flagged["is_duplicate"] = False
    flagged["is_late"] = False
    flagged["is_gps_jump"] = False

    seen_sequences: set[tuple[Any, Any]] = set()
    seen_timestamps: set[tuple[Any, Any]] = set()
    max_sequences: dict[Any, float] = {}
    last_valid_points: dict[Any, tuple[float, float, pd.Timestamp]] = {}

    for index, row in _arrival_order(flagged).iterrows():
        device_id = _stable_key(row["device_id"])
        seq = _stable_key(row["seq"])
        timestamp = row["timestamp"]
        sequence_key = (device_id, seq)
        timestamp_key = (device_id, _stable_key(timestamp))

        duplicate = (
            (seq is not None and sequence_key in seen_sequences)
            or (
                not pd.isna(timestamp)
                and timestamp_key in seen_timestamps
            )
        )
        flagged.at[index, "is_duplicate"] = duplicate
        if seq is not None:
            seen_sequences.add(sequence_key)
        if not pd.isna(timestamp):
            seen_timestamps.add(timestamp_key)

        if device_id is not None and not _is_missing(seq):
            try:
                numeric_seq = float(seq)
            except (TypeError, ValueError):
                numeric_seq = math.nan
            if math.isfinite(numeric_seq):
                previous_max = max_sequences.get(device_id)
                flagged.at[index, "is_late"] = (
                    previous_max is not None and numeric_seq < previous_max
                )
                max_sequences[device_id] = (
                    numeric_seq
                    if previous_max is None
                    else max(previous_max, numeric_seq)
                )

        if flagged.at[index, "is_null_coord"] or duplicate or pd.isna(timestamp):
            continue

        lat = float(row["lat"])
        lon = float(row["lon"])
        previous_point = last_valid_points.get(device_id)
        is_jump = False
        if previous_point is not None:
            previous_lat, previous_lon, previous_timestamp = previous_point
            elapsed_seconds = abs((timestamp - previous_timestamp).total_seconds())
            if elapsed_seconds > 0:
                speed_kmh = (
                    _haversine_km(previous_lat, previous_lon, lat, lon)
                    / elapsed_seconds
                    * 3600
                )
                is_jump = speed_kmh > 200
        flagged.at[index, "is_gps_jump"] = is_jump
        if not is_jump:
            last_valid_points[device_id] = (lat, lon, timestamp)

    for flag_column in DIRTY_FLAGS.values():
        flagged[flag_column] = flagged[flag_column].astype(bool)
    return flagged


def _late_watermark_drops(df: pd.DataFrame) -> pd.Series:
    """Menandai pesan yang lebih dari dua menit di belakang watermark truk."""
    drop_flags = pd.Series(False, index=df.index, dtype=bool)
    latest_timestamp: dict[Any, pd.Timestamp] = {}
    for index, row in _arrival_order(df).iterrows():
        device_id = _stable_key(row["device_id"])
        timestamp = row["timestamp"]
        if device_id is None or pd.isna(timestamp):
            continue
        previous_latest = latest_timestamp.get(device_id)
        if (
            bool(row["is_late"])
            and previous_latest is not None
            and timestamp < previous_latest - pd.Timedelta(minutes=2)
        ):
            drop_flags.at[index] = True
        if previous_latest is None or timestamp > previous_latest:
            latest_timestamp[device_id] = timestamp
    return drop_flags


def clean(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Membuang pesan kotor dan mempertahankan pesan late di dalam watermark."""
    flagged = flag_dirty(df)
    flagged["_drop_late_watermark"] = _late_watermark_drops(flagged)
    reason_flags = {
        "NULL_COORD": flagged["is_null_coord"],
        "DUPLICATE": flagged["is_duplicate"],
        "GPS_JUMP": flagged["is_gps_jump"],
        "LATE_MESSAGE": flagged["_drop_late_watermark"],
    }

    reason_by_index: dict[Any, str] = {}
    for index in flagged.index:
        reasons = [
            dirty_type
            for dirty_type, mask in reason_flags.items()
            if bool(mask.at[index])
        ]
        if reasons:
            reason_by_index[index] = ",".join(reasons)

    dropped_indices = list(reason_by_index)
    df_dibuang = flagged.loc[dropped_indices].copy()
    df_dibuang["alasan"] = [reason_by_index[index] for index in dropped_indices]
    df_dibuang = df_dibuang.drop(columns="_drop_late_watermark")

    df_bersih = flagged.drop(index=dropped_indices).drop(
        columns="_drop_late_watermark"
    )
    df_bersih = df_bersih.sort_values("timestamp", kind="mergesort", na_position="last")
    return df_bersih, df_dibuang


def _read_truth(path: str | Path) -> list[dict[str, Any]]:
    """Membaca truth log JSONL dan memeriksa jenis data kotor."""
    rows: list[dict[str, Any]] = []
    with Path(path).open(encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            if not line.strip():
                continue
            record = json.loads(line)
            if not isinstance(record, dict):
                raise ValueError(f"Truth log baris {line_number} harus berupa objek JSON.")
            dirty_type = record.get("dirty_type", record.get("jenis"))
            if not dirty_type:
                raise ValueError(
                    f"Truth log baris {line_number} tidak memiliki dirty_type atau jenis."
                )
            rows.append(
                {
                    "device_id": _stable_key(record.get("device_id")),
                    "seq": _stable_key(record.get("seq")),
                    "jenis": str(dirty_type),
                }
            )
    return rows


def dq_report(df_flagged: pd.DataFrame, truth_path: str | Path) -> pd.DataFrame:
    """Membandingkan flag hasil pemeriksaan dengan truth log sisipan."""
    required = {"device_id", "seq", *DIRTY_FLAGS.values()}
    missing = required.difference(df_flagged.columns)
    if missing:
        raise ValueError(f"Kolom wajib tidak tersedia: {', '.join(sorted(missing))}")

    truth_rows = _read_truth(truth_path)
    truth_by_type: dict[str, set[tuple[Any, Any]]] = {
        dirty_type: set() for dirty_type in DIRTY_FLAGS
    }
    for record in truth_rows:
        if record["jenis"] in truth_by_type:
            truth_by_type[record["jenis"]].add(
                (record["device_id"], record["seq"])
            )

    report_rows = []
    for dirty_type in REPORT_TYPES:
        flag_column = DIRTY_FLAGS[dirty_type]
        actual_keys = {
            (_stable_key(row.device_id), _stable_key(row.seq))
            for row in df_flagged.loc[df_flagged[flag_column].astype(bool)].itertuples()
        }
        expected_keys = truth_by_type[dirty_type]
        true_positive = actual_keys & expected_keys
        false_positive = actual_keys - expected_keys
        missed = expected_keys - actual_keys
        inserted_count = len(expected_keys)
        report_rows.append(
            {
                "jenis": dirty_type,
                "disisipkan": inserted_count,
                "tertangkap": len(actual_keys),
                "benar": len(true_positive),
                "salah_tangkap": len(false_positive),
                "terlewat": len(missed),
                "persen_tertangkap": (
                    round(len(true_positive) * 100 / inserted_count, 2)
                    if inserted_count
                    else 0.0
                ),
            }
        )
    return pd.DataFrame(
        report_rows,
        columns=(
            "jenis",
            "disisipkan",
            "tertangkap",
            "benar",
            "salah_tangkap",
            "terlewat",
            "persen_tertangkap",
        ),
    )


def to_dq_events(df_dibuang: pd.DataFrame) -> list[dict[str, Any]]:
    """Mengubah setiap alasan pembuangan menjadi dokumen dq_events."""
    required = {"device_id", "seq", "timestamp", "alasan"}
    missing = required.difference(df_dibuang.columns)
    if missing:
        raise ValueError(f"Kolom wajib tidak tersedia: {', '.join(sorted(missing))}")

    events: list[dict[str, Any]] = []
    for row in df_dibuang.itertuples(index=False):
        reasons = [reason for reason in str(row.alasan).split(",") if reason]
        for reason in reasons:
            timestamp = row.timestamp
            if isinstance(timestamp, pd.Timestamp):
                timestamp = timestamp.to_pydatetime()
            events.append(
                {
                    "device_id": row.device_id,
                    "seq": row.seq,
                    "timestamp": timestamp,
                    "jenis": reason,
                    "detail": f"Pesan dibuang karena {reason}.",
                }
            )
    return events


def main() -> None:
    """Menjalankan laporan data quality dari berkas JSONL."""
    parser = argparse.ArgumentParser(description="Laporan data quality telematika.")
    parser.add_argument("messages", type=Path, help="Path file JSONL pesan")
    args = parser.parse_args()
    truth_path = args.messages.with_name(f"{args.messages.stem}_truth_log.jsonl")
    flagged = flag_dirty(load_messages(args.messages))
    print(dq_report(flagged, truth_path).to_string(index=False))


if __name__ == "__main__":
    main()

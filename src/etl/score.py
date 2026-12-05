"""Penghitungan skor pengemudi harian dari event dan jarak trip."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date
from typing import Any

import pandas as pd

from src.etl.events import DEFAULT_THRESHOLDS


SCORE_COLUMNS = (
    "driver_id",
    "tanggal",
    "jarak_km",
    "n_rem",
    "n_akselerasi",
    "n_overspeed",
    "skor",
)
EVENT_PENALTIES = {
    "HARSH_BRAKING": ("penalty_harsh_braking", "n_rem"),
    "HARSH_ACCEL": ("penalty_harsh_accel", "n_akselerasi"),
    "OVERSPEED": ("penalty_overspeed", "n_overspeed"),
}


def _to_date(value: Any) -> date | None:
    """Mengubah tanggal atau timestamp menjadi tanggal kalender."""
    if pd.isna(value):
        return None
    return pd.Timestamp(value).date()


def _assignment_range(row: Any) -> tuple[date | None, date | None]:
    """Mengembalikan rentang aktif dari satu baris assignment."""
    values = row._asdict()
    if "tanggal" in values and not pd.isna(values["tanggal"]):
        assignment_date = _to_date(values["tanggal"])
        return assignment_date, assignment_date
    start = _to_date(values.get("valid_from"))
    end_value = values.get("valid_to")
    end = _to_date(end_value) if not pd.isna(end_value) else None
    return start, end


def _assignment_matches(
    row: Any, device_id: Any, vehicle_id: Any, day: date
) -> bool:
    """Memeriksa identitas kendaraan dan masa berlaku assignment."""
    values = row._asdict()
    identifiers = {
        value
        for value in (values.get("device_id"), values.get("vehicle_id"))
        if value is not None and not pd.isna(value)
    }
    if device_id not in identifiers and (
        vehicle_id is None or vehicle_id not in identifiers
    ):
        return False
    start, end = _assignment_range(row)
    return (start is None or day >= start) and (end is None or day <= end)


def _driver_for(
    assignments: pd.DataFrame,
    device_id: Any,
    vehicle_id: Any,
    day: date,
) -> Any | None:
    """Mencari pengemudi yang aktif pada kendaraan dan tanggal tertentu."""
    matches = [
        row
        for row in assignments.itertuples(index=False)
        if _assignment_matches(row, device_id, vehicle_id, day)
    ]
    if not matches:
        return None
    if len(matches) > 1:
        matches.sort(
            key=lambda row: _assignment_range(row)[0] or date.min,
            reverse=True,
        )
    return matches[0].driver_id


def _source_day(row: Any, date_columns: tuple[str, ...]) -> date | None:
    """Membaca tanggal dari kolom tanggal atau timestamp."""
    values = row._asdict()
    for column in date_columns:
        if column in values:
            day = _to_date(values[column])
            if day is not None:
                return day
    return None


def _thresholds(values: Mapping[str, float] | None) -> dict[str, float]:
    """Menggabungkan ambang baku dengan nilai dari pemanggil."""
    result = DEFAULT_THRESHOLDS.copy()
    if values is not None:
        result.update(values)
    return result


def driver_daily_score(
    events: pd.DataFrame,
    trips_or_distance: pd.DataFrame,
    assignments: pd.DataFrame,
    thresholds: Mapping[str, float] | None = None,
) -> pd.DataFrame:
    """Menghitung skor event dan jarak untuk setiap pengemudi per hari."""
    if "driver_id" not in assignments.columns:
        raise ValueError("Assignments harus memiliki kolom driver_id.")
    if not {"device_id", "timestamp", "event_type"}.issubset(events.columns):
        raise ValueError("Events harus memiliki device_id, timestamp, dan event_type.")
    if "device_id" not in trips_or_distance.columns and "vehicle_id" not in trips_or_distance.columns:
        raise ValueError("Data jarak harus memiliki device_id atau vehicle_id.")
    distance_column = next(
        (
            column
            for column in ("jarak_km", "distance_km")
            if column in trips_or_distance.columns
        ),
        None,
    )
    if distance_column is None:
        raise ValueError("Data jarak harus memiliki jarak_km atau distance_km.")
    if not any(
        column in assignments.columns for column in ("device_id", "vehicle_id")
    ):
        raise ValueError("Assignments harus memiliki device_id atau vehicle_id.")
    if not (
        "tanggal" in assignments.columns
        or {"valid_from", "valid_to"}.intersection(assignments.columns)
    ):
        raise ValueError("Assignments harus memiliki tanggal atau valid_from/valid_to.")

    limits = _thresholds(thresholds)
    score_rows: dict[tuple[Any, date], dict[str, Any]] = {}

    for row in trips_or_distance.itertuples(index=False):
        day = _source_day(row, ("tanggal", "start_time", "timestamp"))
        if day is None:
            continue
        device_id = getattr(row, "device_id", None)
        vehicle_id = getattr(row, "vehicle_id", None)
        driver_id = _driver_for(assignments, device_id, vehicle_id, day)
        if driver_id is None:
            continue
        key = (driver_id, day)
        score_row = score_rows.setdefault(
            key,
            {
                "driver_id": driver_id,
                "tanggal": day,
                "jarak_km": 0.0,
                "n_rem": 0,
                "n_akselerasi": 0,
                "n_overspeed": 0,
            },
        )
        distance = getattr(row, distance_column)
        if not pd.isna(distance):
            score_row["jarak_km"] += float(distance)

    for row in events.itertuples(index=False):
        day = _source_day(row, ("tanggal", "timestamp", "event_time"))
        if day is None or row.event_type not in EVENT_PENALTIES:
            continue
        device_id = getattr(row, "device_id", None)
        vehicle_id = getattr(row, "vehicle_id", None)
        driver_id = _driver_for(assignments, device_id, vehicle_id, day)
        if driver_id is None:
            continue
        key = (driver_id, day)
        score_row = score_rows.setdefault(
            key,
            {
                "driver_id": driver_id,
                "tanggal": day,
                "jarak_km": 0.0,
                "n_rem": 0,
                "n_akselerasi": 0,
                "n_overspeed": 0,
            },
        )
        score_row[EVENT_PENALTIES[row.event_type][1]] += 1

    result = []
    for score_row in score_rows.values():
        distance_km = score_row["jarak_km"]
        if distance_km < 1:
            score = 100.0
        else:
            penalty = sum(
                limits[penalty_key] * score_row[count_key]
                for penalty_key, count_key in EVENT_PENALTIES.values()
            )
            score = max(0.0, 100.0 - penalty / (distance_km / 100))
        result.append({**score_row, "skor": score})

    return pd.DataFrame(result, columns=SCORE_COLUMNS).sort_values(
        ["tanggal", "driver_id"], kind="mergesort"
    ).reset_index(drop=True)

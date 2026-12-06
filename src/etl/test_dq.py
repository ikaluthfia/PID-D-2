"""Tes untuk fungsi pemeriksaan data quality telematika."""

import json
from pathlib import Path

import pandas as pd

from src.etl.dq import clean, dq_report, flag_dirty, load_messages, to_dq_events


def make_frame(rows: list[dict]) -> pd.DataFrame:
    """Membuat DataFrame pengujian dengan urutan kedatangan eksplisit."""
    frame = pd.DataFrame(rows)
    frame["timestamp"] = pd.to_datetime(frame["timestamp"], utc=True)
    frame["row_id"] = range(len(frame))
    return frame


def message(
    seq: int,
    timestamp: str,
    lat: float | None = -6.9,
    lon: float | None = 107.6,
    device_id: str = "TRK-001",
) -> dict:
    """Membuat baris telematika kecil untuk pengujian."""
    return {
        "device_id": device_id,
        "seq": seq,
        "timestamp": timestamp,
        "lat": lat,
        "lon": lon,
    }


def test_load_messages_flattens_data_and_keeps_source_order(tmp_path: Path) -> None:
    """Loader meratakan field dan menyimpan ID berdasarkan urutan sumber."""
    path = tmp_path / "messages.jsonl"
    path.write_text(
        json.dumps(
            {
                "device_id": "TRK-001",
                "timestamp": "2026-11-20T09:15:02Z",
                "seq": 1,
                "data": {"lat": -6.9, "lon": 107.6, "status": "DRIVING"},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    frame = load_messages(path)

    assert frame.loc[0, "row_id"] == 0
    assert frame.loc[0, "lat"] == -6.9
    assert frame.loc[0, "status"] == "DRIVING"
    assert str(frame.loc[0, "timestamp"].tz) == "UTC"


def test_load_and_flag_dirty_preserve_late_arrival_order(tmp_path: Path) -> None:
    """Urutan sumber Mongo tetap dipakai untuk menandai pesan terlambat."""
    path = tmp_path / "arrival_order.jsonl"
    records = [
        {
            "device_id": "TRK-001",
            "timestamp": "2026-11-20T00:03:00Z",
            "seq": 4,
            "ingested_at": "2026-11-20T00:03:01Z",
            "data": {"lat": -6.9, "lon": 107.6},
        },
        {
            "device_id": "TRK-001",
            "timestamp": "2026-11-20T00:00:00Z",
            "seq": 1,
            "ingested_at": "2026-11-20T00:03:02Z",
            "data": {"lat": -6.9, "lon": 107.6},
        },
    ]
    path.write_text(
        "".join(json.dumps(record) + "\n" for record in records),
        encoding="utf-8",
    )

    messages = load_messages(path)
    flagged = flag_dirty(messages)
    clean_rows, dropped = clean(messages)

    assert messages["seq"].tolist() == [4, 1]
    assert flagged["is_late"].tolist() == [False, True]
    assert clean_rows["seq"].tolist() == [4]
    assert dropped["seq"].tolist() == [1]
    assert dropped.iloc[0]["alasan"] == "LATE_MESSAGE"


def test_flag_dirty_detects_null_coordinates() -> None:
    """NULL_COORD aktif untuk nilai null atau koordinat nol."""
    frame = make_frame(
        [
            message(1, "2026-11-20T00:00:00Z", lat=None),
            message(2, "2026-11-20T00:01:00Z", lat=0.0, lon=0.0),
        ]
    )

    flagged = flag_dirty(frame)

    assert flagged["is_null_coord"].tolist() == [True, True]


def test_flag_dirty_detects_duplicate_by_device_and_seq() -> None:
    """Pesan kedua dengan kunci device_id dan seq sama dianggap duplikat."""
    first = message(1, "2026-11-20T00:00:00Z")
    second = message(1, "2026-11-20T00:01:00Z")

    flagged = flag_dirty(make_frame([first, second]))

    assert flagged["is_duplicate"].tolist() == [False, True]


def test_flag_dirty_detects_late_sequence_in_arrival_order() -> None:
    """Seq lebih kecil dari maksimum yang sudah datang ditandai late."""
    frame = make_frame(
        [
            message(2, "2026-11-20T00:02:00Z"),
            message(1, "2026-11-20T00:01:00Z"),
        ]
    )

    flagged = flag_dirty(frame)

    assert flagged["is_late"].tolist() == [False, True]


def test_flag_dirty_gps_jump_uses_last_valid_point() -> None:
    """NULL_COORD dan titik lonjakan tidak mengganti titik acuan valid."""
    frame = make_frame(
        [
            message(1, "2026-11-20T00:00:00Z", lat=-6.9, lon=107.6),
            message(2, "2026-11-20T00:01:00Z", lat=None),
            message(3, "2026-11-20T00:02:00Z", lat=-6.9, lon=110.0),
            message(4, "2026-11-20T00:03:00Z", lat=-6.9, lon=107.61),
        ]
    )

    flagged = flag_dirty(frame)

    assert flagged["is_gps_jump"].tolist() == [False, False, True, False]


def test_clean_uses_late_watermark_and_emits_reasons() -> None:
    """Pesan late dalam watermark dipertahankan, yang lebih tua dibuang."""
    frame = make_frame(
        [
            message(1, "2026-11-20T00:00:00Z"),
            message(3, "2026-11-20T00:03:00Z", device_id="TRK-002"),
            message(2, "2026-11-20T00:02:00Z", device_id="TRK-002"),
            message(1, "2026-11-20T00:00:00Z", device_id="TRK-002"),
        ]
    )

    clean_rows, dropped = clean(frame)

    assert 2 in clean_rows["seq"].tolist()
    dropped_row = dropped.loc[dropped["device_id"] == "TRK-002"].iloc[0]
    assert dropped_row["seq"] == 1
    assert dropped_row["alasan"] == "LATE_MESSAGE"


def test_dq_report_compares_truth_keys(tmp_path: Path) -> None:
    """Laporan menghitung true positive, false positive, dan miss."""
    frame = make_frame(
        [
            message(1, "2026-11-20T00:00:00Z", lat=None),
            message(2, "2026-11-20T00:01:00Z"),
        ]
    )
    flagged = flag_dirty(frame)
    truth_path = tmp_path / "truth.jsonl"
    truth_path.write_text(
        json.dumps(
            {
                "device_id": "TRK-001",
                "seq": 1,
                "dirty_type": "NULL_COORD",
            }
        )
        + "\n"
        + json.dumps(
            {
                "device_id": "TRK-001",
                "seq": 2,
                "dirty_type": "NULL_COORD",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    report = dq_report(flagged, truth_path).set_index("jenis")

    assert report.loc["NULL_COORD", "disisipkan"] == 2
    assert report.loc["NULL_COORD", "tertangkap"] == 1
    assert report.loc["NULL_COORD", "benar"] == 1
    assert report.loc["NULL_COORD", "salah_tangkap"] == 0
    assert report.loc["NULL_COORD", "terlewat"] == 1
    assert report.loc["NULL_COORD", "persen_tertangkap"] == 50.0


def test_to_dq_events_creates_one_document_per_reason() -> None:
    """Setiap alasan pembuangan menjadi dokumen dq_events tersendiri."""
    dropped = pd.DataFrame(
        [
            {
                "device_id": "TRK-001",
                "seq": 4,
                "timestamp": pd.Timestamp("2026-11-20T00:00:00Z"),
                "alasan": "NULL_COORD,GPS_JUMP",
            }
        ]
    )

    events = to_dq_events(dropped)

    assert [event["jenis"] for event in events] == ["NULL_COORD", "GPS_JUMP"]
    assert all(event["device_id"] == "TRK-001" for event in events)


def test_sample_week_report_runs_with_truth_log() -> None:
    """Data contoh mingguan dapat dimuat dan dibandingkan dengan truth log."""
    repo_root = Path(__file__).resolve().parents[2]
    sample_path = repo_root / "data" / "sample" / "week_600s.jsonl"
    truth_path = repo_root / "data" / "sample" / "week_600s_truth_log.jsonl"

    report = dq_report(flag_dirty(load_messages(sample_path)), truth_path)

    assert report["jenis"].tolist() == [
        "GPS_JUMP",
        "NULL_COORD",
        "DUPLICATE",
        "LATE_MESSAGE",
    ]
    assert (report["disisipkan"] > 0).all()

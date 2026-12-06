from datetime import datetime, timezone

import pytest

from src.dashboard.logic import (
    average_latest_window,
    build_positions,
    count_alerts_by_type,
    merge_alerts,
    parse_utc_timestamp,
    rank_driver_scores,
    summarize_dq_documents,
)


def test_parse_utc_timestamp_normalizes_utc_and_rejects_bad_types() -> None:
    assert parse_utc_timestamp("2026-12-04T10:00:00Z") == datetime(
        2026, 12, 4, 10, tzinfo=timezone.utc
    )
    assert parse_utc_timestamp(datetime(2026, 12, 4, 10)) == datetime(
        2026, 12, 4, 10, tzinfo=timezone.utc
    )
    with pytest.raises(ValueError):
        parse_utc_timestamp("bukan-waktu")
    with pytest.raises(TypeError):
        parse_utc_timestamp(123)


def test_build_positions_uses_latest_record_and_data_time_alert_window() -> None:
    latest = datetime(2026, 12, 4, 10, tzinfo=timezone.utc)
    positions = build_positions(
        [
            {
                "device_id": "TRK-001",
                "vehicle_id": "old plate",
                "timestamp": "2026-12-04T09:59:00Z",
                "data": {"lat": -6.9, "lon": 107.6, "speed_kmh": 20, "fuel_pct": 70},
            },
            {
                "device_id": "TRK-001",
                "vehicle_id": "old plate",
                "timestamp": "2026-12-04T10:00:00Z",
                "data": {"lat": -6.8, "lon": 107.5, "speed_kmh": 22, "fuel_pct": 68},
            },
            {
                "device_id": "TRK-002",
                "vehicle_id": "B 9002 KX",
                "timestamp": "2026-12-04T09:59:30Z",
                "data": {"lat": -6.7, "lon": 107.4, "speed_kmh": 0, "fuel_pct": 50},
            },
            {
                "device_id": "TRK-003",
                "vehicle_id": "B 9003 KX",
                "timestamp": "2026-12-04T09:58:00Z",
                "data": {"lat": -6.6, "lon": 107.3, "speed_kmh": 10, "fuel_pct": 45},
            },
        ],
        [
            {
                "device_id": "TRK-001",
                "timestamp": "2026-12-04T09:50:00Z",
            },
            {
                "device_id": "TRK-003",
                "timestamp": "2026-12-04T09:44:59Z",
            },
        ],
        latest,
        vehicle_ids={"TRK-001": "B 9001 KX"},
    )

    assert len(positions) == 3
    assert positions[0]["timestamp"] == "2026-12-04T10:00:00Z"
    assert positions[0]["vehicle_id"] == "B 9001 KX"
    assert positions[0]["status"] == "alert"
    assert positions[1]["status"] == "stopped"
    assert positions[2]["status"] == "moving"


def test_merge_alerts_deduplicates_and_sets_fuel_drop_critical() -> None:
    mongo_alert = {
        "alert_type": "FUEL_DROP",
        "device_id": "TRK-001",
        "vehicle_id": "B 9001 KX",
        "timestamp": "2026-12-04T10:00:00Z",
        "severity": "warning",
    }
    warehouse_alert = {
        "event_type": "FUEL_DROP",
        "device_id": "TRK-001",
        "vehicle_id": "B 9001 KX",
        "timestamp": datetime(2026, 12, 4, 10, tzinfo=timezone.utc),
        "severity": "critical",
    }

    alerts = merge_alerts([mongo_alert], [warehouse_alert])

    assert len(alerts) == 1
    assert alerts[0]["severity"] == "critical"
    assert alerts[0]["alert_type"] == "FUEL_DROP"


def test_count_alerts_by_type_uses_latest_data_not_wall_clock() -> None:
    latest = datetime(2026, 12, 4, 10, tzinfo=timezone.utc)
    counts = count_alerts_by_type(
        [
            {"alert_type": "OVERSPEED", "timestamp": "2026-12-04T09:01:00Z"},
            {"alert_type": "OVERSPEED", "timestamp": "2026-12-04T08:59:59Z"},
            {"alert_type": "FUEL_DROP", "timestamp": "2026-12-04T10:01:00Z"},
        ],
        latest,
    )

    assert counts == {
        "HARSH_BRAKING": 0,
        "HARSH_ACCEL": 0,
        "OVERSPEED": 1,
        "FUEL_DROP": 0,
    }


def test_average_latest_window_prefers_newest_aggregate_then_raw_fallback() -> None:
    latest = datetime(2026, 12, 4, 10, tzinfo=timezone.utc)
    aggregate = average_latest_window(
        [
            {
                "window_minutes": 1,
                "window_end": "2026-12-04T09:59:00Z",
                "avg_speed_kmh": 30,
            },
            {
                "window_minutes": 1,
                "window_end": "2026-12-04T10:00:00Z",
                "avg_speed_kmh": 40,
            },
            {
                "window_minutes": 15,
                "window_end": "2026-12-04T10:00:00Z",
                "avg_speed_kmh": 90,
            },
        ],
        [],
        latest,
    )
    fallback = average_latest_window(
        [],
        [
            {
                "timestamp": "2026-12-04T09:59:30Z",
                "data": {"speed_kmh": 20},
            },
            {
                "timestamp": "2026-12-04T10:00:00Z",
                "data": {"speed_kmh": 40},
            },
            {
                "timestamp": "2026-12-04T09:58:59Z",
                "data": {"speed_kmh": 100},
            },
        ],
        latest,
    )

    assert aggregate == 40
    assert fallback == 30


def test_average_latest_window_weights_trucks_by_message_count() -> None:
    latest = datetime(2026, 12, 4, 10, tzinfo=timezone.utc)
    average = average_latest_window(
        [
            {
                "window_minutes": 1,
                "window_end": "2026-12-04T10:00:00Z",
                "avg_speed_kmh": 20,
                "msg_count": 3,
            },
            {
                "window_minutes": 1,
                "window_end": "2026-12-04T10:00:00Z",
                "avg_speed_kmh": 50,
                "msg_count": 1,
            },
        ],
        [],
        latest,
    )

    assert average == 27.5


def test_average_latest_window_ignores_stale_aggregates() -> None:
    latest = datetime(2026, 12, 4, 10, tzinfo=timezone.utc)
    average = average_latest_window(
        [
            {
                "window_minutes": 1,
                "window_end": "2026-12-04T09:58:00Z",
                "avg_speed_kmh": 90,
                "msg_count": 20,
            }
        ],
        [
            {
                "timestamp": "2026-12-04T09:59:30Z",
                "data": {"speed_kmh": 30},
            }
        ],
        latest,
    )

    assert average == 30


def test_rank_driver_scores_selects_extremes_from_latest_day() -> None:
    rows = [
        {
            "date": "2026-12-03",
            "driver_id": "DRV-OLD",
            "name": "Lama",
            "driver_score": 1,
        },
        *[
            {
                "date": "2026-12-04",
                "driver_id": f"DRV-{index:03d}",
                "name": f"Pengemudi {index}",
                "driver_score": index,
            }
            for index in range(1, 8)
        ],
    ]

    ranking = rank_driver_scores(rows)

    assert ranking["date"] == "2026-12-04"
    assert [row["driver_score"] for row in ranking["lowest"]] == [1, 2, 3, 4, 5]
    assert [row["driver_score"] for row in ranking["highest"]] == [7, 6, 5, 4, 3]


def test_summarize_dq_documents_aggregates_daily_rows() -> None:
    summary = summarize_dq_documents(
        [
            {
                "report_date": "2026-12-03",
                "rows": [
                    {
                        "jenis": "LATE_MESSAGE",
                        "disisipkan": 3,
                        "tertangkap": 2,
                        "benar": 2,
                        "salah_tangkap": 0,
                        "terlewat": 1,
                    }
                ],
            },
            {
                "report_date": "2026-12-04",
                "rows": [
                    {
                        "jenis": "LATE_MESSAGE",
                        "disisipkan": 1,
                        "tertangkap": 1,
                        "benar": 1,
                        "salah_tangkap": 0,
                        "terlewat": 0,
                    }
                ],
            },
        ]
    )

    late_row = next(row for row in summary if row["jenis"] == "LATE_MESSAGE")
    assert late_row == {
        "jenis": "LATE_MESSAGE",
        "disisipkan": 4,
        "tertangkap": 3,
        "benar": 3,
        "salah_tangkap": 0,
        "terlewat": 1,
        "persen_tertangkap": 75.0,
    }

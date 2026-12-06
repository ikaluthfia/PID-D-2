from src.dags.report_helpers import (
    aggregate_dq_reports,
    render_dq_markdown,
    render_signature_markdown,
)


def test_aggregate_dq_reports_sums_counts_and_capture_rate() -> None:
    summary, daily = aggregate_dq_reports(
        [
            {
                "report_date": "2026-11-29",
                "rows": [
                    {
                        "jenis": "LATE_MESSAGE",
                        "disisipkan": 2,
                        "tertangkap": 2,
                        "benar": 2,
                        "salah_tangkap": 0,
                        "terlewat": 0,
                    }
                ],
            },
            {
                "report_date": "2026-11-28",
                "rows": [
                    {
                        "jenis": "LATE_MESSAGE",
                        "disisipkan": 2,
                        "tertangkap": 1,
                        "benar": 1,
                        "salah_tangkap": 0,
                        "terlewat": 1,
                    }
                ],
            },
        ]
    )

    late_summary = next(row for row in summary if row["jenis"] == "LATE_MESSAGE")
    assert late_summary == {
        "jenis": "LATE_MESSAGE",
        "disisipkan": 4,
        "tertangkap": 3,
        "benar": 3,
        "salah_tangkap": 0,
        "terlewat": 1,
        "persen_tertangkap": 75.0,
    }
    assert [row["tanggal"] for row in daily] == [
        "2026-11-28",
        "2026-11-29",
    ]


def test_render_dq_markdown_includes_aggregate_and_daily_rows() -> None:
    summary, daily = aggregate_dq_reports(
        [
            {
                "report_date": "2026-11-28",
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
            }
        ]
    )

    report = render_dq_markdown(summary, daily, ["2026-11-28"])

    assert "Ringkasan agregat" in report
    assert "| LATE_MESSAGE | 1 | 1 | 1 | 0 | 0 | 100.00% |" in report
    assert (
        "| 2026-11-28 | LATE_MESSAGE | 1 | 1 | 1 | 0 | 0 | 100.00% |"
        in report
    )


def test_render_signature_markdown_selects_five_lowest_and_highest() -> None:
    scores = [
        {
            "driver_id": f"D{index}",
            "name": f"Driver {index}",
            "days": 7,
            "avg_score": float(index * 10),
        }
        for index in range(10)
    ]
    report = render_signature_markdown(
        {
            "FUEL_DROP": {"truth": 56, "fact": 54},
            "HARSH_BRAKING": {"truth": 7, "fact": 8},
        },
        scores,
        [
            {
                "vehicle_id": "TRK-001",
                "trip_count": 3,
                "distance_km": 600.0,
                "fuel_used_l": 100.0,
                "km_per_l": 6.0,
            }
        ],
        "2026-11-28 s.d. 2026-12-04",
    )

    assert "| FUEL_DROP | 56 | 54 | -2 |" in report
    assert "D0 | Driver 0 | 7 | 0.00" in report
    assert "D4 | Driver 4 | 7 | 40.00" in report
    assert "D9 | Driver 9 | 7 | 90.00" in report
    assert "D5 | Driver 5 | 7 | 50.00" in report
    assert "| TRK-001 | 3 | 600.00 | 100.00 | 6.00 |" in report

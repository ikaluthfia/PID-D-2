"""Fungsi ringkas untuk membentuk laporan kualitas data dan signature."""

from collections.abc import Iterable, Mapping, Sequence
from typing import Any


DQ_TYPES = ("GPS_JUMP", "NULL_COORD", "DUPLICATE", "LATE_MESSAGE")
DQ_METRICS = (
    "disisipkan",
    "tertangkap",
    "benar",
    "salah_tangkap",
    "terlewat",
)
SIGNATURE_EVENT_TYPES = (
    "FUEL_DROP",
    "HARSH_BRAKING",
    "HARSH_ACCEL",
    "OVERSPEED",
)


def aggregate_dq_reports(
    reports: Iterable[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Jumlahkan metrik DQ dan susun rincian berdasarkan tanggal."""
    totals = {
        event_type: {metric: 0 for metric in DQ_METRICS}
        for event_type in DQ_TYPES
    }
    daily_rows: list[dict[str, Any]] = []

    for report in sorted(reports, key=lambda item: str(item["report_date"])):
        report_date = str(report["report_date"])
        for source_row in report["rows"]:
            event_type = str(source_row["jenis"])
            if event_type not in totals:
                raise ValueError(f"Jenis DQ tidak dikenal: {event_type}")
            row = {
                "tanggal": report_date,
                "jenis": event_type,
                **{
                    metric: int(source_row[metric])
                    for metric in DQ_METRICS
                },
            }
            row["persen_tertangkap"] = (
                round(row["benar"] / row["disisipkan"] * 100, 2)
                if row["disisipkan"]
                else 0.0
            )
            daily_rows.append(row)
            for metric in DQ_METRICS:
                totals[event_type][metric] += row[metric]

    summary_rows = []
    for event_type in DQ_TYPES:
        row = {"jenis": event_type, **totals[event_type]}
        row["persen_tertangkap"] = (
            round(row["benar"] / row["disisipkan"] * 100, 2)
            if row["disisipkan"]
            else 0.0
        )
        summary_rows.append(row)

    return summary_rows, daily_rows


def render_dq_markdown(
    summary_rows: Sequence[Mapping[str, Any]],
    daily_rows: Sequence[Mapping[str, Any]],
    report_dates: Sequence[str],
) -> str:
    """Bentuk Markdown ringkasan agregat dan rincian DQ per tanggal."""
    date_range = (
        f"{report_dates[0]} s.d. {report_dates[-1]}"
        if report_dates
        else "belum ada tanggal"
    )
    columns = (
        "Jenis",
        "Disisipkan",
        "Tertangkap",
        "Benar",
        "Salah tangkap",
        "Terlewat",
        "% tertangkap",
    )
    lines = [
        "# Laporan Data Quality",
        "",
        f"Periode backfill UTC: {date_range} ({len(report_dates)} tanggal).",
        "",
        "## Ringkasan agregat",
        "",
        "| " + " | ".join(columns) + " |",
        "| " + " | ".join("---" for _ in columns) + " |",
    ]
    for row in summary_rows:
        values = [str(row["jenis"])]
        values.extend(str(row[metric]) for metric in DQ_METRICS)
        values.append(f'{float(row["persen_tertangkap"]):.2f}%')
        lines.append("| " + " | ".join(values) + " |")

    lines.extend(
        [
            "",
            "## Rincian per tanggal",
            "",
            "| Tanggal | " + " | ".join(columns) + " |",
            "| --- | " + " | ".join("---" for _ in columns) + " |",
        ]
    )
    for row in daily_rows:
        values = [str(row["tanggal"]), str(row["jenis"])]
        values.extend(str(row[metric]) for metric in DQ_METRICS)
        values.append(f'{float(row["persen_tertangkap"]):.2f}%')
        lines.append("| " + " | ".join(values) + " |")
    return "\n".join(lines) + "\n"


def render_signature_markdown(
    event_counts: Mapping[str, Mapping[str, int]],
    driver_scores: Sequence[Mapping[str, Any]],
    truck_metrics: Sequence[Mapping[str, Any]],
    period_label: str,
) -> str:
    """Bentuk laporan pembandingan event, skor, dan efisiensi truk."""
    lines = [
        "# Hasil Signature",
        "",
        f"Periode data UTC: {period_label}.",
        "",
        "## Event truth dibandingkan dengan warehouse",
        "",
        "| Jenis event | Disisipkan (truth) | Terdeteksi (fact) | Selisih fact - truth |",
        "| --- | ---: | ---: | ---: |",
    ]
    for event_type in SIGNATURE_EVENT_TYPES:
        counts = event_counts.get(event_type, {})
        truth_count = int(counts.get("truth", 0))
        fact_count = int(counts.get("fact", 0))
        lines.append(
            f"| {event_type} | {truth_count} | {fact_count} "
            f"| {fact_count - truth_count:+d} |"
        )

    ordered_scores = sorted(
        driver_scores,
        key=lambda row: (float(row["avg_score"]), str(row["driver_id"])),
    )

    def score_table(rows: Sequence[Mapping[str, Any]]) -> list[str]:
        table = [
            "| ID pengemudi | Nama | Hari | Rata-rata skor |",
            "| --- | --- | ---: | ---: |",
        ]
        if not rows:
            table.append("| (tidak ada) | - | - | - |")
        for row in rows:
            table.append(
                f'| {row["driver_id"]} | {row["name"]} | {int(row["days"])} '
                f'| {float(row["avg_score"]):.2f} |'
            )
        return table

    lines.extend(["", "## Lima skor rata-rata terendah", ""])
    lines.extend(score_table(ordered_scores[:5]))
    lines.extend(["", "## Lima skor rata-rata tertinggi", ""])
    lines.extend(score_table(list(reversed(ordered_scores[-5:]))))
    lines.extend(
        [
            "",
            "## Ringkasan km/L per truk",
            "",
            "| Truk | Jumlah trip | Jarak (km) | BBM (L) | km/L |",
            "| --- | ---: | ---: | ---: | ---: |",
        ]
    )
    for row in sorted(truck_metrics, key=lambda item: str(item["vehicle_id"])):
        km_per_l = (
            f'{float(row["km_per_l"]):.2f}'
            if row["km_per_l"] is not None
            else "n/a"
        )
        lines.append(
            f'| {row["vehicle_id"]} | {int(row["trip_count"])} '
            f'| {float(row["distance_km"]):.2f} '
            f'| {float(row["fuel_used_l"]):.2f} | {km_per_l} |'
        )
    return "\n".join(lines) + "\n"

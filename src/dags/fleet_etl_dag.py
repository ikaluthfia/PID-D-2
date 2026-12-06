"""DAG harian ETL telematika ke data warehouse fleet_dw."""

from __future__ import annotations

import json
import logging
import os
import pickle
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from pymongo import MongoClient, UpdateOne
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine


BACKFILL_START = datetime(2026, 11, 28, tzinfo=timezone.utc)
BACKFILL_END = datetime(2026, 12, 5, tzinfo=timezone.utc)
LOGGER = logging.getLogger(__name__)


def _interval(context: dict[str, Any]) -> tuple[datetime, datetime, date]:
    """Mengambil batas interval harian DAG dalam UTC."""
    import pandas as pd

    start = pd.Timestamp(context["data_interval_start"]).tz_convert("UTC").to_pydatetime()
    end = pd.Timestamp(context["data_interval_end"]).tz_convert("UTC").to_pydatetime()
    return start, end, start.date()


def _work_dir(day: date) -> Path:
    """Membuat direktori sementara untuk satu tanggal proses."""
    path = Path(os.environ.get("AIRFLOW_ETL_DIR", "/opt/airflow/data/etl")) / day.isoformat()
    path.mkdir(parents=True, exist_ok=True)
    return path


def _mongo_client() -> MongoClient:
    """Membuka koneksi MongoDB dan memastikan server merespons."""
    client = MongoClient(
        os.environ.get("MONGO_URI", "mongodb://mongodb:27017"),
        serverSelectionTimeoutMS=5000,
    )
    client.admin.command("ping")
    return client


def _timestamp_text(value: datetime) -> str:
    """Mengubah waktu UTC menjadi format ISO 8601 berakhiran Z."""
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace(
        "+00:00", "Z"
    )


def _mysql_engine(database: str) -> Engine:
    """Membuat engine MySQL dari kredensial lingkungan."""
    password = os.environ.get("MYSQL_ROOT_PASSWORD")
    if not password:
        raise RuntimeError("MYSQL_ROOT_PASSWORD belum diatur pada layanan Airflow.")
    url = URL.create(
        "mysql+pymysql",
        username=os.environ.get("MYSQL_USER", "root"),
        password=password,
        host=os.environ.get("MYSQL_HOST", "mysql"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        database=database,
    )
    return create_engine(url, pool_pre_ping=True, connect_args={"connect_timeout": 10})


def _json_default(value: Any) -> str:
    """Mengubah tipe waktu Mongo menjadi ISO 8601."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return _timestamp_text(value)
    raise TypeError(f"Tipe JSON tidak didukung: {type(value).__name__}.")


def extract(**context: Any) -> str:
    """Mengambil pesan mentah satu hari dan menyimpannya sebagai JSONL."""
    start, end, day = _interval(context)
    output_path = _work_dir(day) / "raw_messages.jsonl"
    projection = {
        "_id": 0,
        "device_id": 1,
        "device_type": 1,
        "vehicle_id": 1,
        "timestamp": 1,
        "seq": 1,
        "data": 1,
        "ingested_at": 1,
    }
    query = {
        "timestamp": {
            "$gte": _timestamp_text(start),
            "$lt": _timestamp_text(end),
        }
    }
    client = _mongo_client()
    count = 0
    try:
        collection = client["fleet"]["raw_messages"]
        cursor = collection.find(query, projection).sort(
            [("ingested_at", 1), ("_id", 1)]
        )
        with output_path.open("w", encoding="utf-8", newline="\n") as output:
            for record in cursor:
                output.write(
                    json.dumps(record, separators=(",", ":"), default=_json_default)
                    + "\n"
                )
                count += 1
    finally:
        client.close()

    LOGGER.info("Extract tanggal %s: %d pesan", day, count)
    return str(output_path)


def _daily_truth_file(start: datetime, end: datetime, day: date) -> Path:
    """Membuat potongan truth log backfill untuk tanggal proses."""
    import pandas as pd

    source_path = Path(
        os.environ.get(
            "BACKFILL_TRUTH_PATH", "/data/runtime/backfill_truth_log.jsonl"
        )
    )
    output_path = _work_dir(day) / "truth_log.jsonl"
    overlaps_backfill = start < BACKFILL_END and end > BACKFILL_START
    if overlaps_backfill and not source_path.is_file():
        raise FileNotFoundError(f"Truth log backfill tidak ditemukan: {source_path}.")

    with output_path.open("w", encoding="utf-8", newline="\n") as output:
        if source_path.is_file():
            with source_path.open(encoding="utf-8") as source:
                for line_number, line in enumerate(source, start=1):
                    if not line.strip():
                        continue
                    record = json.loads(line)
                    timestamp = pd.Timestamp(record["timestamp"])
                    if timestamp.tzinfo is None:
                        timestamp = timestamp.tz_localize("UTC")
                    else:
                        timestamp = timestamp.tz_convert("UTC")
                    if start <= timestamp.to_pydatetime() < end:
                        output.write(json.dumps(record, separators=(",", ":")) + "\n")
    return output_path


def _native_report(report: Any) -> list[dict[str, Any]]:
    """Mengubah nilai pandas menjadi tipe BSON dasar."""
    rows = []
    for record in report.to_dict("records"):
        rows.append(
            {
                "jenis": str(record["jenis"]),
                "disisipkan": int(record["disisipkan"]),
                "tertangkap": int(record["tertangkap"]),
                "benar": int(record["benar"]),
                "salah_tangkap": int(record["salah_tangkap"]),
                "terlewat": int(record["terlewat"]),
                "persen_tertangkap": float(record["persen_tertangkap"]),
            }
        )
    return rows


def _upsert_mongo(collection: Any, documents: list[dict[str, Any]]) -> None:
    """Meng-upsert batch dokumen dengan ID yang sudah ditentukan."""
    if documents:
        collection.bulk_write(
            [
                UpdateOne(
                    {"_id": document["_id"]},
                    {
                        "$set": {
                            key: value
                            for key, value in document.items()
                            if key != "_id"
                        }
                    },
                    upsert=True,
                )
                for document in documents
            ],
            ordered=False,
        )


def _write_dq_markdown(
    summary_rows: list[dict[str, Any]],
    daily_rows: list[dict[str, Any]],
    report_dates: list[str],
) -> None:
    """Memperbarui ringkasan agregat DQ yang dapat dibaca anggota kelompok."""
    from src.dags.report_helpers import render_dq_markdown

    path = Path(os.environ.get("AIRFLOW_DOCS_DIR", "/opt/airflow/docs"))
    path.mkdir(parents=True, exist_ok=True)
    report_path = path / "dq_report.md"
    temporary_path = path / "dq_report.md.tmp"
    temporary_path.write_text(
        render_dq_markdown(summary_rows, daily_rows, report_dates),
        encoding="utf-8",
    )
    temporary_path.replace(report_path)


def data_quality(**context: Any) -> str:
    """Menandai dan membersihkan pesan, lalu menyimpan DQ report."""
    import pandas as pd

    from src.dags.report_helpers import aggregate_dq_reports
    from src.etl.dq import clean, dq_report, flag_dirty, load_messages, to_dq_events

    start, end, day = _interval(context)
    raw_path = context["ti"].xcom_pull(task_ids="extract")
    messages = load_messages(raw_path)
    flagged = flag_dirty(messages)
    clean_messages, dropped = clean(flagged)
    truth_path = _daily_truth_file(start, end, day)
    report = dq_report(flagged, truth_path)
    report_rows = _native_report(report)

    mongo = _mongo_client()
    try:
        database = mongo["fleet"]
        dq_documents = []
        for event in to_dq_events(dropped):
            event_timestamp = event["timestamp"]
            if isinstance(event_timestamp, pd.Timestamp):
                event_timestamp = event_timestamp.to_pydatetime()
            document_id = (
                f"{day.isoformat()}:{event['device_id']}:{event['seq']}:{event['jenis']}"
            )
            dq_documents.append(
                {
                    "_id": document_id,
                    "dq_type": event["jenis"],
                    "device_id": event["device_id"],
                    "seq": int(event["seq"]),
                    "timestamp": event_timestamp,
                    "action": "dropped",
                    "layer": "batch",
                    "detail": event["detail"],
                }
            )
        _upsert_mongo(database["dq_events"], dq_documents)
        _upsert_mongo(
            database["dq_report"],
            [
                {
                    "_id": day.isoformat(),
                    "report_date": day.isoformat(),
                    "generated_at": datetime.now(timezone.utc),
                    "rows": report_rows,
                }
            ],
        )
        report_collection = database["dq_report"]
        daily_reports = list(
            report_collection.find(
                {
                    "report_date": {
                        "$gte": BACKFILL_START.date().isoformat(),
                        "$lt": BACKFILL_END.date().isoformat(),
                    }
                },
                {"_id": 0, "report_date": 1, "rows": 1},
            ).sort("report_date", 1)
        )
        summary_rows, daily_rows = aggregate_dq_reports(daily_reports)
        report_dates = [str(item["report_date"]) for item in daily_reports]
        _upsert_mongo(
            report_collection,
            [
                {
                    "_id": "summary:backfill",
                    "report_kind": "backfill_summary",
                    "period_start": BACKFILL_START.date().isoformat(),
                    "period_end_exclusive": BACKFILL_END.date().isoformat(),
                    "generated_at": datetime.now(timezone.utc),
                    "report_dates": report_dates,
                    "rows": summary_rows,
                    "daily_rows": daily_rows,
                }
            ],
        )
    finally:
        mongo.close()

    clean_path = _work_dir(day) / "clean_messages.pkl"
    clean_messages.to_pickle(clean_path)
    _write_dq_markdown(summary_rows, daily_rows, report_dates)
    LOGGER.info(
        "Data quality tanggal %s: %d bersih, %d dibuang",
        day,
        len(clean_messages),
        len(dropped),
    )
    return str(clean_path)


def _master_data(
    engine: Engine, day: date
) -> tuple[Any, dict[str, float]]:
    """Mengambil assignment dan ambang yang berlaku pada tanggal proses."""
    import pandas as pd

    from src.etl.events import DEFAULT_THRESHOLDS

    with engine.connect() as connection:
        assignments = pd.read_sql(
            text(
                """
                SELECT v.device_id, a.vehicle_id, a.driver_id, a.valid_from, a.valid_to
                FROM assignments AS a
                JOIN vehicles AS v ON v.vehicle_id = a.vehicle_id
                WHERE a.valid_from <= :run_date AND a.valid_to >= :run_date
                ORDER BY a.vehicle_id, a.valid_from
                """
            ),
            connection,
            params={"run_date": day},
        )
        threshold_rows = connection.execute(
            text("SELECT name, value FROM thresholds")
        ).mappings()
        threshold_values = {
            str(row["name"]): float(row["value"]) for row in threshold_rows
        }

    if assignments.empty:
        raise RuntimeError(f"Assignment master kosong untuk tanggal {day}.")
    required = set(DEFAULT_THRESHOLDS).difference({"trip_stop_min"})
    missing = required.difference(threshold_values)
    if missing:
        raise RuntimeError(
            "Threshold master tidak lengkap: " + ", ".join(sorted(missing)) + "."
        )
    thresholds = DEFAULT_THRESHOLDS.copy()
    thresholds.update(threshold_values)
    return assignments, thresholds


def transform(**context: Any) -> str:
    """Menghitung event, alert, trip, dan skor untuk satu tanggal."""
    import pandas as pd

    from src.etl.events import (
        DEFAULT_THRESHOLDS,
        build_trips,
        detect_driving_events,
        detect_fuel_drop,
    )
    from src.etl.score import driver_daily_score

    _, _, day = _interval(context)
    clean_path = context["ti"].xcom_pull(task_ids="data_quality")
    clean_messages = pd.read_pickle(clean_path)
    master_engine = _mysql_engine("fleet_master")
    try:
        assignments, thresholds = _master_data(master_engine, day)
    finally:
        master_engine.dispose()

    driving_events = detect_driving_events(clean_messages, thresholds)
    fuel_alerts = detect_fuel_drop(clean_messages, thresholds)
    trips = build_trips(clean_messages, thresholds)
    scores = driver_daily_score(
        driving_events, trips, assignments, thresholds
    )
    analysis = {
        "clean_messages": clean_messages,
        "driving_events": driving_events,
        "fuel_alerts": fuel_alerts,
        "trips": trips,
        "scores": scores,
        "assignments": assignments,
    }
    result_path = _work_dir(day) / "transformed.pkl"
    with result_path.open("wb") as output:
        pickle.dump(analysis, output, protocol=pickle.HIGHEST_PROTOCOL)
    LOGGER.info(
        "Transform tanggal %s: %d trip, %d event, %d alert, %d skor",
        day,
        len(trips),
        len(driving_events),
        len(fuel_alerts),
        len(scores),
    )
    return str(result_path)


def _load_dimensions(
    master_engine: Engine, warehouse_engine: Engine
) -> tuple[dict[str, int], dict[str, int], dict[str, int]]:
    """Memuat dimensi kendaraan dan pengemudi serta membaca surrogate key."""
    import pandas as pd

    with master_engine.connect() as connection:
        vehicles = pd.read_sql(
            text(
                "SELECT vehicle_id, device_id, tank_capacity_l "
                "FROM vehicles ORDER BY vehicle_id"
            ),
            connection,
        )
        drivers = pd.read_sql(
            text("SELECT driver_id, name FROM drivers ORDER BY driver_id"),
            connection,
        )
    if vehicles.empty or drivers.empty:
        raise RuntimeError("Master vehicles atau drivers kosong.")

    with warehouse_engine.begin() as connection:
        for vehicle in vehicles.to_dict("records"):
            connection.execute(
                text(
                    """
                    INSERT INTO dim_vehicle (vehicle_id, device_id, tank_capacity_l)
                    VALUES (:vehicle_id, :device_id, :tank_capacity_l)
                    ON DUPLICATE KEY UPDATE
                        device_id = VALUES(device_id),
                        tank_capacity_l = VALUES(tank_capacity_l)
                    """
                ),
                vehicle,
            )
        for driver in drivers.to_dict("records"):
            connection.execute(
                text(
                    """
                    INSERT INTO dim_driver (driver_id, name)
                    VALUES (:driver_id, :name)
                    ON DUPLICATE KEY UPDATE name = VALUES(name)
                    """
                ),
                driver,
            )
        vehicle_keys = {
            str(row["vehicle_id"]): int(row["vehicle_key"])
            for row in connection.execute(
                text("SELECT vehicle_key, vehicle_id FROM dim_vehicle")
            ).mappings()
        }
        driver_keys = {
            str(row["driver_id"]): int(row["driver_key"])
            for row in connection.execute(
                text("SELECT driver_key, driver_id FROM dim_driver")
            ).mappings()
        }
        event_type_keys = {
            str(row["event_type"]): int(row["event_type_key"])
            for row in connection.execute(
                text("SELECT event_type_key, event_type FROM dim_event_type")
            ).mappings()
        }
        required_event_types = {
            "HARSH_BRAKING",
            "HARSH_ACCEL",
            "OVERSPEED",
            "FUEL_DROP",
        }
        missing_event_types = required_event_types.difference(event_type_keys)
        if missing_event_types:
            raise RuntimeError(
                "Dimensi event belum lengkap: "
                + ", ".join(sorted(missing_event_types))
                + "."
            )

    return vehicle_keys, driver_keys, event_type_keys


FACT_INSERTS = {
    "fact_trip": """
        INSERT INTO fact_trip (
            trip_id, vehicle_key, driver_key, time_key, start_time, end_time,
            distance_km, fuel_used_l, km_per_l, avg_speed_kmh, max_speed_kmh
        ) VALUES (
            :trip_id, :vehicle_key, :driver_key, :time_key, :start_time, :end_time,
            :distance_km, :fuel_used_l, :km_per_l, :avg_speed_kmh, :max_speed_kmh
        )
    """,
    "fact_driver_daily": """
        INSERT INTO fact_driver_daily (
            `date`, driver_key, vehicle_key, distance_km, harsh_braking_count,
            harsh_accel_count, overspeed_count, driver_score
        ) VALUES (
            :date, :driver_key, :vehicle_key, :distance_km, :harsh_braking_count,
            :harsh_accel_count, :overspeed_count, :driver_score
        )
    """,
    "fact_driving_event": """
        INSERT INTO fact_driving_event (
            vehicle_key, driver_key, time_key, event_time, event_type_key, `value`, lat, lon
        ) VALUES (
            :vehicle_key, :driver_key, :time_key, :event_time, :event_type_key, :value, :lat, :lon
        )
    """,
    "fact_alert": """
        INSERT INTO fact_alert (
            vehicle_key, driver_key, time_key, alert_time, event_type_key, severity,
            fuel_drop_l, fuel_drop_pct
        ) VALUES (
            :vehicle_key, :driver_key, :time_key, :alert_time, :event_type_key, :severity,
            :fuel_drop_l, :fuel_drop_pct
        )
    """,
}


def load(**context: Any) -> None:
    """Memuat dimensi dan mengganti fakta tanggal ini dalam satu transaksi."""
    from collections import Counter

    import pandas as pd

    from src.dags.etl_helpers import FACT_TABLES, map_fact_rows
    from src.dags.report_helpers import render_signature_markdown

    _, _, day = _interval(context)
    transformed_path = context["ti"].xcom_pull(task_ids="transform")
    with Path(transformed_path).open("rb") as source:
        analysis = pickle.load(source)

    master_engine = _mysql_engine("fleet_master")
    warehouse_engine = _mysql_engine("fleet_dw")
    try:
        assignments, _ = _master_data(master_engine, day)
        vehicle_keys, driver_keys, event_type_keys = _load_dimensions(
            master_engine, warehouse_engine
        )
        with warehouse_engine.connect() as connection:
            time_keys = {
                int(row["time_key"])
                for row in connection.execute(
                    text("SELECT time_key FROM dim_time WHERE `date` = :run_date"),
                    {"run_date": day},
                ).mappings()
            }
        expected_time_keys = {
            int(f"{day:%Y%m%d}{hour:02d}") for hour in range(24)
        }
        if not expected_time_keys.issubset(time_keys):
            raise RuntimeError(f"dim_time tidak lengkap untuk tanggal {day}.")

        fact_rows = map_fact_rows(
            day,
            analysis["clean_messages"],
            analysis["driving_events"],
            analysis["fuel_alerts"],
            analysis["trips"],
            analysis["scores"],
            assignments,
            vehicle_keys,
            driver_keys,
            event_type_keys,
        )
        if set(fact_rows) != set(FACT_TABLES):
            raise RuntimeError("Hasil pemetaan tidak mencakup semua tabel fakta.")

        day_start = datetime.combine(day, datetime.min.time())
        day_end = day_start + timedelta(days=1)
        with warehouse_engine.begin() as connection:
            connection.execute(
                text("DELETE FROM fact_trip WHERE start_time >= :start AND start_time < :end"),
                {"start": day_start, "end": day_end},
            )
            connection.execute(
                text("DELETE FROM fact_driver_daily WHERE `date` = :run_date"),
                {"run_date": day},
            )
            connection.execute(
                text(
                    "DELETE FROM fact_driving_event "
                    "WHERE event_time >= :start AND event_time < :end"
                ),
                {"start": day_start, "end": day_end},
            )
            connection.execute(
                text(
                    "DELETE FROM fact_alert "
                    "WHERE alert_time >= :start AND alert_time < :end"
                ),
                {"start": day_start, "end": day_end},
            )
            for table, rows in fact_rows.items():
                if rows:
                    connection.execute(text(FACT_INSERTS[table]), rows)

        if day == BACKFILL_END.date() - timedelta(days=1):
            truth_path = Path(
                os.environ.get(
                    "BACKFILL_TRUTH_PATH", "/data/runtime/backfill_truth_log.jsonl"
                )
            ).with_name("backfill_events_truth.jsonl")
            if not truth_path.is_file():
                raise FileNotFoundError(
                    f"Event truth backfill tidak ditemukan: {truth_path}."
                )

            truth_counts: Counter[str] = Counter()
            with truth_path.open(encoding="utf-8") as source:
                for line in source:
                    if not line.strip():
                        continue
                    event = json.loads(line)
                    event_time = pd.Timestamp(event["timestamp"])
                    if event_time.tzinfo is None:
                        event_time = event_time.tz_localize("UTC")
                    else:
                        event_time = event_time.tz_convert("UTC")
                    if BACKFILL_START <= event_time.to_pydatetime() < BACKFILL_END:
                        truth_counts[str(event["event_type"])] += 1

            period_start = datetime.combine(
                BACKFILL_START.date(), datetime.min.time()
            )
            period_end = datetime.combine(BACKFILL_END.date(), datetime.min.time())
            params = {"period_start": period_start, "period_end": period_end}
            with warehouse_engine.connect() as connection:
                alert_counts = connection.execute(
                    text(
                        """
                        SELECT event_type, COUNT(*) AS event_count
                        FROM fact_alert AS fact
                        JOIN dim_event_type AS event
                            ON event.event_type_key = fact.event_type_key
                        WHERE fact.alert_time >= :period_start
                          AND fact.alert_time < :period_end
                        GROUP BY event_type
                        """
                    ),
                    params,
                ).mappings().all()
                driving_counts = connection.execute(
                    text(
                        """
                        SELECT event_type, COUNT(*) AS event_count
                        FROM fact_driving_event AS fact
                        JOIN dim_event_type AS event
                            ON event.event_type_key = fact.event_type_key
                        WHERE fact.event_time >= :period_start
                          AND fact.event_time < :period_end
                        GROUP BY event_type
                        """
                    ),
                    params,
                ).mappings().all()
                score_rows = connection.execute(
                    text(
                        """
                        SELECT driver.driver_id, driver.name,
                               AVG(fact.driver_score) AS avg_score,
                               COUNT(DISTINCT fact.`date`) AS days
                        FROM fact_driver_daily AS fact
                        JOIN dim_driver AS driver
                            ON driver.driver_key = fact.driver_key
                        WHERE fact.`date` >= :period_start
                          AND fact.`date` < :period_end
                        GROUP BY driver.driver_id, driver.name
                        ORDER BY avg_score, driver.driver_id
                        """
                    ),
                    params,
                ).mappings().all()
                truck_rows = connection.execute(
                    text(
                        """
                        SELECT vehicle.vehicle_id,
                               COUNT(*) AS trip_count,
                               SUM(fact.distance_km) AS distance_km,
                               SUM(fact.fuel_used_l) AS fuel_used_l,
                               CASE
                                   WHEN SUM(fact.fuel_used_l) > 0
                                   THEN SUM(fact.distance_km) / SUM(fact.fuel_used_l)
                                   ELSE NULL
                               END AS km_per_l
                        FROM fact_trip AS fact
                        JOIN dim_vehicle AS vehicle
                            ON vehicle.vehicle_key = fact.vehicle_key
                        WHERE fact.start_time >= :period_start
                          AND fact.start_time < :period_end
                        GROUP BY vehicle.vehicle_id
                        ORDER BY vehicle.vehicle_id
                        """
                    ),
                    params,
                ).mappings().all()

            fact_counts: Counter[str] = Counter()
            fact_counts.update(
                {str(row["event_type"]): int(row["event_count"]) for row in alert_counts}
            )
            fact_counts.update(
                {str(row["event_type"]): int(row["event_count"]) for row in driving_counts}
            )
            event_counts = {
                event_type: {
                    "truth": int(truth_counts[event_type]),
                    "fact": int(fact_counts[event_type]),
                }
                for event_type in (
                    "FUEL_DROP",
                    "HARSH_BRAKING",
                    "HARSH_ACCEL",
                    "OVERSPEED",
                )
            }
            signature = render_signature_markdown(
                event_counts,
                list(score_rows),
                list(truck_rows),
                (
                    f"{BACKFILL_START.date().isoformat()} s.d. "
                    f"{(BACKFILL_END - timedelta(days=1)).date().isoformat()}"
                ),
            )
            docs_path = Path(os.environ.get("AIRFLOW_DOCS_DIR", "/opt/airflow/docs"))
            docs_path.mkdir(parents=True, exist_ok=True)
            report_path = docs_path / "signature_hasil.md"
            temporary_path = docs_path / "signature_hasil.md.tmp"
            temporary_path.write_text(signature, encoding="utf-8")
            temporary_path.replace(report_path)
    finally:
        master_engine.dispose()
        warehouse_engine.dispose()

    LOGGER.info(
        "Load tanggal %s: %s",
        day,
        {table: len(rows) for table, rows in fact_rows.items()},
    )


with DAG(
    dag_id="fleet_etl",
    description="ETL harian telematika ke warehouse fleet_dw",
    start_date=pendulum.datetime(2026, 11, 28, tz="UTC"),
    schedule="0 0 * * *",
    catchup=True,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "fleet",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["fleet", "etl", "data-quality"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )
    data_quality_task = PythonOperator(
        task_id="data_quality",
        python_callable=data_quality,
    )
    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )
    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    extract_task >> data_quality_task >> transform_task >> load_task

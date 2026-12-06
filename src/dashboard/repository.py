"""Akses MongoDB dan MySQL untuk endpoint dashboard."""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import pymysql
from pymongo import MongoClient
from pymongo.database import Database

from src.dashboard.logic import (
    average_latest_window,
    build_positions,
    count_alerts_by_type,
    merge_alerts,
    parse_utc_timestamp,
    rank_driver_scores,
    summarize_dq_documents,
)


class DashboardRepository:
    """Membaca snapshot telematika dan fakta warehouse."""

    def __init__(self) -> None:
        self._mongo_client: MongoClient | None = None
        self._index_ready = False
        self._cache_time = 0.0
        self._cache: dict[str, Any] | None = None

    def _database(self) -> Database:
        if self._mongo_client is None:
            self._mongo_client = MongoClient(
                os.environ.get("MONGO_URI", "mongodb://mongodb:27017"),
                serverSelectionTimeoutMS=5000,
            )
        return self._mongo_client["fleet"]

    def _mysql_rows(
        self, database: str, query: str, params: tuple[Any, ...] = ()
    ) -> list[dict[str, Any]]:
        password = os.environ.get("MYSQL_ROOT_PASSWORD")
        if not password:
            raise RuntimeError("MYSQL_ROOT_PASSWORD belum diatur.")
        connection = pymysql.connect(
            host=os.environ.get("MYSQL_HOST", "mysql"),
            port=int(os.environ.get("MYSQL_PORT", "3306")),
            user=os.environ.get("MYSQL_USER", "root"),
            password=password,
            database=database,
            connect_timeout=5,
            cursorclass=pymysql.cursors.DictCursor,
        )
        try:
            with connection.cursor() as cursor:
                cursor.execute(query, params)
                return list(cursor.fetchall())
        finally:
            connection.close()

    @staticmethod
    def _mysql_datetime(value: datetime) -> datetime:
        return value.astimezone(timezone.utc).replace(tzinfo=None)

    @staticmethod
    def _timestamp_text(value: datetime) -> str:
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    def _latest_warehouse_timestamp(self) -> datetime | None:
        rows = self._mysql_rows(
            "fleet_dw",
            """
            SELECT MAX(latest_time) AS latest_timestamp
            FROM (
                SELECT MAX(end_time) AS latest_time FROM fact_trip
                UNION ALL
                SELECT MAX(CAST(`date` AS DATETIME)) FROM fact_driver_daily
                UNION ALL
                SELECT MAX(event_time) FROM fact_driving_event
                UNION ALL
                SELECT MAX(alert_time) FROM fact_alert
            ) AS fact_times
            """,
        )
        return parse_utc_timestamp(rows[0]["latest_timestamp"]) if rows else None

    def _snapshot(self) -> dict[str, Any]:
        if self._cache is not None and time.monotonic() - self._cache_time < 3:
            return self._cache

        database = self._database()
        raw_collection = database["raw_messages"]
        if not self._index_ready:
            raw_collection.create_index(
                [("device_id", 1), ("timestamp", -1), ("_id", -1)],
                name="idx_dashboard_device_timestamp",
            )
            self._index_ready = True
        raw_messages = list(
            raw_collection.aggregate(
                [
                    {"$sort": {"device_id": 1, "timestamp": -1, "_id": -1}},
                    {
                        "$group": {
                            "_id": "$device_id",
                            "message": {"$first": "$$ROOT"},
                        }
                    },
                    {"$replaceRoot": {"newRoot": "$message"}},
                    {"$sort": {"device_id": 1}},
                ]
            )
        )
        raw_times = [
            timestamp
            for timestamp in (
                parse_utc_timestamp(message.get("timestamp"))
                for message in raw_messages
            )
            if timestamp is not None
        ]
        aggregate_collection = database["agg_window"]
        latest_window = aggregate_collection.find_one(
            {"window_minutes": 1},
            sort=[("window_end", -1), ("_id", -1)],
        )
        aggregate_rows = []
        if latest_window is not None:
            aggregate_rows = list(
                aggregate_collection.find(
                    {
                        "window_minutes": 1,
                        "window_end": latest_window["window_end"],
                    },
                    {
                        "_id": 0,
                        "window_minutes": 1,
                        "window_end": 1,
                        "avg_speed_kmh": 1,
                    },
                )
            )
        candidate_times = list(raw_times)
        if latest_window is not None:
            window_timestamp = parse_utc_timestamp(latest_window["window_end"])
            if window_timestamp is not None:
                candidate_times.append(window_timestamp)
        warehouse_timestamp = self._latest_warehouse_timestamp()
        if warehouse_timestamp is not None:
            candidate_times.append(warehouse_timestamp)
        latest_data_timestamp = max(candidate_times, default=None)
        raw_window = []
        if latest_data_timestamp is not None:
            cutoff = latest_data_timestamp - timedelta(minutes=1)
            raw_window = list(
                raw_collection.find(
                    {
                        "timestamp": {
                            "$gte": self._timestamp_text(cutoff),
                            "$lte": self._timestamp_text(latest_data_timestamp),
                        }
                    },
                    {"_id": 0, "timestamp": 1, "data": 1, "speed_kmh": 1},
                )
            )
        self._cache = {
            "raw_messages": raw_messages,
            "raw_window": raw_window,
            "aggregate_rows": aggregate_rows,
            "latest_data_timestamp": latest_data_timestamp,
        }
        self._cache_time = time.monotonic()
        return self._cache

    def _master_vehicle_ids(self) -> dict[str, str]:
        rows = self._mysql_rows(
            "fleet_master", "SELECT device_id, vehicle_id FROM vehicles"
        )
        return {str(row["device_id"]): str(row["vehicle_id"]) for row in rows}

    def _warehouse_alerts(
        self,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        query = """
            SELECT event_type, severity, device_id, vehicle_id, alert_time AS timestamp
            FROM (
                SELECT event.event_type, fact.severity, vehicle.device_id,
                       vehicle.vehicle_id, fact.alert_time
                FROM fact_alert AS fact
                JOIN dim_event_type AS event
                    ON event.event_type_key = fact.event_type_key
                JOIN dim_vehicle AS vehicle
                    ON vehicle.vehicle_key = fact.vehicle_key
                UNION ALL
                SELECT event.event_type, event.severity, vehicle.device_id,
                       vehicle.vehicle_id, fact.event_time AS alert_time
                FROM fact_driving_event AS fact
                JOIN dim_event_type AS event
                    ON event.event_type_key = fact.event_type_key
                JOIN dim_vehicle AS vehicle
                    ON vehicle.vehicle_key = fact.vehicle_key
            ) AS all_alerts
        """
        conditions = []
        params: list[Any] = []
        if start is not None:
            conditions.append("alert_time >= %s")
            params.append(self._mysql_datetime(start))
        if end is not None:
            conditions.append("alert_time <= %s")
            params.append(self._mysql_datetime(end))
        if conditions:
            query += " WHERE " + " AND ".join(conditions)
        query += " ORDER BY alert_time DESC"
        if limit is not None:
            query += " LIMIT %s"
            params.append(limit)
        return self._mysql_rows("fleet_dw", query, tuple(params))

    def _mongo_alerts(
        self,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        query: dict[str, Any] = {}
        timestamp_filter = {}
        if start is not None:
            timestamp_filter["$gte"] = self._timestamp_text(start)
        if end is not None:
            timestamp_filter["$lte"] = self._timestamp_text(end)
        if timestamp_filter:
            query["timestamp"] = timestamp_filter
        cursor = self._database()["alerts"].find(query).sort(
            [("timestamp", -1), ("_id", -1)]
        )
        if limit is not None:
            cursor = cursor.limit(limit)
        return list(cursor)

    def _alerts(
        self,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        return merge_alerts(
            self._mongo_alerts(start, end, limit),
            self._warehouse_alerts(start, end, limit),
        )

    def positions(self) -> dict[str, Any]:
        snapshot = self._snapshot()
        latest = snapshot["latest_data_timestamp"]
        alerts = (
            self._alerts(latest - timedelta(minutes=15), latest)
            if latest is not None
            else []
        )
        return {
            "latest_data_timestamp": (
                self._timestamp_text(latest) if latest is not None else None
            ),
            "positions": build_positions(
                snapshot["raw_messages"],
                alerts,
                latest,
                self._master_vehicle_ids(),
            ),
        }

    def kpi(self) -> dict[str, Any]:
        snapshot = self._snapshot()
        latest = snapshot["latest_data_timestamp"]
        positions = build_positions(snapshot["raw_messages"], [], latest)
        alerts = (
            self._alerts(latest - timedelta(hours=1), latest)
            if latest is not None
            else []
        )
        return {
            "latest_data_timestamp": (
                self._timestamp_text(latest) if latest is not None else None
            ),
            "active_trucks": sum(
                position["speed_kmh"] > 2.0 for position in positions
            ),
            "avg_speed_kmh": average_latest_window(
                snapshot["aggregate_rows"],
                snapshot["raw_window"],
                latest,
            ),
            "alerts_last_hour": count_alerts_by_type(alerts, latest),
        }

    def alerts(self) -> dict[str, Any]:
        latest = self._snapshot()["latest_data_timestamp"]
        alerts = self._alerts(end=latest, limit=100) if latest is not None else []
        return {
            "latest_data_timestamp": (
                self._timestamp_text(latest) if latest is not None else None
            ),
            "alerts": alerts[:10],
        }

    def scores(self) -> dict[str, Any]:
        rows = self._mysql_rows(
            "fleet_dw",
            """
            SELECT fact.`date` AS date, driver.driver_id, driver.name,
                   fact.driver_score
            FROM fact_driver_daily AS fact
            JOIN dim_driver AS driver ON driver.driver_key = fact.driver_key
            WHERE fact.`date` = (
                SELECT MAX(`date`) FROM fact_driver_daily
            )
            ORDER BY fact.driver_score, driver.driver_id
            """,
        )
        return rank_driver_scores(rows)

    def dq(self) -> dict[str, Any]:
        collection = self._database()["dq_report"]
        summary = collection.find_one(
            {"report_kind": "backfill_summary"},
            sort=[("generated_at", -1)],
        )
        documents = (
            [summary]
            if summary is not None
            else list(
                collection.find(
                    {"report_date": {"$exists": True}},
                    {"_id": 0, "report_date": 1, "rows": 1},
                ).sort("report_date", 1)
            )
        )
        return {"rows": summarize_dq_documents(documents)}

"""Membaca telematika Kafka dan menulis agregat serta alert ke MongoDB."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from pymongo import MongoClient, UpdateOne
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from stream_logic import (
    build_fuel_drop_alert,
    classify_driving_alerts,
    deduplicate_fuel_drop_alerts,
    make_alert_id,
    thresholds_from_env,
    timestamp_text,
    window_document_id,
)


MESSAGE_SCHEMA = T.StructType(
    [
        T.StructField("device_id", T.StringType(), True),
        T.StructField("device_type", T.StringType(), True),
        T.StructField("vehicle_id", T.StringType(), True),
        T.StructField("timestamp", T.StringType(), True),
        T.StructField("seq", T.LongType(), True),
        T.StructField(
            "data",
            T.StructType(
                [
                    T.StructField("lat", T.DoubleType(), True),
                    T.StructField("lon", T.DoubleType(), True),
                    T.StructField("speed_kmh", T.DoubleType(), True),
                    T.StructField("fuel_l", T.DoubleType(), True),
                    T.StructField("fuel_pct", T.DoubleType(), True),
                    T.StructField("engine_temp_c", T.DoubleType(), True),
                    T.StructField("rpm", T.IntegerType(), True),
                    T.StructField("accel_ms2", T.DoubleType(), True),
                    T.StructField("status", T.StringType(), True),
                ]
            ),
            True,
        ),
    ]
)

LOGGER = logging.getLogger(__name__)


def _spark_duration(minutes: float) -> str:
    """Membentuk durasi Spark SQL dalam satuan menit."""
    return f"{minutes:g} minutes"


def _clean_stream(spark: SparkSession, thresholds: Mapping[str, float]) -> DataFrame:
    """Membaca, meratakan, dan membersihkan pesan Kafka secara ringan."""
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", os.environ.get("KAFKA_TOPIC", "telematics.raw"))
        .option("startingOffsets", os.environ.get("KAFKA_STARTING_OFFSETS", "latest"))
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = kafka.select(
        F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("message")
    )
    flattened = parsed.select(
        F.col("message.device_id").alias("device_id"),
        F.col("message.device_type").alias("device_type"),
        F.col("message.vehicle_id").alias("vehicle_id"),
        F.to_timestamp(F.col("message.timestamp")).alias("event_time"),
        F.col("message.seq").alias("seq"),
        F.col("message.data.lat").alias("lat"),
        F.col("message.data.lon").alias("lon"),
        F.col("message.data.speed_kmh").alias("speed_kmh"),
        F.col("message.data.fuel_l").alias("fuel_l"),
        F.col("message.data.engine_temp_c").alias("engine_temp_c"),
        F.col("message.data.accel_ms2").alias("accel_ms2"),
    )
    valid = flattened.filter(
        F.col("device_id").isNotNull()
        & F.col("vehicle_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("seq").isNotNull()
        & F.col("lat").isNotNull()
        & F.col("lon").isNotNull()
        & ~((F.col("lat") == 0.0) & (F.col("lon") == 0.0))
    )
    # GPS_JUMP ditangani oleh dq.py pada ETL batch, bukan di streaming.
    return (
        valid.withWatermark(
            "event_time", _spark_duration(thresholds["late_watermark_min"])
        )
        .dropDuplicates(["device_id", "seq"])
    )


def _upsert_documents(collection: Any, documents: list[dict[str, Any]]) -> None:
    """Menulis dokumen ke MongoDB dengan operasi upsert massal."""
    if not documents:
        return
    operations = []
    for document in documents:
        document_id = document["_id"]
        fields = {key: value for key, value in document.items() if key != "_id"}
        operations.append(
            UpdateOne({"_id": document_id}, {"$set": fields}, upsert=True)
        )
    collection.bulk_write(operations, ordered=False)


def _aggregate_stream(
    stream: DataFrame,
    window_minutes: int,
    thresholds: Mapping[str, float],
) -> DataFrame:
    """Menghitung metrik kendaraan dalam window tumbling."""
    grouped = stream.groupBy(
        F.window("event_time", f"{window_minutes} minutes").alias("time_window"),
        "device_id",
    ).agg(
        F.first("vehicle_id", ignorenulls=True).alias("vehicle_id"),
        F.count(F.lit(1)).alias("msg_count"),
        F.avg("speed_kmh").alias("avg_speed_kmh"),
        F.max("speed_kmh").alias("max_speed_kmh"),
        F.avg("engine_temp_c").alias("avg_engine_temp_c"),
        F.min("fuel_l").alias("min_fuel_l"),
        F.min_by("fuel_l", "event_time").alias("first_fuel_l"),
        F.max_by("fuel_l", "event_time").alias("last_fuel_l"),
        F.sum(
            F.when(F.col("accel_ms2") < thresholds["harsh_braking_ms2"], 1).otherwise(0)
        ).alias("harsh_braking_count"),
        F.sum(
            F.when(F.col("accel_ms2") > thresholds["harsh_accel_ms2"], 1).otherwise(0)
        ).alias("harsh_accel_count"),
        F.sum(
            F.when(F.col("speed_kmh") > thresholds["overspeed_kmh"], 1).otherwise(0)
        ).alias("overspeed_count"),
    )
    return grouped.select(
        "device_id",
        "vehicle_id",
        F.col("time_window.start").alias("window_start"),
        F.col("time_window.end").alias("window_end"),
        F.lit(window_minutes).alias("window_minutes"),
        "msg_count",
        "avg_speed_kmh",
        "max_speed_kmh",
        "avg_engine_temp_c",
        "min_fuel_l",
        "first_fuel_l",
        "last_fuel_l",
        (
            F.col("avg_speed_kmh") > thresholds["stopped_speed_kmh"]
        ).alias("moving"),
        "harsh_braking_count",
        "harsh_accel_count",
        "overspeed_count",
    )


def _write_aggregate_batch(
    batch_df: DataFrame, batch_id: int, collection: Any
) -> None:
    """Mengubah satu microbatch agregat menjadi dokumen upsert."""
    documents: list[dict[str, Any]] = []
    for row in batch_df.toLocalIterator():
        record = row.asDict(recursive=True)
        record["_id"] = window_document_id(
            record["device_id"], record["window_minutes"], record["window_start"]
        )
        record["window_start"] = timestamp_text(record["window_start"])
        record["window_end"] = timestamp_text(record["window_end"])
        documents.append(record)
    _upsert_documents(collection, documents)
    if documents:
        LOGGER.info("Upsert %d dokumen agregat (batch %d)", len(documents), batch_id)


def _write_driving_alert_batch(
    batch_df: DataFrame,
    batch_id: int,
    collection: Any,
    thresholds: Mapping[str, float],
) -> None:
    """Menentukan dan meng-upsert alert mengemudi per pesan."""
    documents: list[dict[str, Any]] = []
    for row in batch_df.toLocalIterator():
        message = {
            "device_id": row.device_id,
            "vehicle_id": row.vehicle_id,
            "seq": row.seq,
            "timestamp": row.event_time,
            "data": {
                "accel_ms2": row.accel_ms2,
                "speed_kmh": row.speed_kmh,
            },
        }
        documents.extend(classify_driving_alerts(message, thresholds))
    _upsert_documents(collection, documents)
    if documents:
        LOGGER.info("Upsert %d alert mengemudi (batch %d)", len(documents), batch_id)


def _fuel_drop_stream(
    stream: DataFrame, thresholds: Mapping[str, float]
) -> DataFrame:
    """Mendeteksi penurunan BBM pada window lima menit dengan slide satu menit."""
    duration = _spark_duration(thresholds["fuel_window_min"])
    grouped = stream.groupBy(
        F.window("event_time", duration, _spark_duration(1)).alias("time_window"),
        "device_id",
    ).agg(
        F.first("vehicle_id", ignorenulls=True).alias("vehicle_id"),
        F.min_by("fuel_l", "event_time").alias("fuel_start_l"),
        F.max_by("fuel_l", "event_time").alias("fuel_end_l"),
        F.max("speed_kmh").alias("max_speed_kmh"),
    )
    with_drop = grouped.withColumn(
        "drop_pct",
        (F.col("fuel_start_l") - F.col("fuel_end_l"))
        / F.col("fuel_start_l")
        * F.lit(100.0),
    )
    return with_drop.filter(
        (F.col("fuel_start_l") > 0)
        & (F.col("drop_pct") > thresholds["fuel_drop_pct"])
        & (F.col("max_speed_kmh") < thresholds["stopped_speed_kmh"])
    ).select(
        "device_id",
        "vehicle_id",
        F.col("time_window.start").alias("window_start"),
        F.col("time_window.end").alias("window_end"),
        "fuel_start_l",
        "fuel_end_l",
        "drop_pct",
    )


def _write_fuel_alert_batch(
    batch_df: DataFrame, batch_id: int, collection: Any
) -> None:
    """Mengubah window fuel drop menjadi alert critical."""
    documents: list[dict[str, Any]] = []
    for row in batch_df.toLocalIterator():
        documents.append(
            build_fuel_drop_alert(
                {
                    "device_id": row.device_id,
                    "vehicle_id": row.vehicle_id,
                    "window_start": row.window_start,
                    "window_end": row.window_end,
                    "fuel_awal": row.fuel_start_l,
                    "fuel_akhir": row.fuel_end_l,
                    "persen_turun": row.drop_pct,
                }
            )
        )
    documents = deduplicate_fuel_drop_alerts(documents)
    _upsert_documents(collection, documents)
    if documents:
        LOGGER.info("Upsert %d alert fuel drop (batch %d)", len(documents), batch_id)


def main() -> None:
    """Menjalankan query streaming Kafka ke koleksi MongoDB."""
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    thresholds = thresholds_from_env(os.environ)
    mongo_client = MongoClient(
        os.environ.get("MONGO_URI", "mongodb://mongodb:27017"),
        serverSelectionTimeoutMS=5000,
    )
    mongo_client.admin.command("ping")
    database = mongo_client["fleet"]
    aggregate_collection = database["agg_window"]
    alert_collection = database["alerts"]
    spark = (
        SparkSession.builder.appName("fleet-telematics-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    stream = _clean_stream(spark, thresholds)
    checkpoint_root = os.environ.get(
        "SPARK_CHECKPOINT_ROOT", "/checkpoints/fleet-stream"
    )
    trigger_interval = os.environ.get("SPARK_TRIGGER_INTERVAL", "10 seconds")

    queries = []
    try:
        for window_minutes in (1, 15):
            aggregate_query = (
                _aggregate_stream(stream, window_minutes, thresholds)
                .writeStream.outputMode("update")
                .option(
                    "checkpointLocation",
                    f"{checkpoint_root}/agg-{window_minutes}m",
                )
                .trigger(processingTime=trigger_interval)
                .foreachBatch(
                    lambda batch_df, batch_id, collection=aggregate_collection: (
                        _write_aggregate_batch(batch_df, batch_id, collection)
                    )
                )
                .start()
            )
            queries.append(aggregate_query)

        alert_query = (
            stream.writeStream.outputMode("append")
            .option("checkpointLocation", f"{checkpoint_root}/alerts-driving")
            .trigger(processingTime=trigger_interval)
            .foreachBatch(
                lambda batch_df, batch_id: _write_driving_alert_batch(
                    batch_df, batch_id, alert_collection, thresholds
                )
            )
            .start()
        )
        queries.append(alert_query)

        fuel_query = (
            _fuel_drop_stream(stream, thresholds)
            .writeStream.outputMode("append")
            .option(
                "checkpointLocation",
                f"{checkpoint_root}/alerts-fuel-sliding-v1",
            )
            .trigger(processingTime=trigger_interval)
            .foreachBatch(
                lambda batch_df, batch_id: _write_fuel_alert_batch(
                    batch_df, batch_id, alert_collection
                )
            )
            .start()
        )
        queries.append(fuel_query)

        Path("/tmp/spark-streaming-ready").touch()
        LOGGER.info("Spark Structured Streaming aktif; menjalankan %d query", len(queries))
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()
        mongo_client.close()


if __name__ == "__main__":
    main()

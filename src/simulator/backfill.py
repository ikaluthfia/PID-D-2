"""Membuat dan memuat telemetri historis tujuh hari ke MongoDB."""

from __future__ import annotations

import heapq
import logging
import os
import random
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from src.simulator.generate_sample import (
    DIRTY_TYPES,
    EVENT_TYPES,
    TRUCK_COUNT,
    apply_dirty_type,
    choose_driving_event,
    choose_dirty_targets,
    choose_event_targets,
    create_message,
    driving_event_truth,
    fuel_drop_settings,
    fuel_drop_truth,
    inject_event,
    load_config,
    load_routes,
    make_trucks,
    rounded_count,
    timestamp_text,
    write_jsonl,
)


BACKFILL_START = datetime(2026, 11, 28, tzinfo=timezone.utc)
BACKFILL_END = datetime(2026, 12, 5, tzinfo=timezone.utc)
STEP_SECONDS = 60
BATCH_SIZE = 1000
LATE_DELAY_MIN_SECONDS = 181
LATE_DELAY_MAX_SECONDS = 240
DRIVING_EVENT_PERCENT = 100 * (40 + 30 + 40) / 20_000
REFUEL_OFFSETS_MIN = (180, 540, 900, 1260)
REFUEL_DURATION_MIN = 20

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class BackfillRecord:
    """Satu pesan saat kedatangan, beserta truth sisipannya."""

    message: dict[str, Any]
    dirty_type: str | None = None
    dirty_detail: str | None = None
    event_truth: dict[str, Any] | None = None


def _utc_datetime(value: datetime) -> datetime:
    """Memastikan waktu backfill memiliki zona waktu UTC."""
    if value.tzinfo is None:
        raise ValueError("Waktu backfill harus memiliki zona waktu.")
    return value.astimezone(timezone.utc)


def _planned_status_steps(
    steps: int, rng: random.Random
) -> tuple[set[int], set[int]]:
    """Menjadwalkan istirahat harian dan pengisian BBM untuk tiap truk."""
    stopped_steps: set[int] = set()
    refuel_steps: set[int] = set()
    minutes_per_day = 24 * 60

    for day_start in range(0, steps, minutes_per_day):
        day_end = min(day_start + minutes_per_day, steps)
        if day_end - day_start < 40:
            continue
        for truck_index in range(TRUCK_COUNT):
            stop_start = rng.randint(day_start + 5, day_end - 30)
            stop_duration = rng.randint(15, 25)
            stopped_steps.update(
                (minute * TRUCK_COUNT + truck_index)
                for minute in range(stop_start, min(stop_start + stop_duration, day_end))
            )

            for offset in REFUEL_OFFSETS_MIN:
                refuel_start = day_start + offset + rng.randint(-30, 30)
                refuel_end = min(refuel_start + REFUEL_DURATION_MIN, day_end)
                refuel_steps.update(
                    (minute * TRUCK_COUNT + truck_index)
                    for minute in range(refuel_start, refuel_end)
                )

    return stopped_steps, refuel_steps


def generate_backfill_records(
    start: datetime,
    end: datetime,
    config: dict[str, Any],
    routes: list[dict[str, Any]],
    seed: int,
) -> Iterator[BackfillRecord]:
    """Menghasilkan pesan historis deterministik dalam urutan kedatangan."""
    start = _utc_datetime(start)
    end = _utc_datetime(end)
    duration_seconds = int((end - start).total_seconds())
    if duration_seconds <= 0 or duration_seconds % STEP_SECONDS:
        raise ValueError("Rentang backfill harus positif dan kelipatan satu menit.")

    steps = duration_seconds // STEP_SECONDS
    total = steps * TRUCK_COUNT
    rng = random.Random(seed)
    trucks = make_trucks(routes, rng)
    stopped_steps, refuel_steps = _planned_status_steps(steps, rng)
    fuel_settings = fuel_drop_settings(config)
    fuel_drop_events = int(
        steps * fuel_settings["sample_events_per_3h"] / (3 * 60) + 0.5
    )
    event_targets, fuel_windows = choose_event_targets(
        total,
        rng,
        include_fuel_drop=True,
        step_seconds=STEP_SECONDS,
        start_time=start,
        fuel_drop_events=fuel_drop_events,
        min_drop_pct=fuel_settings["min_drop_pct"],
        max_drop_pct=fuel_settings["max_drop_pct"],
        duration_seconds=int(fuel_settings["duration_min"] * 60),
    )

    unavailable_for_driving_events = (
        set(fuel_windows) | stopped_steps | refuel_steps
    )
    harsh_count = rounded_count(total, DRIVING_EVENT_PERCENT)
    available = [
        index
        for index in range(total)
        if index not in unavailable_for_driving_events
    ]
    if harsh_count > len(available):
        raise ValueError("Tidak cukup pesan untuk menyisipkan event berkendara.")
    harsh_targets = {
        index: choose_driving_event(rng)
        for index in rng.sample(available, harsh_count)
    }

    reserved = set(fuel_windows) | set(event_targets) | set(harsh_targets)
    excluded_late_targets: set[int] = set()
    for index in range(total):
        timestamp = start + timedelta(
            seconds=(index // TRUCK_COUNT) * STEP_SECONDS
        )
        later_timestamp = timestamp + timedelta(seconds=LATE_DELAY_MAX_SECONDS)
        if later_timestamp >= end or later_timestamp.date() != timestamp.date():
            excluded_late_targets.add(index)
    dirty_targets = choose_dirty_targets(
        total,
        config["dirty_percentages"],
        rng,
        reserved,
        excluded_late_targets=excluded_late_targets,
        late_spacing_steps=3,
    )

    sequences = [0] * TRUCK_COUNT
    late_queue: list[tuple[datetime, int, BackfillRecord]] = []
    late_order = 0

    for step in range(steps):
        timestamp = start + timedelta(seconds=step * STEP_SECONDS)
        for truck_index, truck in enumerate(trucks):
            index = step * TRUCK_COUNT + truck_index
            sequences[truck_index] += 1
            fuel_drop = fuel_windows.get(index)
            force_status = (
                "REFUEL"
                if index in refuel_steps
                else "STOPPED"
                if index in stopped_steps
                else "DRIVING"
            )
            message = create_message(
                truck,
                sequences[truck_index],
                timestamp,
                STEP_SECONDS,
                rng,
                fuel_drop,
                force_status=force_status,
            )

            event_type = event_targets.get(index) or harsh_targets.get(index)
            event_truth = None
            if event_type == "FUEL_DROP":
                fuel_drop["end_seq"] = message["seq"]
                event_truth = fuel_drop_truth(fuel_drop, timestamp)
            elif event_type in EVENT_TYPES:
                inject_event(message, event_type, rng)
                event_truth = driving_event_truth(message, event_type)
                event_truth["event_type"] = event_truth.pop("jenis")
            if event_truth is not None:
                event_truth["detail"] = message["data"].copy()

            dirty_type = dirty_targets.get(index)
            dirty_detail = None
            if dirty_type in ("GPS_JUMP", "NULL_COORD"):
                message = apply_dirty_type(message, dirty_type)
                dirty_detail = (
                    "Koordinat digeser agar kecepatan implisit melebihi 200 km/jam."
                    if dirty_type == "GPS_JUMP"
                    else "Koordinat latitude dibuat null."
                )
            elif dirty_type == "LATE_MESSAGE":
                delay_seconds = rng.randint(
                    LATE_DELAY_MIN_SECONDS, LATE_DELAY_MAX_SECONDS
                )
                dirty_detail = f"Pesan ditunda {delay_seconds} detik."
            elif dirty_type == "DUPLICATE":
                dirty_detail = "Pesan yang sama dimasukkan dua kali."

            record = BackfillRecord(
                message=message,
                dirty_type=dirty_type,
                dirty_detail=dirty_detail,
                event_truth=event_truth,
            )
            if dirty_type == "LATE_MESSAGE":
                late_order += 1
                heapq.heappush(
                    late_queue,
                    (
                        timestamp + timedelta(seconds=delay_seconds),
                        late_order,
                        record,
                    ),
                )
                continue

            yield record
            if dirty_type == "DUPLICATE":
                yield BackfillRecord(message=message)

        next_timestamp = timestamp + timedelta(seconds=STEP_SECONDS)
        while late_queue and late_queue[0][0] <= next_timestamp:
            _, _, late_record = heapq.heappop(late_queue)
            yield late_record

    while late_queue:
        _, _, late_record = heapq.heappop(late_queue)
        yield late_record


def run_backfill(
    collection: Any,
    runtime_dir: str | Path,
    config: dict[str, Any],
    routes: list[dict[str, Any]],
    seed: int,
    start: datetime = BACKFILL_START,
    end: datetime = BACKFILL_END,
) -> dict[str, Any]:
    """Mengganti hanya dokumen backfill dan menulis dua truth log."""
    runtime_path = Path(runtime_dir)
    runtime_path.mkdir(parents=True, exist_ok=True)
    dirty_counts: Counter[str] = Counter()
    event_counts: Counter[str] = Counter()
    batch: list[dict[str, Any]] = []
    inserted_count = 0
    base_count = int((end - start).total_seconds() // STEP_SECONDS) * 20

    collection.delete_many({"source": "backfill"})
    dirty_path = runtime_path / "backfill_truth_log.jsonl"
    events_path = runtime_path / "backfill_events_truth.jsonl"

    with (
        dirty_path.open("w", encoding="utf-8", newline="\n") as dirty_file,
        events_path.open("w", encoding="utf-8", newline="\n") as events_file,
    ):
        for record in generate_backfill_records(start, end, config, routes, seed):
            message = record.message
            if record.dirty_type:
                dirty_counts[record.dirty_type] += 1
                write_jsonl(
                    dirty_file,
                    {
                        "device_id": message["device_id"],
                        "seq": message["seq"],
                        "timestamp": message["timestamp"],
                        "dirty_type": record.dirty_type,
                        "detail": record.dirty_detail,
                    },
                )
            if record.event_truth:
                event_counts[record.event_truth["event_type"]] += 1
                write_jsonl(events_file, record.event_truth)

            batch.append(
                {
                    **message,
                    "source": "backfill",
                    "ingested_at": datetime.now(timezone.utc),
                }
            )
            if len(batch) >= BATCH_SIZE:
                collection.insert_many(batch, ordered=True)
                inserted_count += len(batch)
                batch.clear()

        if batch:
            collection.insert_many(batch, ordered=True)
            inserted_count += len(batch)

    result = {
        "base_message_count": base_count,
        "inserted_document_count": inserted_count,
        "dirty_counts": {kind: dirty_counts[kind] for kind in DIRTY_TYPES},
        "event_counts": {
            kind: event_counts[kind] for kind in (*EVENT_TYPES, "FUEL_DROP")
        },
        "dirty_truth_path": str(dirty_path),
        "events_truth_path": str(events_path),
    }
    LOGGER.info(
        "Backfill selesai: %d pesan dasar, %d dokumen Mongo, %d event",
        base_count,
        inserted_count,
        sum(event_counts.values()),
    )
    return result


def main() -> None:
    """Memuat rentang historis ke MongoDB."""
    from pymongo import MongoClient

    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    config = load_config()
    routes = load_routes()
    seed = int(os.environ.get("BACKFILL_SEED", config.get("seed", 42)))
    client = MongoClient(
        os.environ.get("MONGO_URI", "mongodb://mongodb:27017"),
        serverSelectionTimeoutMS=5000,
    )
    try:
        client.admin.command("ping")
        result = run_backfill(
            client["fleet"]["raw_messages"],
            "/data",
            config,
            routes,
            seed,
        )
        print(f"Pesan dasar: {result['base_message_count']}")
        print(f"Dokumen backfill dimuat: {result['inserted_document_count']}")
        print(f"Data kotor: {result['dirty_counts']}")
        print(f"Event: {result['event_counts']}")
    finally:
        client.close()


if __name__ == "__main__":
    main()

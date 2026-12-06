# KONTRAK TEKNIS: Proyek Akhir PID
**Topik 4B: Fleet Telematics (Truk Logistik)**

Dokumen ini adalah kesepakatan bersama agar tiga anggota bisa bekerja paralel tanpa saling menunggu.
Semua nama, format, dan definisi di bawah dipakai persis seperti tertulis. Bagian bertanda *(usulan)* boleh diubah **sebelum** disetujui; setelah disetujui, perubahan wajib dicatat di bagian "Riwayat perubahan" dan dikabarkan ke grup.

## 1. Aturan umum
- Waktu selalu **UTC**, format ISO 8601: `2026-11-20T09:15:02Z`.
- Nama field dan tabel: `snake_case`.
- Satuan: kecepatan `km/jam`, bahan bakar `liter`, suhu `°C`, percepatan `m/s²`, jarak `km`.
- Password dan kredensial hanya di file `.env` (tidak di-commit). Repo menyertakan `.env.example`.

## 2. Armada simulasi
- 20 truk: `device_id` = `TRK-001` sampai `TRK-020`.
- `vehicle_id` = plat nomor, contoh `B 9001 KX` (satu plat unik per truk).
- Tangki 200-400 L (nilai per truk disimpan di MySQL).
- Minimal 3 rute antarkota, titik koordinat di `src/simulator/routes.json`.
- Laju: sekitar 1 pesan per detik per truk.

## 3. Skema pesan (sama untuk MQTT dan Kafka)
```json
{
  "device_id": "TRK-001",
  "device_type": "telematics",
  "vehicle_id": "B 9001 KX",
  "timestamp": "2026-11-20T09:15:02Z",
  "seq": 41,
  "data": {
    "lat": -6.9147,
    "lon": 107.6098,
    "speed_kmh": 54.2,
    "fuel_l": 212.5,
    "fuel_pct": 70.8,
    "engine_temp_c": 91.0,
    "rpm": 1950,
    "accel_ms2": 0.21
  }
}
```

| Field | Tipe | Keterangan |
|---|---|---|
| `device_id`, `vehicle_id` | string | wajib |
| `device_type` | string | selalu `telematics` |
| `timestamp` | string | wajib, ISO 8601 UTC |
| `seq` | int | nomor urut per `device_id`, mulai 1 (tambahan 4 Des, untuk mengenali pesan terlambat dan duplikat) |
| `data.lat`, `data.lon` | float | boleh `null` atau `0.0` (data kotor) |
| `data.speed_kmh`, `fuel_l`, `fuel_pct`, `engine_temp_c`, `accel_ms2` | float | |
| `data.rpm` | int | |

**Jalur pesan**
- MQTT topik: `fleet/truck/{device_id}/telemetry`
- Bridge subscribe `fleet/truck/+/telemetry`, lalu publish ke Kafka topik **`telematics.raw`** (key = `device_id`, isi pesan tidak diubah).

## 4. Alamat layanan (nama service di Docker Compose)
| Layanan | Alamat | Catatan |
|---|---|---|
| MQTT | `mosquitto:1883` | |
| Kafka | `kafka:9092` | |
| MongoDB | `mongodb:27017` | database `fleet` |
| MySQL | `mysql:3306` | database `fleet_master` (master data) dan `fleet_dw` (warehouse) *(usulan: satu server MySQL)* |

## 5. MongoDB (database `fleet`)
| Koleksi | Ditulis oleh | Isi |
|---|---|---|
| `raw_messages` | Kafka → MongoDB, backfill | Pesan apa adanya + `ingested_at` |
| `agg_window` | Spark | `window_start`, `window_end`, `window_minutes` (1 atau 15), `vehicle_id`, `avg_speed_kmh`, `max_speed_kmh`, `min_fuel_l`, `msg_count`, `moving` (true bila `avg_speed_kmh` > `stopped_speed_kmh`) |
| `alerts` | Spark | lihat bentuk di bawah |
| `dq_events` | Spark dan ETL | satu dokumen per pesan kotor yang tertangkap |

**Bentuk dokumen `alerts`**
```json
{
  "alert_type": "HARSH_BRAKING",
  "severity": "warning",
  "vehicle_id": "B 9001 KX",
  "device_id": "TRK-001",
  "timestamp": "2026-11-20T09:15:02Z",
  "details": { "accel_ms2": -4.1, "speed_kmh": 62.0 }
}
```
- `alert_type` yang sah: `HARSH_BRAKING`, `HARSH_ACCEL`, `OVERSPEED`, `FUEL_DROP`.
- `severity`: `warning` untuk tiga jenis pertama, `critical` untuk `FUEL_DROP`.
- `details` untuk `FUEL_DROP`: `fuel_start_l`, `fuel_end_l`, `drop_pct`.

**Bentuk dokumen `dq_events`**: `dq_type` (`GPS_JUMP`, `NULL_COORD`, `DUPLICATE`, `LATE_MESSAGE`), `device_id`, `timestamp`, `action` (`dropped` atau `corrected`), `layer` (`stream` atau `batch`).

## 6. MySQL master data (`fleet_master`)
| Tabel | Kolom |
|---|---|
| `vehicles` | `vehicle_id` (PK), `device_id`, `tank_capacity_l` |
| `drivers` | `driver_id` (PK), `name` |
| `assignments` | `assignment_id`, `vehicle_id`, `driver_id`, `valid_from`, `valid_to` |
| `thresholds` | `name` (PK), `value`, `unit` |

**Isi `thresholds`** *(usulan)*

| name | value | unit |
|---|---|---|
| `harsh_braking_ms2` | -3.5 | m/s² |
| `harsh_accel_ms2` | 3.0 | m/s² |
| `overspeed_kmh` | 90 | km/jam |
| `fuel_drop_pct` | 10 | % |
| `fuel_window_min` | 5 | menit |
| `stopped_speed_kmh` | 2 | km/jam |
| `gps_jump_max_kmh` | 200 | km/jam |
| `late_watermark_min` | 2 | menit |
| `penalty_harsh_braking` | 5 | poin per event |
| `penalty_harsh_accel` | 3 | poin per event |
| `penalty_overspeed` | 2 | poin per event |

## 7. Data warehouse (`fleet_dw`, star schema)
**Dimensi**
| Tabel | Kolom |
|---|---|
| `dim_vehicle` | `vehicle_key`, `vehicle_id`, `device_id`, `tank_capacity_l` |
| `dim_driver` | `driver_key`, `driver_id`, `name` |
| `dim_time` | `time_key` (format `YYYYMMDDHH`), `date`, `hour`, `day_of_week`, `is_weekend` |
| `dim_event_type` | `event_type_key`, `event_type`, `severity` |

**Fakta**
| Tabel | Kolom |
|---|---|
| `fact_trip` | `trip_id`, `vehicle_key`, `driver_key`, `time_key` (jam mulai), `start_time`, `end_time`, `distance_km`, `fuel_used_l`, `km_per_l`, `avg_speed_kmh`, `max_speed_kmh` |
| `fact_driver_daily` | `date`, `driver_key`, `vehicle_key`, `distance_km`, `harsh_braking_count`, `harsh_accel_count`, `overspeed_count`, `driver_score` |
| `fact_driving_event` | `event_id`, `vehicle_key`, `driver_key`, `time_key`, `event_time`, `event_type_key`, `value`, `lat`, `lon` |
| `fact_alert` | `alert_id`, `vehicle_key`, `driver_key`, `time_key`, `alert_time`, `event_type_key`, `severity`, `fuel_drop_l`, `fuel_drop_pct` |

Pemetaan dari `alerts`: `HARSH_BRAKING`, `HARSH_ACCEL`, `OVERSPEED` → `fact_driving_event`; `FUEL_DROP` → `fact_alert`.
Pengemudi diambil dari `assignments` berdasarkan `vehicle_id` dan tanggal kejadian.

## 8. Definisi bersama
| Istilah | Definisi |
|---|---|
| Berhenti | `speed_kmh` < `stopped_speed_kmh` |
| Dugaan pencurian BBM | Dalam window `fuel_window_min` menit, `fuel_l` turun lebih dari `fuel_drop_pct` % dan truk berstatus berhenti sepanjang window. Kenaikan `fuel_l` (isi BBM) bukan alert. |
| GPS jump | Kecepatan implisit antara dua titik berurutan (Haversine ÷ selisih waktu) lebih dari `gps_jump_max_kmh`. Pesan dibuang dan dicatat di `dq_events`. |
| Koordinat kotor | `lat` atau `lon` bernilai `null`, atau keduanya `0.0`. Dibuang dan dicatat. |
| Duplikat | Pasangan (`device_id`, `seq`) atau (`device_id`, `timestamp`) sama. Hanya yang pertama dipakai. |
| Pesan terlambat | Lebih tua dari `late_watermark_min` menit dari pesan terbaru truk yang sama. Dibuang dan dicatat. |
| Perjalanan (trip) | Dari truk mulai bergerak sampai berhenti terus-menerus minimal 15 menit. |
| Jarak | Jumlah jarak Haversine antar titik valid berurutan. |
| BBM terpakai | Jumlah penurunan `fuel_l` saat bergerak (pengisian tidak dihitung). |
| km/L | `distance_km` ÷ `fuel_used_l` |
| Skor pengemudi harian | `max(0, 100 − (Σ penalti × jumlah event) ÷ (jarak_km ÷ 100))`. Bila jarak < 1 km, skor 100. |

## 9. Data kotor dari simulator
Persentase diatur di `src/simulator/config.yaml` *(usulan nilai awal)*:

| Jenis | Default |
|---|---|
| `GPS_JUMP` | 0,5 % |
| `NULL_COORD` | 0,5 % |
| `DUPLICATE` | 1 % |
| `LATE_MESSAGE` | 1 % |

Setiap kali berjalan, simulator menulis `src/simulator/output/injection_summary.json` (jumlah tiap jenis yang disisipkan). File ini dipakai untuk laporan "disisipkan vs tertangkap".

## 10. Data historis (backfill)
- 7 hari, dibuat oleh `src/simulator/backfill.py`, masuk ke `raw_messages`.
- Resolusi *(usulan)*: 1 pesan per menit per truk (sekitar 200 ribu pesan), bukan 1 per detik, agar ringan di laptop. Alasan ditulis di laporan.
- Backfill memuat pengemudi dan event yang cukup beragam supaya "pengemudi terbaik/terburuk 7 hari" punya perbedaan nyata.

## 11. Struktur repositori dan penanggung jawab
```
src/simulator/    orang 3   (routes.json, config.yaml, generate_sample.py, backfill.py)
src/bridge/       orang 1   (MQTT -> Kafka)
src/spark/        orang 1   (Structured Streaming)
src/dags/         orang 2   (DAG Airflow, ETL Pandas + data quality)
src/etl/          orang 2   (dq.py, events.py, score.py, tes pytest)
src/sql/          orang 2   (skema fleet_master dan fleet_dw)
src/dashboard/    orang 3   (Grafana/Flask, peta + KPI)
data/sample/      data contoh dan truth log
docker-compose.yml  orang 3
KONTRAK.md, README.md, laporan.md, refleksi/
```

| Orang | Nama | Cakupan |
|---|---|---|
| 1 | _Ika Luthfiamuda Aryanti_ | Streaming: bridge, Kafka, Spark |
| 2 | _Siti Nur Azzahra Sabilla_ | Storage dan batch: MongoDB, MySQL, star schema, Airflow, ETL, data quality |
| 3 | _Raden Amardyena Muhammad_ | Simulator, backfill, Docker Compose, dashboard, README, video demo |

**Aturan kerja**
- Setiap orang bekerja di foldernya sendiri dan commit dengan **akun GitHub sendiri** (riwayat commit dinilai per anggota).
- Commit kecil dan sering; pesan commit jelas. Cabang `main` hanya berisi kode yang bisa dijalankan.
- Sinkron singkat di grup tiap hari: selesai apa kemarin, mengerjakan apa hari ini, ada yang mentok atau tidak.

## 12. Titik uji bersama
1. **Satu truk dari ujung ke ujung** (simulator → MQTT → Kafka → Spark → MongoDB → warehouse → dashboard), walau sederhana. Target 28 November.
2. **Uji end-to-end 20 truk** dengan data kotor. Target 30 November-1 Desember.
3. **Uji dari nol** (`docker compose up` di mesin bersih). Target 2-3 Desember.

## 13. Persetujuan
- [ ] Anggota 1: _Ika Luthfiamuda Aryanti_245150301111026
- [ ] Anggota 2: _Raden Amardyena Muhammad_245150307111013
- [ ] Anggota 3: _Siti Nur Azzahra Sabilla_245150307111037

Tanggal disepakati: _5 November 2026_

## 14. Riwayat perubahan
| Tanggal | Perubahan | Disetujui oleh |
|---|---|---|
| 26 Nov 2026 | Versi awal | |
| 4 Des 2026 | Tambah field `seq` pada pesan; kode dipindah ke `src/` sesuai README dosen | |

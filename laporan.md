<div align="center">

<!-- Opsional: taruh logo di docs/logo-filkom.png dan docs/logo-ub.png lalu hapus tanda komentar pada dua baris di bawah -->
<!-- <img src="docs/logo-filkom.png" height="60"> -->

# Proyek Akhir

## Pengolahan dan Integrasi Data

### Topik 4B: Fleet Telematics (Truk Logistik)

Pipeline IoT end-to-end: MQTT, Kafka, Spark Structured Streaming, MongoDB, Airflow, dan Data Warehouse

<!-- <img src="docs/logo-ub.png" height="200"> -->

**Kelompok 2**

**Dosen Pengampu:**
Achmad Basuki, S.T., M.MG., Ph.D.

**Disusun Oleh:**

| Nama | NIM |
|---|---|
| Ika Luthfiamuda Aryanti | 245150301111026 |
| Raden Amardyena Muhammad | 245150307111013 |
| Siti Nur Azzahra Sabilla | 245150307111037 |

**PROGRAM STUDI TEKNIK KOMPUTER**
**FAKULTAS ILMU KOMPUTER**
**UNIVERSITAS BRAWIJAYA**
**MALANG**

**2026**

</div>

<div style="page-break-after: always;"></div>

# Laporan Proyek Akhir PID, Topik 4B

Repositori: https://github.com/ikaluthfia/pid-fleet-telematics

## Daftar Isi

1. Pendahuluan
2. Arsitektur
3. Skema Pesan
4. Penyimpanan Data
5. Star Schema Data Warehouse
6. Ringkasan Data Quality (disisipkan vs. tertangkap)
7. Hasil Tantangan Signature
8. Tiga Temuan Berbasis Data
9. Kendala dan Keterbatasan
10. Cara Menjalankan
11. Pembagian Kontribusi
12. Pernyataan Penggunaan AI

---

## 1. Pendahuluan

Proyek ini membangun pipeline data dari simulator sensor sampai dashboard untuk armada truk logistik (Topik 4 *Fleet Telematics*, Varian B). Armada terdiri dari 20 truk (`TRK-001` sampai `TRK-020`) yang masing-masing mengirim data telemetri sekitar satu pesan per detik (kira-kira 20 pesan per detik untuk seluruh armada). Seluruh sistem berjalan lokal dengan Docker Compose.

Tantangan signature Varian B yang diimplementasikan:

- deteksi pengereman kasar (*harsh braking*), akselerasi kasar (*harsh acceleration*), dan *overspeed*;
- skor pengemudi harian;
- alert penurunan BBM (*fuel drop*) saat truk berhenti.

Seluruh nama field, tabel, dan koleksi mengikuti kontrak teknis kelompok di `KONTRAK.md`.

## 2. Arsitektur

```mermaid
flowchart LR
    SIM[Simulator Python<br/>20 truk, 1 pesan/detik] -->|MQTT<br/>fleet/truck/id/telemetry| MQ[(Mosquitto)]
    MQ --> BR[Bridge MQTT ke Kafka]
    BR --> KF[(Kafka<br/>topik telematics.raw)]
    KF --> SP[Spark Structured Streaming<br/>window 1 dan 15 menit, alert]
    KF --> MW[Penulis MongoDB]
    MW --> MR[(MongoDB<br/>raw_messages)]
    SP --> MA[(MongoDB<br/>agg_window, alerts)]
    BF[Backfill 7 hari] --> MR
    MM[(MySQL fleet_master<br/>vehicles, drivers,<br/>assignments, thresholds)] --> AF
    MR --> AF[Airflow DAG fleet_etl<br/>extract, data_quality,<br/>transform, load]
    AF --> DQ[(MongoDB dq_events,<br/>dq_report)]
    AF --> DW[(MySQL fleet_dw<br/>star schema)]
    DW --> DB[Dashboard Flask]
    MA --> DB
    MR --> DB
```

Dua jalur data:

- **Jalur streaming (real-time):** Simulator, MQTT, Bridge, Kafka, Spark. Spark menghitung agregat window dan alert, lalu menyimpannya ke MongoDB. Secara terpisah, penulis MongoDB menyimpan semua pesan mentah dari Kafka.
- **Jalur batch (analitik):** DAG Airflow membaca data mentah dari MongoDB per tanggal, membersihkannya (data quality), menghitung event, trip, dan skor pengemudi dengan Pandas, lalu memuat hasilnya ke data warehouse star schema di MySQL.

Layanan dan teknologi (semua kontainer Docker Compose):

| Layanan | Teknologi | Port host | Fungsi |
|---|---|---|---|
| mosquitto | Eclipse Mosquitto 2 | 1883 | broker MQTT |
| kafka (+ kafka-init) | Apache Kafka 4.1.1 (KRaft, satu broker) | 29092 | topik `telematics.raw` (3 partisi) |
| simulator | Python 3.11 | - | pembangkit data 20 truk |
| bridge | Python (paho-mqtt, kafka-python) | - | MQTT ke Kafka |
| mongo-writer | Python (pymongo) | - | Kafka ke `fleet.raw_messages` |
| spark-streaming | Apache Spark 3.5.6 (PySpark) | - | agregat window dan alert |
| mongodb | MongoDB 7 | 27018 | data mentah, agregat, alert, DQ |
| mysql | MySQL 8 | tidak dipetakan | `fleet_master` dan `fleet_dw` |
| airflow | Apache Airflow 2.10.5 (Python 3.11) | 8081 | orkestrasi ETL |
| dashboard | Python 3.11 + Flask 3 + Leaflet | 8050 | tampilan peta dan KPI |

Catatan: port MongoDB di host adalah 27018 (bukan 27017) dan Airflow di 8081 (bukan 8080), karena port bawaan sering bentrok dengan program lain di laptop. Port dapat diubah lewat `.env`.

## 3. Skema Pesan

Topik MQTT: `fleet/truck/{device_id}/telemetry`. Topik Kafka: `telematics.raw`. Waktu selalu UTC (ISO 8601).

```json
{
  "device_id": "TRK-001",
  "device_type": "telematics",
  "vehicle_id": "B 9001 KX",
  "timestamp": "2026-11-26T00:00:00Z",
  "seq": 1,
  "data": {
    "lat": -6.8043,
    "lon": 109.108277,
    "speed_kmh": 58.27,
    "fuel_l": 121.09,
    "fuel_pct": 53.11,
    "engine_temp_c": 99.9,
    "rpm": 2149,
    "accel_ms2": -1.33,
    "status": "DRIVING"
  }
}
```

| Field | Keterangan |
|---|---|
| `device_id` | `TRK-001` sampai `TRK-020` |
| `vehicle_id` | plat nomor, dihubungkan ke master data `vehicles` |
| `timestamp` | waktu pengukuran (UTC) |
| `seq` | nomor urut pesan per truk, dipakai untuk mendeteksi duplikat dan pesan terlambat |
| `data.lat`, `data.lon` | koordinat GPS |
| `data.speed_kmh` | kecepatan |
| `data.fuel_l`, `data.fuel_pct` | volume dan persentase BBM |
| `data.engine_temp_c`, `data.rpm` | suhu mesin dan putaran mesin |
| `data.accel_ms2` | percepatan; negatif berarti pengereman |
| `data.status` | `DRIVING`, `STOPPED`, atau `REFUEL` (ditambahkan saat implementasi) |

Saat disimpan ke MongoDB, penulis menambahkan field `ingested_at` (waktu masuk), dan data backfill diberi `source: "backfill"`.
Verifikasi langsung pada MongoDB menghitung **203.616 dokumen**
`source="backfill"`. Jumlah tersebut terdiri dari 201.600 pesan dasar
(7 hari x 1.440 menit x 20 truk) ditambah 2.016 duplikasi sebagai dokumen
tambahan pada backfill.

## 4. Penyimpanan Data

**MongoDB (database `fleet`):**

| Koleksi | Isi |
|---|---|
| `raw_messages` | pesan mentah apa adanya (real-time dan backfill) |
| `agg_window` | agregat Spark per truk, window 1 menit dan 15 menit (`window_minutes`) |
| `alerts` | alert dari Spark (HARSH_BRAKING, HARSH_ACCEL, OVERSPEED: *warning*; FUEL_DROP: *critical*) |
| `dq_events` | pesan yang dibuang oleh data quality beserta alasannya |
| `dq_report` | ringkasan disisipkan vs. tertangkap per tanggal |

**MySQL `fleet_master` (master data):** `vehicles` (20 truk), `drivers` (20 pengemudi), `assignments` (pemetaan truk ke pengemudi per tanggal, termasuk pertukaran), `thresholds` (11 baris: ambang event dan penalti skor).

Ambang yang dipakai (disimpan di tabel `thresholds`, tidak di-*hardcode* di logika):

| Parameter | Nilai |
|---|---|
| harsh braking | `accel_ms2` < -3,5 |
| harsh acceleration | `accel_ms2` > 3,0 |
| overspeed | `speed_kmh` > 90 |
| fuel drop | turun > 10% dalam window 5 menit saat berhenti (kecepatan < 2 km/jam) |
| penalti skor | rem 5, akselerasi 3, overspeed 2 |
| GPS jump | kecepatan implisit > 200 km/jam |
| watermark pesan terlambat | 2 menit |

## 5. Star Schema Data Warehouse

Database `fleet_dw` memakai star schema (MySQL). Skrip DDL ada di `src/sql/03_dw_schema.sql`, dan dimensi diisi oleh `src/sql/04_dw_seed_dims.sql`. Rincian kolom ada di `docs/SKEMA.md`.

| Tabel | Jenis | Granularitas |
|---|---|---|
| `dim_vehicle` | dimensi | satu baris per truk |
| `dim_driver` | dimensi | satu baris per pengemudi |
| `dim_time` | dimensi | satu baris per jam (kunci `YYYYMMDDHH`), 20 Nov sampai 10 Des 2026 (504 baris) |
| `dim_event_type` | dimensi | satu baris per jenis event (HARSH_BRAKING, HARSH_ACCEL, OVERSPEED, FUEL_DROP) |
| `fact_trip` | fakta | satu baris per trip (jarak, BBM terpakai, km/L) |
| `fact_driver_daily` | fakta | satu baris per pengemudi per hari (jarak, jumlah event, skor) |
| `fact_driving_event` | fakta | satu baris per event berkendara kasar |
| `fact_alert` | fakta | satu baris per alert (FUEL_DROP) |

```text
dim_vehicle ──┬── fact_trip ────── dim_driver
              │       │
              │       └── dim_time
              │
              ├── fact_driver_daily ── dim_driver
              │
              ├── fact_driving_event ──┬── dim_driver
              │                        ├── dim_time
              │                        └── dim_event_type
              │
              └── fact_alert ─────────┬── dim_driver
                                       ├── dim_time
                                       └── dim_event_type

dim_time juga dipakai untuk jam mulai trip dan waktu event.
```

Isi setelah ETL backfill 7 hari (28 Nov sampai 4 Des 2026) dan satu run terjadwal 5 Des:

| Tabel fakta | Jumlah baris |
|---|---|
| `fact_trip` | 675 |
| `fact_driver_daily` | 160 (8 hari x 20 pengemudi) |
| `fact_driving_event` | 1.540 |
| `fact_alert` | 55 |

Pemuatan fakta bersifat idempoten (baris pada tanggal yang sama dihapus lalu dimasukkan lagi dalam satu transaksi), sehingga DAG aman dijalankan ulang.

## 6. Ringkasan Data Quality (disisipkan vs. tertangkap)

Simulator menyisipkan empat jenis data kotor dan menulis **truth log** (daftar pesan kotor yang sengaja disisipkan). DAG kemudian menjalankan data quality dan membandingkan hasilnya dengan truth log. Laporan lengkap per tanggal ada di `docs/dq_report.md`.

Definisi dan penanganan:

| Jenis | Definisi | Tindakan |
|---|---|---|
| GPS_JUMP | kecepatan implisit (jarak Haversine dibagi selisih waktu) dari titik **valid terakhir** > 200 km/jam | dibuang, dicatat di `dq_events` |
| NULL_COORD | `lat` atau `lon` null, atau keduanya 0,0 | dibuang, dicatat |
| DUPLICATE | pasangan (`device_id`, `seq`) sudah pernah muncul | yang pertama disimpan, sisanya dibuang |
| LATE_MESSAGE | `seq` lebih kecil dari maksimum yang sudah diterima; dibuang bila timestamp-nya lebih dari 120 detik lebih tua dari pesan terbaru truk itu | dibuang, dicatat |

Hasil agregat 7 hari (28 Nov sampai 4 Des 2026):

| Jenis | Disisipkan | Tertangkap | Benar | Salah tangkap | Terlewat | % tertangkap |
|---|---:|---:|---:|---:|---:|---:|
| GPS_JUMP | 1.008 | 1.033 | 1.006 | 27 | 2 | 99,80% |
| NULL_COORD | 1.008 | 1.008 | 1.008 | 0 | 0 | 100,00% |
| DUPLICATE | 2.016 | 2.016 | 2.016 | 0 | 0 | 100,00% |
| LATE_MESSAGE | 2.016 | 2.016 | 2.016 | 0 | 0 | 100,00% |

Catatan: "% tertangkap" dihitung dari jumlah deteksi benar dibagi jumlah yang disisipkan. Pada LATE_MESSAGE, jumlah per tanggal yang disisipkan dan tertangkap adalah 298, 281, 312, 270, 304, 279, dan 272, semuanya 100%.

Pada GPS_JUMP terdapat 27 salah tangkap (sekitar 2,6% dari seluruh deteksi) dan 2 terlewat.

**Analisis tiga contoh salah tangkap GPS_JUMP pada 3 Desember 2026:** pada
`TRK-019`, urutan kedatangan yang dibandingkan dengan titik sebelumnya menghasilkan
deteksi pada `seq` 7202, 7203, dan 7204 meskipun ketiga pesan tidak tercatat sebagai
GPS_JUMP di truth log. Contoh `seq` 7202 memiliki posisi target
`(-6,220314; 106,862903)` pada `00:01:00Z`, sedangkan titik sebelumnya pada
`00:00:00Z` berada di `(-6,226978; 107,472917)`. Contoh `seq` 7203 dan 7204
berpindah pada posisi yang serupa dalam urutan satu menit. Selisih longitude
yang besar tersebut membuat detektor GPS menghitung kecepatan implisit melebihi
ambang 200 km/jam. Penyebabnya bukan pesan terlambat yang disisipkan, melainkan
perubahan posisi normal pada jalur rute yang dipandang sebagai lonjakan
karena titik yang dibandingkan berjarak sangat jauh. Karena generator rute dan
detektor Haversine memakai titik berurutan, 27 baris normal dapat memenuhi
ambang angka meskipun tidak ada injeksi GPS_JUMP pada truth log.

## 7. Hasil Tantangan Signature

**Event berkendara kasar** (dari `fact_driving_event`, dibandingkan dengan truth simulator):

| Event | Truth | Terdeteksi | Selisih |
|---|---:|---:|---:|
| HARSH_BRAKING | 348 | 348 | 0 |
| HARSH_ACCEL | 401 | 401 | 0 |
| OVERSPEED | 360 | 360 | 0 |
| FUEL_DROP | 56 | 55 | -1 |

**Alert FUEL_DROP:** ambang penurunan > 10% dalam window 5 menit dan truk berhenti sepanjang window. Kenaikan BBM (isi ulang) tidak dianggap alert. Pada backfill 7 hari, 55 dari 56 kejadian terdeteksi (sekitar 98%).

**Skor pengemudi harian** = max(0, 100 - (5 x n_rem + 3 x n_akselerasi + 2 x n_overspeed) / (jarak_km / 100)); jarak kurang dari 1 km menghasilkan skor 100.

| Peringkat (rata-rata 7 hari) | Pengemudi | Skor |
|---|---|---:|
| Terendah | DRV-020 | 96,83 |
| 2 terendah | DRV-019 | 97,12 |
| 3 terendah | DRV-016 | 97,18 |
| Tertinggi | DRV-001 | 98,15 |
| 2 tertinggi | DRV-003 | 97,99 |
| 3 tertinggi | DRV-013 | 97,92 |

Skor harian terendah pada rentang delapan hari yang tersedia di fakta: DRV-009
(Indra Kurniawan) pada 5 Des 2026, 72,05. Nilai ini berbeda dari rata-rata
backfill 7 hari karena dihitung pada tanggal terbaru yang hanya berisi run
real-time atau interval tidak penuh.

**Trip dan efisiensi BBM:** trip dimulai saat truk bergerak dan berakhir setelah berhenti terus-menerus minimal 15 menit; km/L = jarak / BBM terpakai saat bergerak. Terbentuk 675 trip dalam periode 28 Nov sampai 4 Des 2026.

Ringkasan km/L pada 20 truk: nilai minimum 3,31 dan maksimum 3,33 pada
`docs/signature_hasil.md`. Tiga truk dengan nilai terendah yang tercatat adalah
B 9007 KX (3,31), B 9015 KX (3,31), dan B 9002 KX (3,31). Tiga truk dengan
nilai tertinggi yang tercatat adalah B 9001 KX (3,33), B 9003 KX (3,33), dan
B 9005 KX (3,33). Banyak truk berada pada nilai yang sama, sehingga perbedaan
efisiensi antar truk dalam periode backfill relatif kecil.

**Jalur streaming:** Spark juga menghasilkan alert HARSH_BRAKING, HARSH_ACCEL, dan OVERSPEED secara langsung per pesan, serta FUEL_DROP dengan window geser 5 menit (slide 1 menit).

## 8. Tiga Temuan Berbasis Data

Seluruh angka berasal dari data simulasi, sehingga temuan menggambarkan perilaku sistem dan data tersebut, bukan armada nyata.

**Temuan 1: Pelanggaran berkendara cukup merata antar jenis, sekitar 8 kejadian per truk per hari.**
Selama 7 hari terdapat 1.109 event (akselerasi kasar 401, overspeed 360, pengereman kasar 348), atau sekitar 7,9 event per truk per hari (1.109 dibagi 140 truk-hari). Tidak ada satu jenis pelanggaran yang mendominasi, sehingga program pembinaan pengemudi sebaiknya mencakup ketiganya, bukan hanya batas kecepatan.

**Temuan 2: Rata-rata skor tujuh hari cukup tinggi, tetapi satu tanggal real-time menimbulkan skor jauh lebih rendah.**
Rata-rata tujuh hari backfill berkisar dari 96,83 untuk DRV-020 sampai 98,15 untuk DRV-001. Pada tanggal terbaru 5 Des 2026, skor terendah adalah 72,05 milik DRV-009 (Indra Kurniawan), sedangkan lima terendah harian mencapai 72,05 sampai 76,49. Berarti satu interval yang tidak penuh atau hasil penambahan data real-time dapat memperbesar variasi skor; metode evaluasi perlu membedakan periode backfill penuh dari periode real-time yang belum satu hari.

**Temuan 3: Definisi data kotor harus selaras dengan generator dan detektor; ketidakselarasan terlihat sebagai "deteksi buruk".**
Pada percobaan pertama, LATE_MESSAGE hanya tertangkap 103 dari 298 (34,56%). Setelah ditelusuri, urutan kedatangan data sudah benar; penyebabnya generator hanya menunda pesan 5 sampai 90 detik, padahal definisi "terlambat" di kontrak adalah lebih dari 2 menit. Setelah penundaan disesuaikan menjadi 181 sampai 240 detik (sesuai definisi), seluruh 2.016 pesan terlambat tertangkap. Pelajarannya: angka "tertangkap" hanya bermakna bila definisi, data uji, dan detektor memakai aturan yang sama.

## 9. Kendala dan Keterbatasan

Dicatat apa adanya supaya hasil dapat diperiksa dengan jujur:

1. **Backfill 7 hari dimuat langsung ke MongoDB** (dengan `source: "backfill"`), tidak melewati MQTT, Kafka, dan Spark, supaya ringan di laptop. Data real-time melewati seluruh jalur.
2. **Deteksi FUEL_DROP di Spark.** Versi awal memakai window tumbling 5 menit sehingga satu kejadian terpotong dua window dan tidak terdeteksi. Diperbaiki dengan window geser dan *alert id* deterministik (satu kejadian menjadi satu alert). Pada uji setelah perbaikan, 2 dari 2 kejadian bersih tertangkap, tetapi satu kejadian lain yang berlangsung bersamaan dengan restart layanan tidak tertangkap. Deteksi lengkap dan lebih akurat ada di ETL batch (55 dari 56).
3. **Simulator FUEL_DROP:** simulator ditambah jeda berhenti 60 detik setelah penurunan BBM agar kejadian dapat dianalisis pada window.
4. **Alert dihitung per pesan, bukan per kejadian.** Satu kejadian overspeed yang berlangsung belasan detik menghasilkan belasan alert, sehingga jumlah alert OVERSPEED di dashboard lebih besar dari jumlah kejadian.
5. **Airflow** dijalankan dalam mode ringan (`airflow standalone`, SQLite, `SequentialExecutor`). Pada backfill pertama sempat terjadi deadlock antara run backfill dan run terjadwal (run tertahan di status `queued`), dan webserver sempat mati karena kekurangan memori (gunicorn timeout). Diperbaiki dengan menjalankan ulang tanggal yang macet lewat `airflow dags backfill --reset-dagruns` dan menaikkan timeout master Gunicorn menjadi 300 detik.
6. **GPS_JUMP tidak ditangani di streaming** (hanya di ETL batch), karena membutuhkan titik valid sebelumnya per truk.
7. **Pesan uji (probe)** dengan `seq` di atas 900.000.000 sempat dikirim saat menguji alert Spark dan masih ada di data real-time; data backfill tidak terpengaruh.
8. **Beban laptop:** menjalankan seluruh layanan sekaligus membutuhkan memori besar (sekitar 5 GB untuk kontainer). Saat pengembangan, layanan streaming dimatikan ketika Airflow diuji.
9. **Alert real-time** mulai muncul dari simulator setelah simulator diberi injeksi event berkendara kasar (HARSH_BRAKING, HARSH_ACCEL, OVERSPEED) dengan interval 3 sampai 6 menit per truk, jadi frekuensinya lebih tinggi dari data backfill. Skor harian pada tanggal real-time yang tidak penuh sehari (5 Des) karena itu lebih rendah.
10. **Dokumen DQ saat verifikasi perlu dibaca sebagai snapshot.** Laporan
`docs/dq_report.md` mencatat 27 salah tangkap GPS_JUMP pada 3 Desember 2026,
sedangkan pembacaan langsung pada `fleet.dq_events` saat ini menemukan 38 baris
yang tidak ada di truth log pada hari itu. Angka ringkasan dalam laporan tetap
mengikuti snapshot `docs/dq_report.md`; koleksi langsung sebaiknya diperbarui
atau dibandingkan ulang sebelum pencetakan ulang laporan.

## 10. Cara Menjalankan

Langkah lengkap dari nol ada di `README.md`. Ringkasnya:

```bash
cp .env.example .env          # lalu sesuaikan sandi
docker compose up -d --build --wait
```

| Layanan | Alamat |
|---|---|
| Dashboard | http://localhost:8050 |
| Airflow | http://localhost:8081 (akun dari `.env`) |
| MongoDB | `localhost:27018` |

Backfill 7 hari dan pemicu DAG dijelaskan di bagian *backfill* pada `README.md`. Kata sandi tidak disimpan di repositori; gunakan `.env` (tidak di-commit) berdasarkan `.env.example`.

## 11. Pembagian Kontribusi

| Anggota | Kontribusi |
|---|---|
| Ika Luthfiamuda Aryanti (245150301111026) | Fokus utama pada jalur streaming: bridge MQTT-Kafka, Kafka, penulis MongoDB, dan Spark Structured Streaming. Turut mengerjakan kontrak teknis, simulator, backfill, Docker Compose, modul data quality dan analitik, skema MySQL, DAG Airflow, dashboard, serta dokumentasi. |
| Raden Amardyena Muhammad (245150307111013) | Simulator data telematika, backfill, konfigurasi Docker Compose, dashboard, README, dan video demo. |
| Siti Nur Azzahra Sabilla (245150307111037) | Penyimpanan MongoDB dan MySQL, perancangan database dan star schema, ETL batch dengan DAG Airflow, serta data quality. Bagian repository yang menjadi tanggung jawabnya meliputi `src/dags/`, `src/etl/`, dan `src/sql/`. |

Refleksi per anggota ada di folder `refleksi/`.

## 12. Pernyataan Penggunaan AI

Sesuai kebijakan mata kuliah (AI generatif boleh digunakan dengan pengungkapan), berikut alat AI yang dipakai:

| Alat | Dipakai untuk |
|---|---|
| **GitHub Copilot Chat (mode Agent) di VS Code** | Menulis sebagian besar kode dan tes berdasarkan prompt yang disusun mahasiswa: simulator, bridge MQTT-Kafka, penulis MongoDB, modul data quality dan analitik, skrip SQL, job Spark Streaming, backfill, DAG Airflow, helper laporan, dan dashboard Flask. Copilot juga menjalankan perintah verifikasi (pytest, docker compose) dengan persetujuan mahasiswa satu per satu. |
| **Claude (Anthropic)** | Perencanaan pengerjaan dan urutan tugas, penyusunan `KONTRAK.md`, perancangan prompt untuk Copilot, pemeriksaan hasil dan angka verifikasi, bantuan *debugging* (konflik port, status Airflow, kegagalan deteksi), serta penyusunan draf laporan ini. |

Peran mahasiswa: menentukan kontrak dan keputusan desain, menjalankan setiap langkah, memeriksa hasil (jumlah baris, hasil tes, perbandingan dengan truth log), menyetujui perintah terminal, memperbaiki masalah yang muncul, dan memeriksa serta menyesuaikan isi laporan. Setiap anggota bertanggung jawab menjelaskan komponen miliknya pada sesi tanya jawab.

Kode yang dihasilkan AI diperiksa melalui tes otomatis (`pytest`, 61 tes lulus pada versi akhir) dan perbandingan dengan truth log, bukan hanya dipercaya apa adanya.

---

## Lampiran: Struktur Repositori

```text
pid-fleet-telematics/
├── docker-compose.yml
├── README.md
├── laporan.md
├── slides.pdf
├── video-demo.(mp4|link)
├── KONTRAK.md
├── .env.example
├── refleksi/                 # NIM_Nama.md per anggota
├── docs/                     # SKEMA.md, dq_report.md, signature_hasil.md
├── data/sample/              # data contoh dan truth log
└── src/
    ├── simulator/            # generator sampel, real-time, backfill
    ├── bridge/               # MQTT ke Kafka, Kafka ke MongoDB
    ├── spark/                # Spark Structured Streaming
    ├── dags/                 # DAG Airflow fleet_etl
    ├── etl/                  # dq.py, events.py, score.py
    ├── sql/                  # skema dan seed MySQL
    ├── dashboard/            # Flask + Leaflet
    └── mosquitto/            # konfigurasi broker
```

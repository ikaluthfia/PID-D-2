# Fleet Telematics

Kontrak nama field, tabel, dan ambang ada di [KONTRAK.md](./KONTRAK.md).

## Persyaratan

- Docker Engine dengan Docker Compose.
- Sistem direkomendasikan menyediakan memori minimal sekitar 5 GB saat seluruh
  pipeline dijalankan. Jalur backfill dan dashboard dapat dijalankan lebih hemat
  dengan hanya menyalakan MongoDB, MySQL, Airflow, dan Dashboard.
- Port host bawaan:
  - Mosquitto MQTT: `1883`
  - Kafka eksternal: `29092`
  - MongoDB: `27018` (`27017` di dalam jaringan Compose)
  - MySQL: tidak dipetakan ke host
  - Airflow: `8081`
  - Dashboard: `8050`

## Jalankan dari nol

PowerShell dari folder repositori:

```powershell
Copy-Item .env.example .env
docker compose up -d --build --wait mongodb mysql
docker compose up -d --build --wait airflow dashboard
```

Docker Compose membutuhkan sandi dan kredensial pada `.env`:
`MYSQL_ROOT_PASSWORD`, `AIRFLOW_ADMIN_USERNAME`, `AIRFLOW_ADMIN_PASSWORD`,
serta alamat port `AIRFLOW_PORT` dan `DASHBOARD_PORT`. Jangan commit `.env`.

Dashboard tersedia di `http://localhost:8050`. Airflow tersedia di
`http://localhost:8081` dengan akun yang ditulis pada `.env`.

Untuk menjalankan seluruh pipeline real-time, tambahkan layanan-layanan
berikut secara eksplisit:

```powershell
docker compose up -d mosquitto kafka kafka-init simulator bridge mongo-writer spark-streaming
```

Pipeline real-time membutuhkan lebih banyak memori. Jika sedang menguji ETL
backfill, jangan menyalakan simulator, bridge, Kafka, atau Spark.

## Backfill tujuh hari

1. Pastikan MongoDB berjalan:

```powershell
docker compose up -d --build --wait mongodb
```

2. Jalankan simulator dalam mode backfill satu kali:

```powershell
docker compose run --rm --build --no-deps simulator python -m src.simulator.backfill
```

Backfill mencakup `2026-11-28T00:00:00Z` sampai sebelum
`2026-12-05T00:00:00Z`, dengan satu pesan per menit untuk 20 truk. Perintah
dapat dijalankan ulang. Dokumen lama hanya dengan `source=backfill` diganti;
pesan real-time tidak dihapus. Truth log ditulis ke
`data/runtime/backfill_truth_log.jsonl` dan
`data/runtime/backfill_events_truth.jsonl`.

3. Pastikan MySQL dan Airflow sehat, kemudian jalankan DAG untuk tujuh tanggal:

```powershell
docker compose up -d --build --wait mysql airflow
docker compose exec -T airflow airflow dags pause fleet_etl
docker compose exec -T airflow airflow dags backfill fleet_etl -s 2026-11-28 -e 2026-12-04 --reset-dagruns -y
docker compose exec -T airflow airflow dags unpause fleet_etl
docker compose exec -T airflow airflow dags list-runs -d fleet_etl -o table
```

Gunakan CLI untuk memeriksa status run. Jangan memicu layanan streaming
sebagai bagian backfill.

## Dashboard

Jalankan setelah MongoDB dan MySQL sehat:

```powershell
docker compose up -d --build --wait dashboard
```

Buka `http://localhost:8050`. Port host dapat diubah lewat `DASHBOARD_PORT`
di `.env`. Dashboard memakai MongoDB untuk posisi, alert, agregat, dan DQ serta
MySQL untuk skor dan tabel fakta warehouse.

## Pemeriksaan

```powershell
docker compose ps
curl.exe http://localhost:8050/health
curl.exe http://localhost:8050/api/positions
curl.exe http://localhost:8050/api/kpi
curl.exe http://localhost:8050/api/alerts
curl.exe http://localhost:8050/api/scores
curl.exe http://localhost:8050/api/dq
.\\.venv\\Scripts\\python.exe -m pytest -q
```

## Menghentikan sistem

```powershell
docker compose stop
```

Perintah ini menghentikan layanan tanpa menghapus volume atau image.

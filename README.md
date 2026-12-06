# Fleet Telematics

Kontrak nama field, tabel, dan ambang ada di [KONTRAK.md](./KONTRAK.md).

## Backfill tujuh hari

Buat `.env` dari `.env.example`, lalu pastikan MongoDB berjalan:

```powershell
docker compose up -d mongodb
docker compose run --rm --build --no-deps simulator python -m src.simulator.backfill
```

Backfill mencakup `2026-11-28T00:00:00Z` sampai sebelum
`2026-12-05T00:00:00Z`, dengan satu pesan per menit per truk. Perintah dapat
dijalankan ulang; hanya dokumen `raw_messages` dengan `source=backfill` yang
diganti. Pesan real-time tidak dihapus. Dua truth log ditulis ke
`data/runtime/backfill_truth_log.jsonl` dan
`data/runtime/backfill_events_truth.jsonl`.

Setelah backfill dan skema warehouse tersedia, jalankan layanan:

```powershell
docker compose up -d --build --wait
```

Airflow tersedia di `http://localhost:8081` (port dalam kontainer tetap `8080`).
Port host dapat diganti melalui `AIRFLOW_PORT` pada `.env`. Nama pengguna dan
sandi admin diambil dari `AIRFLOW_ADMIN_USERNAME` dan `AIRFLOW_ADMIN_PASSWORD`
pada `.env`. DAG `fleet_etl` menangkap tujuh interval harian sejak 28 November
2026.

## Dashboard

Jalankan dashboard dengan MongoDB dan MySQL yang sudah tersedia:

```powershell
docker compose up -d --build --wait dashboard
```

Buka `http://localhost:8050`. Port host dapat diubah melalui `DASHBOARD_PORT`
pada `.env`. Dashboard membaca data mentah, agregat, alert, dan laporan DQ dari
MongoDB serta skor dan fakta warehouse dari MySQL.

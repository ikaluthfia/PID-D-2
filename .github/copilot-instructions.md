# Konteks proyek untuk asisten AI (Proyek Akhir PID, Topik 4B Truk Logistik)

Salin isi file ini ke `.github/copilot-instructions.md` (GitHub Copilot) atau `CLAUDE.md` (Claude Code).
Tujuannya agar kode yang dihasilkan AI selalu mengikuti kontrak kelompok.

## Tentang proyek
- Mata kuliah Pengolahan dan Integrasi Data. Proyek kelompok 3 orang, Topik 4 (Fleet Telematics), Varian B (truk logistik).
- Alur: Simulator Python -> MQTT -> Bridge -> Kafka -> Spark Structured Streaming; Kafka -> MongoDB (mentah);
  MySQL (master data) -> Airflow (ETL Pandas + data quality) -> warehouse star schema -> dashboard.
- Semua jalan lokal dengan Docker Compose. Detail lengkap ada di `KONTRAK.md` (sumber kebenaran).

## Aturan kerja untuk AI
- Python 3.11, pandas, pytest. Docstring dan komentar dalam bahasa Indonesia, kalimat sederhana.
- JANGAN mengubah nama field, kolom, tabel, koleksi, atau fungsi yang ada di `KONTRAK.md`. Kalau perlu berubah, tanyakan dulu.
- Setiap fungsi baru harus punya tes pytest kecil (data buatan tangan). Jalankan `pytest` sebelum menyatakan selesai.
- Jangan menaruh kata sandi di kode; pakai `.env` (jangan di-commit).
- Setelah menulis kode, jelaskan keputusan desain dalam beberapa kalimat sederhana. Mahasiswa harus bisa menjelaskannya saat tanya jawab.
- Hanya ubah folder yang diminta. Jangan membuat berkas di luar struktur repo.

## Skema pesan
```json
{"device_id":"TRK-001","device_type":"telematics","vehicle_id":"B 9001 KX","timestamp":"2026-11-20T09:15:02Z",
 "data":{"lat":-6.9147,"lon":107.6098,"speed_kmh":54.2,"fuel_l":212.5,"fuel_pct":70.8,"engine_temp_c":91.0,"rpm":1950,"accel_ms2":0.21}}
```
Waktu selalu UTC (ISO 8601). 20 truk: `TRK-001` sampai `TRK-020`.

## Data kotor (4 jenis) dan penanganan
| Jenis | Definisi | Tindakan |
|---|---|---|
| GPS_JUMP | kecepatan implisit (Haversine / selisih waktu) > 200 km/jam | buang, catat di dq_events |
| NULL_COORD | lat atau lon null, atau keduanya 0.0 | buang, catat |
| DUPLICATE | pasangan (device_id, timestamp) sama | simpan yang pertama, catat |
| LATE_MESSAGE | lebih tua dari 2 menit dari pesan terbaru truk yang sama | buang, catat |
Simulator menulis log kebenaran (jenis kotor yang disisipkan per pesan) agar laporan bisa membandingkan disisipkan vs tertangkap.

## Event, alert, dan ambang (disimpan di tabel `thresholds`)
- HARSH_BRAKING: accel_ms2 < -3.5. HARSH_ACCEL: accel_ms2 > 3.0. OVERSPEED: speed_kmh > 90. Severity `warning`.
- FUEL_DROP: dalam window 5 menit fuel_l turun > 10% dan truk berhenti (speed_kmh < 2) sepanjang window. Severity `critical`. Kenaikan BBM (isi ulang) bukan alert.
- Skor pengemudi harian = max(0, 100 - (penalti_rem*n_rem + penalti_akselerasi*n_akselerasi + penalti_overspeed*n_overspeed) / (jarak_km/100)).
  Penalti: 5, 3, 2. Jarak < 1 km -> skor 100.
- Trip: dari truk mulai bergerak sampai berhenti terus-menerus minimal 15 menit. km/L = jarak_km / BBM_terpakai (penurunan fuel_l saat bergerak).

## Nama penyimpanan
- MongoDB db `fleet`: `raw_messages`, `agg_window`, `alerts`, `dq_events`.
- MySQL `fleet_master`: `vehicles`, `drivers`, `assignments`, `thresholds`. MySQL `fleet_dw`: `dim_vehicle`, `dim_driver`, `dim_time`, `dim_event_type`,
  `fact_trip`, `fact_driver_daily`, `fact_driving_event`, `fact_alert`.
- Topik Kafka: `telematics.raw`. Topik MQTT: `fleet/truck/{device_id}/telemetry`.

## Pernyataan penggunaan AI
Bagian kode yang dibantu AI dan alat yang dipakai harus dicatat di `laporan.md` (kebijakan dosen: AI boleh dengan pengungkapan).

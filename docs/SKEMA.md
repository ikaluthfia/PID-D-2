# Ringkasan skema data warehouse

Warehouse `fleet_dw` memakai star schema. Dimensi menyimpan identitas kendaraan,
pengemudi, waktu, dan jenis event; tabel fakta menyimpan trip, skor harian,
event mengemudi, atau alert. Semua foreign key fakta mengarah ke surrogate key
dimensi.

## Dimensi

| Tabel | Granularitas | Kunci dan isi utama |
|---|---|---|
| `dim_vehicle` | Satu baris per kendaraan | `vehicle_key` (surrogate PK), `vehicle_id`, `device_id`, `tank_capacity_l` |
| `dim_driver` | Satu baris per pengemudi | `driver_key` (surrogate PK), `driver_id`, `name` |
| `dim_time` | Satu baris per jam UTC | `time_key` (YYYYMMDDHH), `date`, `hour`, `day_of_week`, `is_weekend` |
| `dim_event_type` | Satu baris per jenis event | `event_type_key` (surrogate PK), `event_type`, `severity` |

`day_of_week` memakai ISO: Senin = 1 sampai Minggu = 7. Dimensi waktu di-seed
untuk seluruh 504 jam dari 20 November sampai 10 Desember 2026, inklusif.

## Tabel fakta

| Tabel | Granularitas | Kunci dimensi/fakta |
|---|---|---|
| `fact_trip` | Satu baris per trip yang selesai | `trip_id` (PK), `vehicle_key`, `driver_key`, `time_key` untuk jam mulai |
| `fact_driver_daily` | Satu baris per pengemudi dan tanggal; `vehicle_key` menunjukkan kendaraan assignment hari itu | PK gabungan `date`, `driver_key` |
| `fact_driving_event` | Satu baris per event mengemudi yang terdeteksi | `event_id` (PK), `vehicle_key`, `driver_key`, `time_key`, `event_type_key` |
| `fact_alert` | Satu baris per alert yang terdeteksi | `alert_id` (PK), `vehicle_key`, `driver_key`, `time_key`, `event_type_key` |

Fakta memiliki indeks waktu/tanggal dan kendaraan. `device_id` diindeks unik
di `dim_vehicle` dan dicari melalui relasi `vehicle_key` pada setiap fakta.
`fact_driving_event` menampung `HARSH_BRAKING`, `HARSH_ACCEL`, dan `OVERSPEED`;
`fact_alert` menampung alert seperti `FUEL_DROP`.

## Diagram

```text
dim_vehicle -----> fact_trip <--------- dim_driver
                        ^
                     dim_time

dim_vehicle -----> fact_driver_daily <-- dim_driver

dim_vehicle -----> fact_driving_event <- dim_driver
                         ^       ^
                      dim_time  dim_event_type

dim_vehicle -----> fact_alert <--------- dim_driver
                        ^       ^
                     dim_time  dim_event_type
```

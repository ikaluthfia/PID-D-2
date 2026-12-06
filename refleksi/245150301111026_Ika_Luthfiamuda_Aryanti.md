# Refleksi Individu

**Nama:** Ika Luthfiamuda Aryanti
**NIM:** 245150301111026
**Kelompok:** 2, Topik 4B (Fleet Telematics, Truk Logistik)

## Bagian saya pada pembagian kelompok

Pada pembagian awal di `KONTRAK.md`, bagian saya adalah **streaming: bridge, Kafka, dan Spark**. Dalam pelaksanaannya saya juga mengerjakan komponen lain yang pada rencana awal dibagi ke anggota lain, yaitu simulator, backfill, Docker Compose, dashboard, penyimpanan dan batch (MongoDB, MySQL, star schema, DAG Airflow, ETL, dan data quality), serta dokumentasi. Karena itu saya memahami seluruh alur sistem dan siap menjelaskan semua komponen pada sesi tanya jawab, dengan fokus utama pada bagian streaming.

## Yang saya kerjakan pada bagian streaming

- **Bridge MQTT ke Kafka** (`src/bridge/mqtt_to_kafka.py`): berlangganan topik `fleet/truck/+/telemetry` di Mosquitto dan meneruskan isi pesan apa adanya ke topik Kafka `telematics.raw` dengan `device_id` sebagai key. Pesan tidak dibersihkan di sini, supaya data mentah tetap utuh untuk data quality di tahap berikutnya.
- **Kafka** (mode KRaft, satu broker): topik `telematics.raw` dengan 3 partisi dibuat otomatis oleh layanan `kafka-init`. Key `device_id` membuat pesan satu truk selalu masuk ke partisi yang sama sehingga urutannya terjaga.
- **Penulis MongoDB** (`src/bridge/kafka_to_mongo.py`): consumer Kafka yang menyimpan pesan mentah ke `fleet.raw_messages` dalam batch kecil, dan baru melakukan commit offset setelah batch berhasil disimpan, sehingga tidak ada pesan yang hilang bila layanan berhenti di tengah jalan.
- **Spark Structured Streaming** (`src/spark/stream_job.py` dan `stream_logic.py`):
  - membaca `telematics.raw` dengan skema eksplisit dan memakai `timestamp` pesan sebagai *event time*;
  - pembersihan ringan: membuang koordinat null atau 0,0, menghapus duplikat berdasarkan (`device_id`, `seq`), dan memakai watermark 2 menit untuk pesan terlambat;
  - agregat per truk dalam window tumbling 1 menit dan 15 menit (jumlah pesan, kecepatan rata-rata dan maksimum, suhu mesin, BBM terakhir, jumlah event kasar) ke `fleet.agg_window`;
  - alert HARSH_BRAKING, HARSH_ACCEL, dan OVERSPEED per pesan, serta alert FUEL_DROP pada window geser 5 menit, ke `fleet.alerts`;
  - penulisan ke MongoDB lewat `foreachBatch` dengan *upsert* dan `_id` deterministik, sehingga window yang diperbarui tidak menghasilkan dokumen ganda.

Pada jalur ini, simulator mengirim sekitar 20 pesan per detik (20 truk), dan pada pengujian terjadi sekitar 21 dokumen per detik masuk ke MongoDB.

## Bagian lain yang saya kerjakan

Saya menyusun kontrak teknis kelompok (`KONTRAK.md`) dan menyiapkan repositori GitHub. Saya juga mengerjakan simulator 20 truk beserta data contoh dan data kotor, `docker-compose.yml`, modul data quality dan analitik (event, fuel drop, trip, skor pengemudi), skema master data dan star schema di MySQL, backfill 7 hari, DAG Airflow, dan dashboard Flask. Tiap tahap saya periksa hasilnya (jumlah baris, hasil tes, dan perbandingan dengan truth log) sebelum lanjut ke tahap berikutnya.

## Cara saya memakai AI

Saya memakai GitHub Copilot Chat (mode Agent) di VS Code untuk menulis kode, dan Claude untuk merencanakan urutan kerja, menyusun prompt, serta membantu memeriksa hasil dan memperbaiki masalah. Saya menyetujui perintah terminal satu per satu dan tidak memakai mode otomatis. Jika hasilnya tidak cocok dengan angka yang diharapkan, saya mengirim hasilnya untuk diperiksa dulu, bukan langsung melanjutkan.

## Kesulitan terbesar

- **Deteksi FUEL_DROP di Spark tidak muncul.** Alert selalu 0 padahal truth mencatat kejadian. Penyebabnya window tumbling 5 menit memotong satu kejadian menjadi dua bagian sehingga masing-masing bagian tidak memenuhi ambang. Saya menggantinya dengan window geser (durasi 5 menit, slide 1 menit) dan membuat `_id` alert deterministik agar satu kejadian hanya menghasilkan satu alert. Setelah perbaikan, 2 dari 2 kejadian bersih tertangkap. Satu kejadian lain tidak tertangkap karena bertepatan dengan restart layanan.
- **Alert dari simulator tidak muncul.** Awalnya alert yang tampil hanya dari pesan uji. Setelah memeriksa data mentah, ternyata simulator real-time belum pernah membuat pengereman kasar, akselerasi kasar, atau overspeed. Simulator lalu diberi injeksi event yang sama dengan generator sampel.
- **Beban laptop.** Menjalankan Kafka, Spark, Airflow, MongoDB, dan MySQL bersamaan membuat laptop sangat lambat, VS Code sempat tidak merespons, dan sesi sempat tertutup sendiri. Saya belajar menyalakan hanya layanan yang dibutuhkan pada tahap tertentu.
- **Bentrokan port** (MongoDB 27017 dan Airflow 8080), sehingga saya memetakannya ke 27018 dan 8081.
- **Airflow macet:** run tertahan di status `queued` dan webserver sempat mati. Diselesaikan dengan menjalankan ulang tanggal yang bermasalah lewat `airflow dags backfill --reset-dagruns` dan menaikkan timeout Gunicorn.

## Yang saya pelajari

1. Alur data end-to-end: sensor, MQTT, Kafka, Spark, MongoDB, lalu Airflow dan data warehouse.
2. Konsep streaming: *event time* vs. waktu proses, fungsi watermark untuk menangani pesan terlambat, dan perbedaan window tumbling (tidak tumpang tindih) dengan window geser (tumpang tindih, lebih cocok untuk kejadian yang bisa terpotong batas window).
3. Pentingnya truth log: dari situ saya bisa menghitung data kotor yang disisipkan vs. yang tertangkap. LATE_MESSAGE awalnya hanya tertangkap 34,56% karena penundaan di generator (5 sampai 90 detik) tidak sesuai definisi di kontrak (lebih dari 2 menit); setelah disesuaikan menjadi 100%.
4. Perbedaan jalur streaming (cepat, perkiraan per window) dan batch (lengkap dan idempoten) untuk data yang sama: deteksi FUEL_DROP batch menemukan 55 dari 56 kejadian.
5. Membaca log dan status layanan (`docker compose ps`, `docker compose logs`, `airflow dags list-runs`) untuk mencari penyebab masalah, bukan menebak.

## Yang akan saya lakukan berbeda

- Membagi tugas dan memeriksa kemajuan anggota sejak awal, supaya beban tidak menumpuk pada satu orang.
- Mengatur sumber daya Docker sejak awal dan menguji tiap layanan satu per satu.
- Menghitung alert per kejadian (bukan per pesan) agar dashboard tidak dipenuhi baris berulang untuk satu kejadian overspeed.

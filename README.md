# Citi Bike Jersey City — Trip Flow Forecasting and Real Time Station Monitoring

Proyek akhir Analisis Big Data — **Ahmad Alfan Alfian Irfan (20230140021)** dan
**Nabil Nasruddin Al-Mutawakkil (20230140002)**.

Pipeline big data end-to-end untuk **Jersey City saja**: arsip perjalanan Citi Bike `JC-` (Jan 2025 – Sep 2026) →
HDFS (Bronze/Silver/Gold Parquet) → Spark (cleaning, crosswalk, agregasi) → NMF pola OD (scikit-learn) + baseline /
Random Forest / Gradient-Boosted Trees (Spark MLlib) untuk memprediksi keberangkatan & kedatangan per stasiun per jam;
paralel, status stasiun live GBFS → collector Python → Kafka → Spark Structured Streaming → HDFS + PostgreSQL →
dashboard Streamlit + Plotly.

> Status saat ini dicatat di [FINAL_STATUS.md](FINAL_STATUS.md), `PROGRESS.md`, dan `project_state.json`.
> Hasil mode `jc_smoke` berlabel **SMOKE_ONLY** (uji integrasi satu bulan), bukan hasil penelitian.

## Sumber data
| Data | Penyedia | Tautan | Kebijakan |
|---|---|---|---|
| Riwayat perjalanan (arsip bulanan `JC-YYYYMM-citibike-tripdata.csv.zip`) | Citi Bike / Lyft | https://citibikenyc.com/system-data · listing `https://s3.amazonaws.com/tripdata?list-type=2&prefix=JC-2025` | https://citibikenyc.com/data-sharing-policy |
| Status stasiun real-time (GBFS 2.3) | Citi Bike / Lyft | https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json | sama seperti di atas |
| Cuaca per jam (f2/f3) | Open-Meteo | https://historical-forecast-api.open-meteo.com/v1/forecast untuk training dan https://api.open-meteo.com/v1/forecast untuk serving | [CC BY 4.0 dan ketentuan API](https://open-meteo.com/en/terms) |

21 arsip (61.547.207 byte ZIP) dibekukan di `manifests/jc_archives_frozen.json`; bulan baru tidak ditambahkan otomatis.
Unduh melalui `make ingest MODE=jc_full`, atau gunakan tautan objek di manifest untuk memperoleh ZIP langsung dari penyedia.
Downloader memverifikasi ukuran, MD5/ETag, SHA-256 dan isi ZIP. Arsip memuat 1.745.393 baris dengan 13 kolom
dan 379.041.032 byte CSV sebelum pembersihan. Data Citi Bike tunduk pada [Data Sharing Policy](https://citibikenyc.com/data-sharing-policy),
termasuk pembatasan redistribusi dataset mandiri. Collector menemukan URL status dan metadata dari feed discovery GBFS.
`make weather-ingest MODE=jc_full` mengambil data cuaca historis. Weather data by Open-Meteo.com.

## Arsitektur
```mermaid
flowchart TD
  A["JC ZIP 2025–Sep2026"] --> B["Python ingest / HDFS Bronze"]
  B --> C["Spark: clean, JC scope, crosswalk"]
  C --> D["HDFS Parquet: station-hour / OD-hour"]
  D --> E["NMF + baseline + MLlib RF/GBT"]
  E --> F["Frozen test / versioned forecasts"]
  G["GBFS shared discovery"] --> H["Regions + metadata: JC allowlist"]
  G --> I["station_status: real polling"]
  H --> J["Python: join, scope, event ID"]
  I --> J
  J --> K["Kafka: JC station events"]
  K --> L["Spark Streaming: latest + windows"]
  L --> M["HDFS snapshots / checkpoints"]
  L --> N["PostgreSQL serving"]
  F --> N
  D --> N
  N --> O["Streamlit: JC map, top OD, model, live"]
```

| Tahap | Tools |
|---|---|
| Lingkungan | Docker Compose pada Ubuntu 24.04 x86_64 di bda. Run historis memakai VM Linux arm64 dengan Colima/Lima. |
| Penyimpanan | HDFS 3.4.3 (NameNode + DataNode, replikasi 1) + Parquet; PostgreSQL 17 hanya serving |
| Pemrosesan | Apache Spark 3.5.9 (PySpark) batch + Structured Streaming; Kafka 4.2.2 (KRaft) |
| Pemodelan | scikit-learn 1.5.2 NMF; Spark MLlib RandomForest/GBT |
| Visualisasi | Streamlit 1.40 + Plotly 5.24 (dipilih karena dapat menampilkan data live + hasil model dari PostgreSQL; panduan mengizinkan tools tambahan bila dijelaskan) |

## Kebutuhan
* Linux atau VM Linux, Docker Engine dengan plugin Compose, serta akses pengguna ke Docker. Siapkan 4 CPU, sekitar 8–10 GiB RAM, dan minimal 40 GiB disk untuk run baru. Siapkan ruang tambahan jika menyimpan bundel migrasi dan arsip live.
* `git`, `make`, `bash`, `openssl`, serta internet ke registry Docker, repositori dependensi Apache/Maven/PyPI, S3 Citi Bike, GBFS, dan Open-Meteo untuk f3.
* Versi terkunci: `configs/dependencies.lock`, `infra/*/requirements*.txt`, tag image di `infra/compose.*.yaml`.

## Menjalankan (langkah demi langkah)
Jalankan dari root repo pada host runtime dengan namespace data baru. Di bda gunakan `sg docker -c '…'` untuk perintah Docker dan Make.

```bash
git clone https://github.com/PannnTastic/CitiBikeJC.git
cd CitiBikeJC
mkdir -p "$HOME/citibike"
test -f "$HOME/citibike/env.sh" || printf '%s\n' 'export PATH="$HOME/.local/bin:$PATH"' > "$HOME/citibike/env.sh"

make init-env                    # infra/.env berisi password acak (tidak masuk git)
make build && make infra-up      # build image arm64/amd64, start HDFS/Kafka/PG/Spark
make hdfs-init MODE=jc_smoke
make migrate kafka-topic MODE=jc_smoke
make health MODE=jc_smoke         # harus failed_checks=0 setelah topic dibuat
make ingest MODE=jc_smoke        # Bronze immutable + manifest (rerun = skip terverifikasi)
make clean MODE=jc_smoke         # Silver + quarantine + quality report
make gbfs-snapshot MODE=jc_smoke # metadata GBFS berversi untuk crosswalk
make gold MODE=jc_smoke          # crosswalk, scope JC, station_hour, od_hour, top_od
make features MODE=jc_smoke      # split temporal, profil referensi (baseline), NMF
make validate MODE=jc_smoke      # Fase 8: seleksi di validation, manifest dibekukan
make test-eval MODE=jc_smoke     # Fase 9: refit + evaluasi test SEKALI, model + prediksi
make build-app export-serving MODE=jc_smoke
make apps-up MODE=jc_smoke       # collector + streaming + forecaster + web (127.0.0.1:18501)
```

Untuk jalur penuh, ulangi target per-mode dari `hdfs-init` hingga `export-serving` dengan `MODE=jc_full`.
Gunakan data dan manifest eksperimen baru saat menjalankan `test-eval`. Pada namespace yang sudah dievaluasi, pakai artefak hasil sebelumnya.
Untuk membangun dan menayangkan varian f3 dari namespace penuh yang baru, jalankan tahap berikut secara berurutan.

```bash
make weather-ingest features-f2 features-f3 MODE=jc_full
make walkforward-f3 MODE=jc_full
make final-f3 export-serving-f3 MODE=jc_full
make apps-up MODE=jc_full SERVICES="collector streaming"
make apps-up-f3 MODE=jc_full
make health MODE=jc_full
```

Dashboard f3 tersedia di `http://127.0.0.1:18504/`. Bandingkan waktu observasi PostgreSQL di header dengan waktu UTC saat ini. Peta menjawab di mana sepeda atau dock menipis, diagram batang membandingkan pasangan stasiun, heatmap menunjukkan jam sibuk, dan grafik garis membandingkan prediksi dengan perjalanan aktual.
Tugas pengolahan mencatat perintah, exit code dan durasi di `evidence/runs/<run_id>/`. Gunakan `make window-audit MODE=jc_full` untuk mengaudit window; jalankan drill atau replay pada namespace pengujian.

```bash
make web-check MODE=jc_full WEB_SERVICE=web-f3
make build-browser-check MODE=jc_full
make web-screenshot MODE=jc_full WEB_SERVICE=web-f3
make web-autorefresh MODE=jc_full WEB_SERVICE=web-f3 WEB_REFRESH_DURATION=1860
scripts/checks/observe_live_postgres.sh 1860
```

Layanan jangka panjang memakai `restart: unless-stopped`. Saat Docker aktif saat boot, Compose mempertahankan layanan dan volume hingga operator menghentikan layanan secara eksplisit. Pertahankan volume HDFS, Kafka dan PostgreSQL ketika menyalakan ulang.
Kafka menyimpan event selama 72 jam. Compose mengatur Spark melanjutkan dari offset yang masih tersedia dan mencatat peringatan saat checkpoint merujuk offset kedaluwarsa. Data yang sudah kedaluwarsa tidak ikut diputar ulang. Untuk run yang harus berhenti ketika ada celah, jalankan Compose melalui `STREAM_KAFKA_DATA_LOSS=fail make apps-up MODE=jc_full SERVICES=streaming`.

## Struktur folder
```
configs/      konfigurasi aktif (jc_pilot.json), aturan kualitas, override scope stasiun
infra/        Dockerfile + compose (infra bersama, aplikasi per mode)
src/citibike/ ingest/ batch/ features/ models/ streaming/ serving/ web/ common/
scripts/      Makefile helpers, checks/ (J06/J07/J10), container/ (spark-submit, forecast loop)
manifests/    manifest arsip, ingest, pilot, metadata GBFS
evidence/     bukti run (command, log, exit code, laporan JSON)
reports/      laporan per fase
docs/         scope, requirements traceability, kontribusi, data card
data/sample/  sampel nyata kecil + manifest (bukan dataset analisis)
models/       pointer registry model (artefak berat di HDFS)
references/   panduan mata kuliah, proposal, diagram asli
01_Final_Report/ paket laporan, screenshot, tautan repo, dan ZIP source code
```

## Batasan penting
* Arsip `JC-` berisi perjalanan yang **berangkat** dari stasiun JC/Hoboken; kedatangan ke JC dari perjalanan yang berangkat di
  NYC tidak teramati (BLK-007/ADR-009).
* GBFS hanya status stasiun; perubahan jumlah sepeda bukan perjalanan dan tidak dipakai sebagai label.
* Satu host dengan banyak container menunjukkan distribusi proses, bukan skalabilitas multi-host.

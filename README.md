# Citi Bike Jersey City — Trip Flow Forecasting and Real Time Station Monitoring

Proyek akhir Analisis Big Data — **Ahmad Alfan Alfian Irfan (20230140021)** dan
**Nabil Nasruddin Al-Mutawakkil (20230140002)**.

Pipeline big data end-to-end untuk **Jersey City saja**: arsip perjalanan Citi Bike `JC-` (Jan 2025 – Sep 2026) →
HDFS (Bronze/Silver/Gold Parquet) → Spark (cleaning, crosswalk, agregasi) → NMF pola OD (scikit-learn) + baseline /
Random Forest / Gradient-Boosted Trees (Spark MLlib) untuk memprediksi keberangkatan & kedatangan per stasiun per jam;
paralel, status stasiun live GBFS → collector Python → Kafka → Spark Structured Streaming → HDFS + PostgreSQL →
dashboard Streamlit + Plotly.

> Status saat ini dicatat di `PROGRESS.md`, `project_state.json` dan `docs/JC_E2E_ACCEPTANCE_*.tsv`.
> Hasil mode `jc_smoke` berlabel **SMOKE_ONLY** (uji integrasi satu bulan), bukan hasil penelitian.

## Sumber data
| Data | Penyedia | Tautan | Kebijakan |
|---|---|---|---|
| Riwayat perjalanan (arsip bulanan `JC-YYYYMM-citibike-tripdata.csv.zip`) | Citi Bike / Lyft | https://citibikenyc.com/system-data · listing `https://s3.amazonaws.com/tripdata?list-type=2&prefix=JC-2025` | https://citibikenyc.com/data-sharing-policy |
| Status stasiun real-time (GBFS 2.3) | Citi Bike / Lyft | https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json | sama seperti di atas |

21 arsip (61.547.207 byte ZIP) dibekukan di `manifests/jc_archives_frozen.json`; bulan baru tidak ditambahkan otomatis.
Data mentah tidak disimpan di git: downloader (`src/citibike/ingest/trips_ingest.py`) mengambil ulang dan memverifikasi
ukuran, MD5/ETag, SHA-256 dan isi ZIP.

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
| Lingkungan | Docker Compose di VM Linux arm64 (Colima/Lima) pada host macOS lab; satu host, bukan HA |
| Penyimpanan | HDFS 3.4.3 (NameNode + DataNode, replikasi 1) + Parquet; PostgreSQL 17 hanya serving |
| Pemrosesan | Apache Spark 3.5.9 (PySpark) batch + Structured Streaming; Kafka 4.2.2 (KRaft) |
| Pemodelan | scikit-learn 1.5.2 NMF; Spark MLlib RandomForest/GBT |
| Visualisasi | Streamlit 1.40 + Plotly 5.24 (dipilih karena dapat menampilkan data live + hasil model dari PostgreSQL; panduan mengizinkan tools tambahan bila dijelaskan) |

## Kebutuhan
* Host Linux, atau macOS/Windows dengan VM Linux; Docker Engine + Compose v2; ±10 GiB RAM, 4 CPU, 40 GiB disk untuk VM.
* `make`, `bash`, `openssl`, akses internet ke S3 Citi Bike dan GBFS.
* Versi terkunci: `configs/dependencies.lock`, `infra/*/requirements*.txt`, tag image di `infra/compose.*.yaml`.

## Menjalankan (langkah demi langkah)
Semua perintah dijalankan dari root repo di host runtime. `MODE=jc_smoke` (Jan 2025) atau `MODE=jc_full` (21 bulan).
```bash
make init-env                    # infra/.env berisi password acak (tidak masuk git)
make build && make infra-up      # build image arm64/amd64, start HDFS/Kafka/PG/Spark
make health                      # request nyata ke semua service (harus 0 gagal)
make hdfs-init MODE=jc_smoke
make pilot                       # pilot sumber: manifest S3, GBFS, profil (Fase 2)
make ingest MODE=jc_smoke        # Bronze immutable + manifest (rerun = skip terverifikasi)
make clean MODE=jc_smoke         # Silver + quarantine + quality report
make gbfs-snapshot MODE=jc_smoke # metadata GBFS berversi untuk crosswalk
make gold MODE=jc_smoke          # crosswalk, scope JC, station_hour, od_hour, top_od
make features MODE=jc_smoke      # split temporal, profil referensi (baseline), NMF
make validate MODE=jc_smoke      # Fase 8: seleksi di validation, manifest dibekukan
make test-eval MODE=jc_smoke     # Fase 9: refit + evaluasi test SEKALI, model + prediksi
make migrate kafka-topic MODE=jc_smoke
make build-app export-serving MODE=jc_smoke
make apps-up MODE=jc_smoke       # collector + streaming + forecaster + web (127.0.0.1:18501)
```
Pemeriksaan: `make window-audit`, `scripts/checks/trace_event.sh`, `make retry-replay` (lihat `docs/`).
Setiap perintah `make` mencatat command, log, exit code dan durasi di `evidence/runs/<run_id>/`.
Jangan pernah `docker compose down -v` (menghapus HDFS/Kafka/PG).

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
```

## Batasan penting
* Arsip `JC-` berisi perjalanan yang **berangkat** dari stasiun JC/Hoboken; kedatangan ke JC dari perjalanan yang berangkat di
  NYC tidak teramati (BLK-007/ADR-009).
* GBFS hanya status stasiun; perubahan jumlah sepeda bukan perjalanan dan tidak dipakai sebagai label.
* Satu host dengan banyak container menunjukkan distribusi proses, bukan skalabilitas multi-host.

# Decisions

## ADR-001 — JC pipeline pilot (31 October 2026)
Status: ACCEPTED_SCOPE_REQUEST; implementation NOT_STARTED.
User requested shifting the plan to Jersey City to test the full pipeline first.
Active scope is Jersey City only, using JC-prefixed source archives 2025–Sep2026 and
shared GBFS filtered to JC District. Hoboken/other endpoints are audited separately.
Smoke Jan2025 first, then full 21 months; preserve all stack components and reporting.
Reference/train/validation/test intervals are explicit in configs/jc_pilot.json.
Existing PDF and PNG are preserved as original architecture/course references; active
scope addendum supersedes their NYC scope and old split for this pilot. No claim of
instructor approval, model performance, engineering success or submission completion.
Reason: lighter input and practical full integration before any later NYC expansion.
Consequences: research conclusions apply to the selected JC cohort, not all NYC; verify
minimum course volume on actual scoped data. Kafka/JVM resource costs remain.

Use templates/DECISION_TEMPLATE.md for subsequent decisions; preserve this history.

## ADR-002 — Runtime host: annarbor, user-local Colima VM, 4 vCPU / 10 GiB / 40 GiB

Date / owner / phase: 2026-10-31 / user decision, agent implementation / Phase 1
Status: IMPLEMENTED
Context: user asked to use lab server annarbor and to be careful because the account has sudo. annarbor is a shared
macOS arm64 Mac (Apple M4, 24 GiB) with other active users; no Docker/Java (BLK-002).
Options: Colima/Lima user-local VM; Docker Desktop (needs admin helper); native macOS tarballs.
Chosen: Colima v0.10.3 + Lima 2.2.1 + docker CLI 29.9.2 + compose v5.6.1 installed in `~/citibike/tools` and
`~/.docker/cli-plugins` (checksums verified), profile `citibike`, vz + virtiofs, only `~/citibike` mounted,
budget 4 vCPU / 10 GiB RAM / 40 GiB disk (user-approved). Explanation given to user: Docker on macOS always needs a
Linux VM; the VM also isolates the project from the shared host.
Rules: no sudo; no changes to /opt/homebrew, Docker Desktop, system settings, other users' processes; services bind
only to annarbor 127.0.0.1 (BLK-004); `docker compose down -v` never used routinely.
Consequence: single-host prototype — distribution of processes, not multi-host scalability or HA.
Rollback: `colima delete citibike` + remove `~/citibike/tools` (user-local only).

## ADR-003 — Pinned versions and custom HDFS image (arm64 native)

Date: 2026-10-31 / Phase 1 / Status: IMPLEMENTED
Chosen (all native arm64): Spark 3.5.9 (`apache/spark:3.5.9-scala2.12-java17-python3-ubuntu`; same 3.5 line as the
plan's 3.5.7 documentation references), spark-sql-kafka-0-10_2.12 3.5.9 + kafka-clients 3.4.1 + commons-pool2 2.11.1
+ PostgreSQL JDBC 42.7.14 (SHA-1 verified), Hadoop 3.4.3 built from the official aarch64 tarball (BLK-003),
Kafka 4.2.2 KRaft (`apache/kafka:4.2.2`, single broker; 4.4.0 was 9 days old so not chosen), PostgreSQL 17.11,
Python 3.12.16-slim for collector/web. Spark 4.x was available but 3.5.9 keeps the documented API surface.
Python libs pinned in infra/*/requirements*.txt; resolved `pip freeze` is stored inside each image.
Image digests are recorded in configs/dependencies.lock.

## ADR-004 — Code layout: one code base, mode as runtime parameter

Date: 2026-10-31 / Phase 1 / Status: ACCEPTED
ULTRA_PLAN §05 sketches `src/citibike/jersey_city_only/<mode>/...`. Duplicating code per mode would let smoke and
full diverge silently. Code lives once in `src/citibike/{common,ingest,batch,features,models,streaming,serving,web}`;
`scope_id` and `mode` come from configs/jc_pilot.json + CLI and determine every namespace (HDFS root, Kafka topic,
checkpoint, PG schema, model/run IDs). Isolation requirement is unchanged; only the source tree differs from the sketch.

## ADR-005 — Infra split: shared heavy services, per-mode application stack

Date: 2026-10-31 / Phase 1 / Status: IMPLEMENTED (infra part)
`infra/compose.infra.yaml` (project `citibike-infra`): NameNode, DataNode, Kafka, PostgreSQL, Spark master/worker,
shared by both modes (SCOPE §4: same services, isolated namespaces). Application services (collector, streaming
driver, web) run per mode in a separate compose project on the external network `citibike-net`.
Only the web port is published (to annarbor loopback); HDFS/Spark/Kafka/PG admin ports are not published.
Memory caps: NN 768m, DN 768m, Kafka 900m, PG 512m, Spark master 640m, worker 3.7g (3g for executors),
spark-client driver 2g.

## ADR-006 — Git (private GitHub repo + deploy key) as code/evidence transport

Date: 2026-10-31 / user decision / Status: IMPLEMENTED
Context: BLK-005; user asked to use git and to authenticate only as user alfan on the server.
Chosen: private repo PannnTastic/CitiBikeJC; laptop pushes with the user's existing gh credential (no global git
config change); annarbor uses a repo-scoped read-write deploy key (~alfan/.ssh/citibike_deploy, Host github-citibike)
and repo-local identity "PannnTastic (annarbor runner)". No GitHub account login on the shared server.
Commits carry no AI co-author trailer (user instruction; already-pushed history rewritten 2026-10-31, trees unchanged).
Note R16: course naming expects repo `ProyekAkhir_20230140021_20230140002`; the folder inside uses it, repo may be renamed at submission.

## ADR-007 — Station crosswalk and Jersey City scope rules (scope_rules_version s1)

Date: 2026-10-31 / Phase 5 / Status: IMPLEMENTED
Historical ID → GBFS short_name exact match (validated by name equality / distance); scope from the matched station's
current region. Unmatched or region-less IDs are classified only when the ID prefix AND the 3 nearest regioned current
stations (≤1000 m) agree; otherwise `unknown` (excluded from model, reported). Overrides require reviewed evidence
(configs/station_scope_overrides.json, empty). Smoke result: 53 JC stations (52 by region, JC104 Harborside inferred:
JC149/JC116/JC006 at 225–383 m); HB508 unknown (third neighbour is in JC District) — conservative.
Limitation: current metadata does not prove historical opening/closing dates; no validity dates are invented.

## ADR-008 — Archive month keyed on trip END time; label completeness and exposure

Date: 2026-10-31 / Phase 5 / Status: IMPLEMENTED
Evidence: every Silver row's ended_at lies in its archive month while some started_at lie in the previous month
(gold_report archive_time_partition_check, archive_keyed_on=ended_at).
Consequences: departures in the last 24 h of the loaded period may miss trips ending after it →
departure_label_status=partial_tail_trips_end_after_last_archive (excluded from training/evaluation); arrivals complete.
Exposure: a JC station-month is "covered" if the station has ≥1 eligible endpoint in that local month; covered hours are
zero-filled (zero = no recorded trips), uncovered months are unknown and excluded. This monthly activity indicator is a
coverage proxy computed from the same month (not from the target hour); a sensitivity check is planned for jc_full.
DST: repeated fall-back local hours → coverage dst_ambiguous; nonexistent spring-forward wall times are excluded rows.

## ADR-009 — Accept arrivals-observability limitation of JC archives (BLK-007)

Date: 2026-10-31 / Status: ACCEPTED by user ("BLK-007 terima aja sebagai batasan", 2026-10-31)
Keep the declared JC- dataset. Report that arrival labels/forecasts reflect trips in the JC- archives only. Adding NYC
archives would be a new scope_id and dataset decision for the user.

## ADR-010 — Streaming design choices

Date: 2026-10-31 / Phase 10 / Status: IMPLEMENTED
Event time = collector observed_at; watermark 10 min; sliding windows 15/5 min; dedup `dropDuplicatesWithinWatermark(event_id)`;
three queries with separate checkpoints. Crosswalk GBFS→canonical is loaded at stream start (static per run; refreshed on
restart) — documented instead of per-microbatch reload. latest upsert guard: (source_last_reported, observed_at) strictly newer.
foreachBatch HDFS outputs written to batch_id paths with overwrite → replay of a batch is idempotent.

## ADR-011 — Basemap: OpenStreetMap by default

Date: 2026-10-31 / user request / Status: IMPLEMENTED
Dashboard maps use the OpenStreetMap raster basemap (`open-street-map`, attribution © OpenStreetMap contributors, ODbL)
by default; a sidebar selector offers Carto Positron/Darkmatter. Tiles are loaded by the viewer's browser from the public
OSM tile servers — acceptable for low-volume course demo use under the OSM tile usage policy; no API key required.

## ADR-012 — Full-mode serving: aggregated test predictions; one live stack at a time

Date: 2026-10-31 / Phase 11 / Status: IMPLEMENTED
jc_full test predictions = 3.35 M rows (5 models × 2 targets × ~335 k station-hours). PostgreSQL is a serving layer, so
modes with > 200 k prediction rows export `all_hour` (sum over stations per UTC hour) and `station_day` (per station per
local day) aggregates (migration 002); row-level predictions remain in HDFS gold/predictions_test. Lineage check compares
per-model sums between PG and HDFS.
To stay within the 4-vCPU worker, the jc_smoke live services (collector/streaming/forecaster) are stopped after
JC_SMOKE_E2E_VERIFIED; their HDFS data, Kafka topic, checkpoints and PG schema are kept (web smoke shows STALE honestly).

## ADR-013 — "GeoJSON real-time": what Citi Bike GBFS actually offers

Date: 2026-11-01 / user question / Status: IMPLEMENTED
Checked the live discovery feed: Citi Bike GBFS 2.3 publishes no `geofencing_zones` (GeoJSON) feed; `station_information`
has point lat/lon only (no station_area polygon); `free_bike_status` exists but is empty (dock-based system). The real-time
geography available is therefore station points + live status, which the map already uses (GBFS → Kafka → Spark → PG).
Added: the live section of the dashboard re-runs every 60 s via `st.fragment(run_every=…)` (no page reload), and a
download of the current JC station status as a GeoJSON FeatureCollection. Verified in headless Chromium
(20261101T052845Z_web_autorefresh_jc_full). Not added: system_alerts banner (feed currently empty) — possible later.

## ADR-014 — f2 experiment: weather + US federal holidays as extra features

Date: 2026-11-02 / user request ("oke lanjut kerjain cuaca + hari libur") / Status: IMPLEMENTED (results in PROGRESS.md)
f1 features only know station + local calendar + frozen reference profiles; f1 test showed ~20 % under-prediction and the
largest errors at peak hours / busy stations. f2 = gold/features (f1, unchanged) + 9 weather columns + 2 holiday columns.
- Weather: Open-Meteo **historical-forecast** API (archived short-lead forecasts, same provider/model family as the live
  forecast API used at inference) rather than reanalysis, so train/test inputs match what is known at issue time.
  One grid point at the JC station centroid. Hour mapping in configs/external_features.json (precip = sum over the target
  hour, instantaneous vars = mean of the two stamps, precip_prev3h = previous 3 h). Raw JSON immutable in Bronze with
  SHA-256 read-back and re-verification in the feature job. Licence CC BY 4.0 (attribution in data card).
- Holidays: rule-based US federal calendar incl. observed days; `hol_is_holiday`, `hol_adjacent`. No new dependency.
- Month number is NOT added: train covers Apr–Dec only, validation months Jan–Mar never occur in train; temperature and
  daylight carry the seasonal signal physically.
- Isolation: separate config file (f1 config hash unchanged), gold/features_f2, models/features-<mode>-f2 contract,
  models/experiment_manifest_f2.json, gold/predictions_test_f2, models/<mode>_registry_f2.json. ACTIVE.json (live model)
  is only switched with an explicit `--activate`.
- Protocol: candidates = RF/GBT × 2 grids × {base (= f1 control), base+hol, base+wx, base+wx+hol}; selection on validation
  only with the f1 rule. The test months were already opened for f1, so f2 test results are labelled
  `POST_HOC_F2_TEST_PERIOD_REOPENED`; a fresh holdout needs archives after 2026-09.
- Resources: f2 Spark jobs run in local[2] in a one-off spark-client with a 4g override (infra/compose.f2-local.yaml)
  so the live stream (1 core) and hourly forecaster (1 core) keep the standalone cluster. First attempt with the default
  2g limit was OOM-killed (exit 137, run 20261102T124550Z_validate_f2_jc_full).
- Forecaster: if the active registry uses wx_/hol_ features, it fetches the Open-Meteo forecast for the target hour at
  issue time and fails loudly if unavailable (no silent fallback to f1 inputs).

## ADR-015 — f3: monthly walk-forward evaluation; walk-forward-selected model served side by side

Date: 2026-11-02 / user request ("kerjain walkforward ... masukin ke f3", "buatkan juga dashboardnya untuk f3") / Status: IMPLEMENTED
The frozen Jan–Mar validation block is one season only, so f1/f2 selection could not see summer/autumn behaviour.
- Protocol: rolling-origin, expanding window from 2025-03; 12 monthly folds 2025-10..2026-09; per-fold station encoder
  (stations unseen in the fold's training rows -> shared bucket). Selection rule declared before results: lowest pooled MAE
  per target among ML candidates, tie-break fewer features. Paired day bootstrap (2000 resamples) over all fold days.
- Candidates: seasonal_naive_lag, f1_reference_baseline, gbt_f2recipe (f1 features + weather, train >= 2025-04),
  gbt_f3core (lag m-4..m-2 profiles, station age, active-station count, season sin/cos), gbt_f3wx, gbt_f3wxhol.
- Honesty: folds 2026-04..09 are the opened f1 test months -> metric label marks them post-hoc; the final refit
  (ACTIVE_f3.json, live label F3_WALKFORWARD_SELECTED_FRESH_TEST_PENDING) has no fresh holdout until Oct 2026+ archives.
- Resources: one spark-client process per fold (local[2], 4g) with resume, after a single-process run was OOM-killed.
  Fold 2026-07 was killed once by a VM-wide OOM when it overlapped the HH:05 f1+f2 forecasters; heavy jobs must avoid :05.
- Serving: f3 is served next to f1 (ACTIVE.json unchanged) like f2: forecaster-f3 issues at HH:08 (FORECAST_OFFSET_S=480)
  so its Spark driver/executor does not peak together with f1/f2; dashboard MODEL_VARIANT=f3 on 127.0.0.1:18504 reads
  walk-forward metrics (split 'walkforward') and aggregated walk-forward predictions from PostgreSQL.

## ADR-016 — Holdout Oktober 2026 ditambahkan setelah pembekuan (2026-11-17)

- Keputusan: arsip `JC-202610-citibike-tripdata.zip` (4.599.971 byte, etag 32000f83…) ditambahkan ke `manifests/jc_archives_frozen.json` dan `jc_full.months` sebagai **holdout** `2026-10-01 … 2026-11-01`.
- Protokol beku tidak diubah: referensi Jan–Mar 2025, latih Apr–Dec 2025, validasi Jan–Mar 2026, tes Apr–Sep 2026. Baris Oktober berlabel `split = outside` dan tidak ikut fit apa pun.
- Oktober 2026 tidak pernah dipakai untuk memilih model. Ia dipakai sebagai satu fold walk-forward tambahan (`2026-10`) yang melatih ulang kandidat dengan data s.d. Sep 2026 dan menilai hasilnya sekali saja.
- Hasil fold ini dilaporkan terpisah dari 12 fold seleksi; seleksi model tidak diulang.
- Alasan: menyediakan evaluasi out-of-sample yang belum pernah dilihat untuk klaim paper (konferensi).
- Dampak: `config_sha256` dan `frozen_manifest_sha256` berubah untuk run baru; artefak lama tetap merujuk hash lama.

### Addendum ADR-016 (2026-11-17): cuaca Oktober
- Chunk Open-Meteo historis 2026-10-02..2026-11-01 (744 jam, tanpa gap, tanpa nilai kosong) ditambahkan ke manifest cuaca di HDFS lewat `make weather-append` (`src/citibike/ingest/weather_append.py`). Chunk lama tidak diambil ulang. Run manifest: `20261117T030858Z_weather_append_jc_full`.
- `configs/external_features.json` `fetch_end_utc_date` tetap 2026-10-01 (catatan: rentang efektif sekarang sampai 2026-11-01 melalui manifest).
- Hasil holdout (satu fold, 31 hari, n=57.288 station-hour): lihat `evidence/runs/20261117T032233Z_walkforward_holdout_jc_full/walkforward_holdout.json`.

## ADR-017 — Eksperimen f3b: fitur jaringan (pre-registered 2026-11-17, sebelum ada hasil)

- Hipotesis: perluasan jaringan (53 → 77 stasiun, Agu–Des 2025) mengubah level trip. Model dengan jumlah stasiun aktif dan umur stasiun dapat menangkapnya.
- Kandidat baru: `gbt_f2recipe_net` = `gbt_f2recipe` + `n_stations_month` + `station_age_months` (kedua kolom sudah ada di gold/features_f3, tanpa build baru).
- Protokol: 12 fold walk-forward yang sama (2025-10..2026-09), fit ulang tiap bulan, pemilihan lewat `summarize` dengan aturan ADR-015 (MAE pooled terendah).
- Keputusan (ditetapkan sekarang): `gbt_f2recipe_net` diadopsi hanya jika (a) MAE pooled lebih rendah dari `gbt_f2recipe` untuk keberangkatan DAN kedatangan, dan (b) selang bootstrap 95% dari selisih berpasangan seluruhnya di bawah nol. Jika tidak, resep `gbt_f2recipe` dipertahankan.
- Holdout Oktober 2026 dilaporkan terpisah dan tidak dipakai untuk memilih.
- Fitur tetangga (jarak 400 m, stasiun baru di sekitar, baseline tetangga) ditunda: sumber koordinat stasiun untuk perhitungan jarak belum diverifikasi, dan akan menjadi ADR-018 terpisah.
- Catatan: `summarize` akan menulis ulang manifest seleksi; ACTIVE_f3 tidak berubah sampai `final` dijalankan secara sadar.

### Addendum ADR-017 (2026-11-17) — hasil: tidak diadopsi

- Run `20261117T161815Z_walkforward_summarize_jc_full` (commit 12fc21b, aturan adopsi kini dijalankan oleh `summarize`, sebelumnya hanya MAE terendah sehingga manifest sempat menunjuk `gbt_f2recipe_net`).
- Keberangkatan: MAE 0,6647 vs 0,6682; selisih −0,0035 (−0,5%), CI 95% [−0,0058; −0,0011], 364 hari → lolos.
- Kedatangan: MAE 0,6568 vs 0,6570; selisih −0,0002, CI 95% [−0,0029; +0,0025], 365 hari → tidak lolos (CI mencakup 0).
- Keputusan sesuai pre-registrasi: `gbt_f2recipe` dipertahankan untuk kedua target; `walkforward_manifest_f3.json` kini memilih `gbt_f2recipe`. Holdout Oktober 2026 (dilaporkan terpisah) juga tidak mendukung jaringan.
- ACTIVE_f3 tidak berubah dan tidak perlu `final` ulang: resep terpilih sama dengan yang sudah di-fit.

## ADR-018 — Batas baris uji dijangkarkan ke akhir bulan fold (2026-11-17)

- Masalah: label keberangkatan di `build_gold` menandai `partial_tail` terhadap `end_utc` (batas akhir dataset). Menambah Oktober 2026 menggeser batas itu, sehingga 30 September (77 stasiun × 24 jam = 1.848 baris) berubah dari tidak lengkap menjadi lengkap, dan baris uji fold 2026-09 berubah dari 53.592 menjadi 55.440 (keberangkatan). Kedatangan tidak terpengaruh (aturan kedatangan hanya di awal arsip).
- Keputusan: baris uji keberangkatan fold `m` hanya mengambil jam < (awal bulan berikutnya, zona lokal, dikurangi `extreme_duration_seconds`). Batas ini tidak bergantung pada akhir dataset, sehingga menambah bulan baru tidak mengubah baris uji fold lama.
- Pelatihan tidak diubah. Label 30 September yang lengkap dipakai untuk melatih fold yang lebih baru (termasuk holdout dan refit final), karena itu label yang benar.
- Pengaman: `configs/walkforward_expected_test_rows_f3.json` berisi jumlah baris uji per fold dari ringkasan beku (`20261102T173744Z`). Stage `summarize` berhenti jika jumlah baris berbeda.
- Verifikasi: setelah perubahan, baris uji 2026-09 keberangkatan harus 53.592 dan kedatangan 55.440; holdout 2026-10 tetap 57.288.
- Untuk setiap bulan baru: tambahkan entri acuan baru hanya dari hasil yang sudah dibekukan, bukan dari dataset yang diperbarui.

## ADR-019 — Pembanding statistik klasik: Poisson GLM dan SARIMAX (pre-registered 2026-11-17, sebelum ada hasil)

- Tujuan: paper perlu pembanding yang biasa diminta reviewer untuk data hitungan per jam. Keduanya **hanya pembanding**: tidak ikut seleksi (kolam seleksi tetap kandidat GBT, aturan ADR-015/017 tidak berubah) dan tidak dipakai live.
- `glm_poisson_f2recipe`: Spark `GeneralizedLinearRegression` family Poisson, link log, `regParam` 1e-3 (L2, agar kategori tanpa data tetap teridentifikasi), `maxIter` 50. Fitur = informasi yang sama dengan `gbt_f2recipe`: one-hot stasiun (encoder per fold, bucket unseen), one-hot hour-of-week (168), log1p(`baseline_<t>`), log1p(`ref_<t>_station_f`), 9 variabel cuaca. Data latih sama (mulai 2025-04, bulan < m).
- `sarimax_s24_8w`: per stasiun × target × fold, statsmodels SARIMAX(1,0,1)×(1,0,1,24) dengan konstanta, dilatih pada 8 minggu terakhir sebelum awal bulan fold (jam tanpa label lengkap = NaN, ditangani Kalman filter). Exog: 9 variabel cuaca (distandardisasi dengan rata-rata/simpangan jendela latih), `is_weekend`, sin/cos mingguan (k = 1, 2). Prediksi = ramalan multi-langkah untuk seluruh jam bulan fold tanpa memperbarui dengan aktual bulan itu (sama dengan informasi yang dipakai GBT), dipotong di 0.
- Fallback SARIMAX (dihitung dan dilaporkan): jika stasiun punya < 336 jam berlabel di jendela latih, fit gagal, atau ramalan tidak finite, baris tersebut memakai prediksi `f1_reference_baseline`.
- Baris uji identik dengan `gbt_f2recipe` per fold/target (pengaman jumlah baris ADR-018 tetap berlaku). Dinilai pada 12 fold dan holdout Oktober 2026.
- Pelaporan: MAE/RMSE pooled, per fold, per musim, dan bootstrap hari berpasangan terhadap model terpilih. Hasil dilaporkan apa adanya, termasuk jika pembanding lebih baik dari GBT; jika itu terjadi, keputusan model live dibahas sebagai ADR baru, bukan diubah diam-diam.
- Dependensi: statsmodels 0.14.4 dipasang di `~/citibike/pylibs` di server (di luar image dan repo), hanya dimuat oleh skrip SARIMAX. Image layanan live tidak diubah.

### Addendum ADR-019 (2026-11-18) — hasil pembanding

- Run: SARIMAX `20261117T164651Z_sarimax_walkforward_jc_full`, summarize `20261118T152533Z_walkforward_summarize_jc_full`, holdout `20261118T152554Z_walkforward_holdout_jc_full`. Model terpilih tetap `gbt_f2recipe` untuk kedua target (pembanding tidak ikut seleksi).
- Koreksi sebelum hasil dibaca: summarize pertama gagal (`candidates scored on different row counts`). GLM keberangkatan dievaluasi dengan potongan ADR-018 per fold sehingga kehilangan 24 jam terakhir tiap bulan (mis. 2025-10: 46.080 vs 47.616 baris), padahal set uji beku hanya memotong ekor di 2026-09. Perbaikan e0eea49: kandidat yang ditambahkan setelah fold dinilai memakai persis baris uji `gbt_f2recipe` yang sudah ada. Baris GLM keberangkatan (685.732) dihapus dan dinilai ulang. Tabel lama disimpan di `gold/predictions_walkforward_f3_bak_20261118T152042Z`. Kedatangan dan SARIMAX tidak terdampak.
- Walk-forward 12 fold, MAE pooled (keberangkatan / kedatangan): GBT 0,6682 / 0,6570; Poisson GLM 0,7093 / 0,7005; SARIMAX 0,7184 / 0,7008; seasonal naive 0,7777 / 0,7693; baseline F1 0,8315 / 0,8219.
- Bootstrap hari berpasangan (GBT − pembanding): vs GLM −0,0411 [−0,0502; −0,0317] (keberangkatan, 364 hari) dan −0,0435 [−0,0518; −0,0345] (kedatangan, 365 hari). Vs SARIMAX −0,0502 [−0,0621; −0,0382] dan −0,0438 [−0,0550; −0,0320]. GBT lebih baik secara nyata pada kedua target.
- Per musim: pada musim dingin (DJF) kedua pembanding lebih baik dari GBT. Keberangkatan: SARIMAX 0,4963, GLM 0,5176, GBT 0,5529. Kedatangan: SARIMAX 0,4688, GLM 0,5092, GBT 0,5363. Pada MAM, JJA, dan SON, GBT lebih baik. Dilaporkan apa adanya. Keputusan model live tidak diubah karena aturan pre-registrasi memakai MAE pooled. Model musiman atau ensemble untuk musim dingin bisa menjadi ADR baru.
- Holdout Oktober 2026 (31 hari, 57.288 baris per target), selisih MAE pembanding − GBT: GLM +0,0541 [+0,0478; +0,0623] / +0,0567 [+0,0493; +0,0653]; SARIMAX +0,1031 [+0,0854; +0,1214] / +0,0763 [+0,0588; +0,0943]. MAE: GLM 0,7579 / 0,7479; SARIMAX 0,8068 / 0,7676.
- SARIMAX: 1.416.176 baris, 23.760 baris (1,7%) memakai fallback baseline. Semua fallback karena `few_obs` (stasiun baru dengan < 336 jam berlabel di jendela), tidak ada fit gagal. Waktu total 63.456 detik (~17,6 jam) dengan 3 worker, rata-rata 90–104 detik per fit (2026-10 keberangkatan 162 detik), lebih lambat dari probe (~63 detik per fit) karena worker berbagi CPU.

## ADR-020 — Pulihkan streaming bda dengan checkpoint yang ada (2026-12-14)

- Spark meminta offset Kafka 90636, sedangkan offset tertua yang masih tersedia adalah 90714. Collector masih menerbitkan 78 observasi per poll, HDFS keluar dari safe mode, dan PostgreSQL memakai UTC. PostgreSQL berhenti di 2026-12-02 07:59:06 UTC sebelum pemulihan.
- Compose menjalankan streaming dengan kebijakan `continue`; Spark melanjutkan dari offset yang masih disimpan Kafka dan mencatat peringatan atas offset yang hilang. CLI langsung tetap ketat, dan Compose dapat menggunakan `STREAM_KAFKA_DATA_LOSS=fail` untuk audit yang mensyaratkan kesinambungan penuh.
- Pilihan mempertahankan checkpoint, state watermark, nomor batch dan jalur sink. Membuat checkpoint baru berisiko memulai nomor batch dari nol pada sink yang sudah memuat data. Pemulihan live tidak mengisi ulang offset yang keluar dari retensi; arsip mentah dan sink lama dipertahankan.
- Dashboard menampilkan waktu observasi UTC yang dibaca dari PostgreSQL, terpisah dari waktu render. Cache live 20 detik dan refresh fragmen 60 detik tetap berlaku. Waktu lokal pada grafik memakai America/New_York.
- Uji README dijalankan pada namespace `jc_smoke` yang kosong di bda dengan infrastruktur proyek yang sudah ada. Hasil ilmiah `jc_full` berasal dari eksperimen historis yang terdokumentasi. Deployment tetap pada akses kampus yang sudah diotorisasi.

Bukti ada di `evidence/runs/20261214T094500Z_bda_live_recovery/`.

## ADR-021 — Reproduksi native Linux dan paket pengumpulan (2026-12-14)

- Driver Spark sekali-jalan memakai grup pemilik checkout untuk menulis keluaran batch. Proses aplikasi dan infrastruktur tetap memakai identitas kontainernya. Direktori keluaran disiapkan dengan setgid sehingga hasil percobaan dapat tetap dikelola oleh grup proyek.
- Jalur f1 diekspor dengan versi registry model dari HDFS. Transaksi serving tetap atomik dan versi f3 produksi tidak diganti oleh uji smoke.
- Paket source code berasal dari daftar file sumber yang dikomit dan tidak membawa kredensial, direktori runtime atau bundel data. Hasil ilmiah penuh memakai bukti eksperimen tersimpan. Uji jalan ulang pada bda memakai data nyata Januari 2025 pada mode smoke.
- Sesi memakai kredensial migrasi lagi untuk uji push sesuai instruksi pengguna. Pengujian dry-run diterima saat HEAD masih sama dengan origin, sehingga hasil push commit baru tetap memerlukan verifikasi terpisah.

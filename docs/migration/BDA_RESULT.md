# Hasil migrasi bda (otomatis, scripts/migrate/bda_autorun.sh)

Host: bda / x86_64. Commit: da1c0bb.

- 2026-12-01T03:58:43Z Kredensial PostgreSQL baru dibuat dan dashboard diikat ke antarmuka jaringan host
- 2026-12-01T04:02:53Z build image selesai dalam 4 menit: citibike/app:py3.12 citibike/hadoop:3.4.3 citibike/spark:3.5.9-j17
- 2026-12-01T04:03:53Z infra up, HDFS safe mode OFF
- 2026-12-01T04:52:44Z release bda-migration-20261201 diunduh ke /home/kelompok01/citibike/import/bda_20261201, SHA256 cocok (8.6G)
- 2026-12-01T12:36:47Z impor HDFS + pg_restore selesai: 677820 baris station_window, 814 forecast_runs
- 2026-12-01T12:38:05Z apps jalan sejak 2026-12-01T12:38:03Z: collector, streaming, forecaster-f3, web-f3
- 2026-12-01T12:38:39Z make health: failed_checks=0
- 2026-12-01T12:38:39Z dashboard 127.0.0.1:18504 -> HTTP 200
- 2026-12-01T12:38:39Z stasiun segar (data bda, <10 menit): 77 (harapan ±76/78)
- 2026-12-01T12:38:39Z forecast f3 pertama di bda: 2026-12-01 12:38:07.931326+00 target 2026-12-01 13:00:00+00 rows 80 OK
- 2026-12-01T12:38:39Z container: citibike-jc-full-forecaster-f3-1=Up 34 seconds citibike-jc-full-web-f3-1=Up 34 seconds citibike-jc-full-collector-1=Up 35 seconds citibike-jc-full-streaming-1=Up 35 seconds citibike-infra-spark-worker-1=Up 9 hours citibike-infra-datanode-1=Up 9 hours (healthy) citibike-infra-postgres-1=Up 9 hours (healthy) citibike-infra-spark-master-1=Up 9 hours (healthy) citibike-infra-kafka-1=Up 9 hours (healthy) citibike-infra-namenode-1=Up 9 hours (healthy)
- 2026-12-01T12:38:39Z **SELESAI: semua verifikasi lolos.**

## Catatan pelaksanaan

- Run berlangsung dari 2026-12-01 03:58:37 UTC hingga 12:38:39 UTC. Skrip keluar dengan kode `0` pada percobaan pertama. GitHub Release sempat kurang 10 aset. Skrip menunggu hingga semua 27 aset tersedia.
- Docker Engine `29.10.1` dan Compose `5.8.1` terpasang dari repositori resmi Docker. Layanan Docker aktif dan diaktifkan saat boot. `hello-world` berhasil melalui grup `docker`, yang beranggotakan `kelompok01`. Make, tmux, curl, dan ca-certificates tersedia.
- Repo berada pada commit `da1c0bb970ccb288a57ade2181be3db23deff7a3`. Clone menggunakan helper kredensial sementara. URL origin tercatat sebagai `https://github.com/PannnTastic/CitiBikeJC.git`.
- UFW aktif dan aturan `18504/tcp` sudah tersedia untuk IPv4 dan IPv6. Dashboard di `http://10.64.25.247:18504/` merespons HTTP 200 saat diuji dari bda. Jangkauan dari perangkat lain di Wi-Fi kampus belum diuji.
- Keempat kontainer aplikasi berstatus `running` dengan nol restart dan kebijakan `unless-stopped` saat diperiksa.
- Manifest mencatat ekspor annarbor pada `2026-12-01T03:02:43Z`, commit `3be49e05ec3ed15da29bd39e0ed114ee57bc53ba`. Waktu berhenti collector annarbor belum terverifikasi.
- `evidence/vm_downtime.tsv` mencatat awal fase apps-up pada `2026-12-01T12:38:03Z`. Docker mencatat collector bda mulai pada `2026-12-01T12:38:04.205062397Z`.
- Aturan sudo sementara `/etc/sudoers.d/90-codex-migrasi` telah dihapus dan keberadaan filenya diperiksa setelah penghapusan.

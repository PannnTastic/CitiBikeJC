# Blockers

Append each actual blocker using templates/BLOCKER_TEMPLATE.md. Keep resolved entries and
link the evidence showing their resolution. Redact secrets from logs.

---

## BLK-001 — Cloudflare short-lived SSH certificate rejected by annarbor

First seen / last updated: 2026-10-31T10:24Z / 2026-10-31T10:26Z
Phase / run ID / owner: 1 / (interactive inspection) / agent
Severity: P2 | Status: RESOLVED
Requirement or gate affected: G1 (access to runtime host)

Symptom: `ssh annarbor.ai-vnv.net` (ProxyCommand cloudflared) → `Permission denied (publickey,password,keyboard-interactive)`.
Evidence: `~/.cloudflared/annarbor...-cf_key-cert.pub` had expired (valid 2026-10-12T20:26–20:30); after
`cloudflared access ssh-gen` a fresh cert (17:25–17:29 local) was offered and still rejected. Cert principal is
`alfanalfian622`, login user is `alfan` — server likely has no principal mapping. (Hypothesis, not verified server-side.)
Options: A) ask admin to map principal (touches shared server config — not done); B) use the user's existing
personal key `~/.ssh/id_ed25519`, already authorised for `alfan`.
Resolution: B. `ssh -o IdentityFile=~/.ssh/id_ed25519 -o CertificateFile=none annarbor.ai-vnv.net` → `CONNECTED annarbor alfan`.
Residual: scripts/sync_annarbor.sh hard-codes these options. Resolved at 2026-10-31T10:26Z.

## BLK-002 — annarbor is a shared macOS (arm64) host without Docker/Java; user has sudo

First seen: 2026-10-31T10:26Z | Phase 1 | Severity: P1 | Status: RESOLVED (ADR-002)
Symptom: plan assumes Linux container/VM + Docker Compose. Inspection (evidence/runs/20261031T104421Z_doctor):
macOS 27.0.1, Apple M4 10 cores, 24 GiB RAM, ~249 GiB free; `docker`/`java` not found; Docker.app present but
never set up (no privileged helper, no docker.sock); /opt/homebrew owned by another user; another user active at console.
Impact: no container runtime → G1/G3 blocked. Any sudo/system change would affect other lab users.
Options: A) Colima/Lima VM installed user-locally (no sudo); B) Docker Desktop (needs admin helper install = system
change); C) native tarballs on macOS (deviates from Compose, weaker reproducibility).
Decision: user chose A with budget 4 vCPU / 10 GiB / 40 GiB (2026-10-31). No sudo used at any point.
Validation: `docker run alpine` in VM → aarch64, 4 CPU, 9.9 GiB, 40 GiB /var/lib/docker; health 9/9 PASS
(evidence/runs/20261031T105051Z_health_jc_smoke). Resolved at 2026-10-31T10:51Z.

## BLK-003 — Official apache/hadoop images are amd64-only

First seen: 2026-10-31T10:38Z | Phase 1 | Severity: P2 | Status: RESOLVED (ADR-003)
Symptom: Docker Hub tags apache/hadoop 3.4.x/3.5.0 list only `amd64`. Running them would need QEMU emulation
(plan: do not default to amd64 emulation without measured reason).
Resolution: build `citibike/hadoop:3.4.3` from `eclipse-temurin:17-jre-noble` (arm64) + official
`hadoop-3.4.3-aarch64.tar.gz` (SHA-512 checked against Apache .sha512 in the Dockerfile; 3.4.2 aarch64 tarball does not exist).
Validation: build exit 0 (evidence/runs/20261031T104632Z_build_images); NameNode/DataNode healthy, HDFS write/read PASS.

## BLK-004 — Lima forwarded VM DNS port to `*:53` on the shared host

First seen: 2026-10-31T10:44Z | Phase 1 | Severity: P2 | Status: RESOLVED
Symptom: doctor showed `limactl *:53` (IPv6, all interfaces) on annarbor — VM dnsmasq auto-forwarded.
Impact: an unneeded listener reachable beyond loopback on a shared machine.
Resolution: user-local `~/.colima/_lima/_config/override.yaml`: ignore guest port 53; force all other forwards
to hostIP 127.0.0.1; VM restarted (empty at the time).
Validation: after restart only `limactl 127.0.0.1:<port>`; test container `-p 18999` bound `127.0.0.1:18999`,
request via LAN IP 192.168.8.4 refused (curl rc=7). Resolved at 2026-10-31T10:47Z.

## BLK-005 — Code upload over `tar | ssh` intermittently stalled (Windows msys + cloudflared ProxyCommand)

First seen: 2026-10-31T10:51Z | Phase 2-10 tooling | Severity: P2 | Status: RESOLVED (ADR-006)
Symptom: `tar -cf - … | ssh annarbor 'tar -xf -'` hung indefinitely (3 occurrences); remote `tar -xf -` waited for data.
`ssh … 'wc -c' < file` succeeded repeatedly while `cat > file` with the same input hung in some attempts → stall inside
the data channel of the cloudflared-proxied session, intermittent; root cause on the proxy path not proven.
Attempts: A) tar file + stdin redirect with remote sha256 verification and up to 4 retries (worked, kept as fallback in
scripts/sync_annarbor.sh); B) user proposed git: code goes laptop → GitHub (private PannnTastic/CitiBikeJC) → annarbor
via repo-scoped deploy key; only short commands go through the tunnel.
Validation: annarbor `git pull --ff-only` and `scripts/server_git.sh publish` working (commits 155e9c2…).
Residual: tunnel itself remains intermittent for long-lived data streams; long jobs run detached (scripts/remote_bg.sh).

## BLK-006 — GBFS station flags arrived as 1/0 and were read as NULL booleans by the stream parser

First seen: 2026-10-31T11:49Z | Phase 10/12 | Severity: P2 | Status: RESOLVED
Symptom: dashboard priority list empty; `station_latest.is_installed` NULL for all 78 stations although GBFS reports 1.
Diagnosis: provider sends is_installed/is_renting/is_returning as integers; Spark `from_json` with BooleanType yields NULL.
Fix: collector normalises 0/1/true/false → boolean, anything else → NULL (never guessed); collector restarted.
Validation: after next poll 77/78 installed and renting (1 station genuinely not installed); AppTest priority table 10 rows.
Evidence: commit 9899e25; evidence/runs/*_apps_up_jc_smoke; window/latest audit run.

## BLK-007 — JC archives contain only trips that START at JC/HB stations (arrivals from NYC origins absent)

First seen: 2026-10-31T11:01Z | Phase 2/5 | Severity: P2 | Status: ACCEPTED_LIMITATION (ADR-009; accepted by user 2026-10-31)
Evidence: pilot profile — start_station_id classes only JC/HB in both JC-202501 and JC-202609; end IDs include NYC-style
numeric IDs (142 / 274 rows) and empty (132 / 333).
Impact: JC arrival labels count only arrivals of trips recorded in the JC- archives; arrivals at JC stations from trips that
started in NYC (if any) are not observed. Departure labels are complete for trips starting at JC stations.
Not fixed by downloading NYC archives: that would change the declared dataset (scope decision for the user).

## BLK-008 — Dashboard maps rendered as empty cartesian axes in the browser

First seen: 2026-10-31T13:14Z (user screenshot) | Phase 12 / J09 | Severity: P2 | Status: RESOLVED
Symptom: map panels showed axes −3000…3000 without tiles or stations. AppTest passed because it does not execute plotly.js.
Diagnosis (verified): Streamlit 1.40's bundled plotly.js contains `scattermapbox` (3 refs) and no `scattermap` trace type
(0 refs); plotly.py 5.24 `px.scatter_map` emits `scattermap` → unknown trace → empty cartesian plot.
Fix: `px.scatter_mapbox` / `go.Scattermapbox` with mapbox styles (open-street-map / carto, no token).
Validation: headless Chromium (Playwright) screenshots evidence/screenshots/jc_full_*.png — 2 Mapbox GL canvases,
OSM tiles + stations visible (20261031T132121Z, 20261031T132357Z_web_screenshot_jc_full).
Lesson: J09 now requires a real-browser screenshot (make web-screenshot), not only AppTest.

## BLK-009 — "Next full hour" panel showed the forecast of the hour already in progress

First seen: 2026-10-31T13:22Z (own screenshot review) | Phase 11/12 / J08 | Severity: P2 | Status: RESOLVED
Symptom: at 09:21 EDT the banner showed target 09:00–10:00 although the 10:00 forecast had been issued at 09:05.
Cause: query picked the earliest forecast whose target_end > now (ascending order).
Fix: pick the latest issued target (descending); if it has already started, label it explicitly as current-hour forecast.
Validation: screenshot after fix shows target 10:00–11:00 EDT generated 09:05 EDT at 09:24 EDT.

## RESOLVED 2026-11-24 — Live map mati ~4,5 hari (disk Docker VM penuh → HDFS safe mode)
- Gejala: semua titik di live map abu-abu ("Tidak aktif / data lama"). `station_latest.max(observed_at_utc)` berhenti di 2026-11-19 14:00 UTC.
- Penyebab: disk Docker VM Colima (`/var/lib/docker`, 40 GB) penuh (sisa 22 MB), terutama karena 45 image dangling sisa build. NameNode masuk safe mode ("Resources are low on NN"). Streaming gagal membuat checkpoint dan restart 6.660 kali. Collector juga gagal mengunggah arsip mentah per jam (HTTP 403).
- Perbaikan: (1) `docker image prune` (hanya image dangling, 3,7 GB), disk turun jadi 65%. (2) `hdfs dfsadmin -safemode leave`. Collector lalu mengunggah antrean arsipnya. (3) Batch streaming yang sudah direncanakan (200k offset) terkena OOM (exit 137) di driver 768m. Fix 3be49e0 menurunkan `maxOffsetsPerTrigger` ke 20k (bisa diatur). Batch tertunda diselesaikan dengan override memori sementara (driver 2g, limit 3g, di luar repo), lalu setelan dikembalikan normal via `make apps-up SERVICES=streaming`.
- Verifikasi: 78/78 stasiun segar (< 10 menit) pukul 02:41 UTC. Batch normal 78 baris. Restart 0. AppTest web-f3: tidak ada exception, "Stasiun aktif 76 / 78".
- Data: tidak ada data yang hilang. Kafka masih menyimpan antrean dan streaming memprosesnya ulang. `station_window` untuk 19–24 Nov terisi dari replay.
- Belum ada: peringatan otomatis untuk disk VM atau HDFS safe mode. Image di VM yang bukan milik CitiBike (carla-macvnv-client, occl-pomdp-client, playwright, ±4 GB) tidak disentuh.

## BLK-010 — Offset Kafka kedaluwarsa membuat streaming bda restart berulang

Ditemukan 2026-12-14 09:45 UTC. Severity P1. PostgreSQL terakhir mencatat observasi 2 Desember, sementara collector masih menerbitkan 78 observasi per poll. Spark meminta offset 90636 di bawah offset tertua 90714, lalu berhenti dengan `OffsetOutOfRangeException`. Docker telah mencatat 2.801 restart saat pemeriksaan.

Perbaikan mengikuti ADR-020 dengan mempertahankan checkpoint dan melanjutkan dari offset Kafka yang tersedia. Catatan boot menunjukkan host mati dari 2 Desember 08:01:00 UTC hingga 11 Desember 23:32:13 UTC. Kemacetan yang terukur setelah nyala ulang berasal dari offset yang sudah tidak tersedia; waktu persis Kafka menghapus segmen tersebut belum terverifikasi. Data yang sudah keluar dari retensi Kafka belum dipulihkan. Diagnosis dan hasil pemantauan tersimpan di `evidence/runs/20261214T094500Z_bda_live_recovery/`.

## BLK-011 — Clean start gagal menulis file host dan mengekspor f1

Ditemukan 2026-12-14 pada namespace kosong `jc_smoke`. Status diselesaikan melalui perbaikan kode dan pengujian ulang. User `spark` dalam kontainer tidak dapat membuat `data/raw` pada Docker native bda. Hak tulis diberikan lewat grup pengguna proyek ke driver sekali-jalan, dengan direktori output setgid. Uji juga menemukan variabel `mv` yang belum diinisialisasi saat transaksi ekspor f1 mengisi registry. Nilainya kini diambil dari registry HDFS yang sedang diekspor. Log percobaan awal dan pengulangan ada di `evidence/runs/20261214T094500Z_bda_live_recovery/clean-smoke.log`.

## BLK-012 — Bukti pengumpulan mata kuliah perlu tindakan anggota tim

Video dengan kedua mahasiswa tampil, kontribusi aktual yang dikonfirmasi anggota, dan verifikasi akses dashboard dari jaringan luar kampus belum tersedia. Dashboard saat ini diuji di bda dan terbatas pada jaringan yang diizinkan. Kode, laporan, dan screenshot dapat dikumpulkan secara terpisah. Ketentuan pengumpulan publik tetap perlu ditangani sesuai panduan dan otorisasi pengelola server.

## BLK-013 — Image browser lama tidak selesai diunduh dari MCR

Ditemukan 2026-12-14 pada pemeriksaan dashboard bda. Status diselesaikan. Pull image Playwright lama tidak menyelesaikan satu layer selama percobaan. Pemeriksaan beralih ke image verifikasi proyek dengan Chromium Headless Shell dari Debian, Playwright dan PyMuPDF. `make build-browser-check` dan `make web-screenshot MODE=jc_full WEB_SERVICE=web-f3` berhasil pada bda. Bukti ada pada run `20261214T101158Z_build_browser_check` dan `20261214T101537Z_web_screenshot_jc_full`.

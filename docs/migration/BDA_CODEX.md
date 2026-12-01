# Serah-terima migrasi annarbor → bda (untuk Codex di server bda)

Dokumen ini untuk agen Codex yang berjalan **di server `bda`**. Ia memindahkan sistem live Citi Bike Jersey City
(proyek akhir Ahmad Alfan Alfian Irfan 20230140021 & Nabil Nasruddin Al-Mutawakkil 20230140002) dari server
lama `annarbor` (macOS ARM + Colima) ke `bda` (Ubuntu x86_64, Docker native). Ditulis 2026-12-01.

Baca juga `CLAUDE.md` / `AGENTS.md`, `DECISIONS.md` (ADR terakhir), dan `BLOCKERS.md` sebelum mengubah apa pun.

## 1. Aturan keras (jangan dilanggar)

1. **Jangan pernah mencetak, meng-commit, atau mengirim isi `infra/.env`** (password PostgreSQL, CARTO_API_KEY) dan
   token GitHub. Token hanya di variabel shell `GH_TOKEN`, dibaca dengan `read -rs`.
2. **Jangan pernah** `docker compose down -v`, `docker volume rm`, atau `hdfs dfs -rm` pada data hasil impor.
3. **Jangan mengakali jaringan kampus.** SSH (22) dan Tailscale sengaja diblokir kampus: jangan pasang VPN/tunnel,
   jangan pindahkan sshd ke port lain. Port 18504 sudah dites tembus dari WiFi kampus (2026-12-01).
4. Dashboard default hanya `127.0.0.1`. **Hanya** setelah pengguna mengonfirmasi di percakapan ini bahwa dashboard
   boleh dibuka untuk jaringan kampus: set `WEB_BIND=0.0.0.0` di `infra/.env` dan `sudo ufw allow 18504/tcp`.
   Port lain (Kafka, PostgreSQL, HDFS, Spark) **tidak** pernah dibuka ke luar.
5. **Jangan melatih ulang model** (walk-forward/test-eval) dan jangan mengubah `models/ACTIVE*.json`. Model akhir =
   `gbt_f2recipe` (ACTIVE_f3.json) dari annarbor; tugas ini hanya memindahkan, bukan mengubah hasil.
6. Tidak ada data/angka/hasil karangan. Setiap klaim "berhasil" harus didukung output perintah.
7. `sudo` hanya untuk instal paket Docker/make dan `ufw`; minta pengguna mengetik password-nya.
8. Token GitHub bersifat **read-only** → jangan `git push`. Catat hasil di `docs/migration/BDA_RESULT.md`
   (lokal di bda); pengguna akan meneruskannya ke Claude di laptop.

## 2. Kondisi bda (diukur 2026-12-01)

| | |
|---|---|
| OS / arsitektur | Ubuntu 24.04.5, **x86_64** (annarbor = arm64 → image harus di-build ulang) |
| CPU / RAM / swap | 4 vCPU (QEMU), 7,8 GiB, swap 4 GiB |
| Disk | 63 GB, ±51 GB kosong |
| IP | `10.64.25.247` (ens18), user `kelompok01` (grup sudo) |
| Firewall | ufw aktif, default deny incoming, 22 diizinkan (tapi diblokir jaringan kampus) |
| Internet keluar | GBFS, S3 tripdata, Open-Meteo, Docker Hub, GitHub, PyPI, archive.apache.org = OK; `*.tailscale.com` diblokir DNS |
| Belum ada | docker, docker compose, make |

Kebutuhan stack live di annarbor ±5 GB RAM (spark-worker ±1,3 GB, streaming ±1,0 GB, datanode, kafka, namenode,
postgres, web, collector). Muat di 7,8 GiB tanpa VM.

## 3. Data yang dipindahkan

GitHub Release **private** `bda-migration-20261201` di repo `PannnTastic/CitiBikeJC`, dibuat oleh
`scripts/migrate/export_bundle.sh` di annarbor:

- `hdfs__<unit>.tar` (dipotong `.part_aa`, `.part_ab`, … bila > 1,9 GiB): isi HDFS
  `/citibike/jersey_city_only/jc_full/{bronze/*,silver/*,gold/*,models,manifests,quarantine}`, total ±8 GB.
  **Tidak** termasuk `checkpoints` (streaming mulai baru) dan folder backup `*_bak_*`/`*.bak-*`.
- `pg_citibike_jc_full.dump`: `pg_dump -Fc -n citibike_jc_full --no-owner --no-privileges` (tanpa password role).
- `MANIFEST.txt` (asal, waktu, commit, ukuran HDFS) dan `SHA256SUMS`.

Celah data live: annarbor berhenti mengoleksi GBFS setelah ekspor; bda mulai mengoleksi setelah apps-up.
Catat kedua waktu (UTC) di `evidence/vm_downtime.tsv` dan `BDA_RESULT.md` — GBFS tidak punya riwayat, celah ini permanen.

## 4. Langkah

Jalankan dari `~/citibike/ProyekAkhir_20230140021_20230140002` kecuali disebut lain. Setelah tiap langkah, cek output.

### 4.0 Docker + make (pengguna mengetik password sudo)
```bash
sudo apt-get update && sudo apt-get install -y ca-certificates curl make
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo $VERSION_CODENAME) stable" | sudo tee /etc/apt/sources.list.d/docker.list
sudo apt-get update && sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker && sudo usermod -aG docker $USER
```
Grup `docker` baru berlaku setelah logout/login (atau jalankan perintah docker lewat `sg docker -c '...'`).
Cek: `docker run --rm hello-world && docker compose version && make --version | head -1`.
Cek juga Maven Central (dipakai `make build` untuk jar Spark): `curl -sI https://repo1.maven.org/maven2/ | head -1`.

### 4.1 env.sh (Makefile selalu men-source file ini)
```bash
mkdir -p ~/citibike ~/citibike/logs
printf '%s\n' '# CitiBike JC env (bda: Linux, docker native, tanpa Colima)' 'export PATH="$HOME/.local/bin:$PATH"' > ~/citibike/env.sh
```

### 4.2 Clone (token tidak masuk ke .git/config)
Pengguna membuat fine-grained PAT: repo `PannnTastic/CitiBikeJC` saja, *Contents: Read-only*, kedaluwarsa ≤ 7 hari.
```bash
read -rs GH_TOKEN; export GH_TOKEN      # pengguna paste token, tidak tampil
cd ~/citibike
git -c http.extraHeader="Authorization: Basic $(printf 'x-access-token:%s' "$GH_TOKEN" | base64 -w0)" \
    clone https://github.com/PannnTastic/CitiBikeJC.git ProyekAkhir_20230140021_20230140002
cd ProyekAkhir_20230140021_20230140002 && git log -1 --oneline
```

### 4.3 Secrets baru
```bash
make init-env                     # PROJECT_DIR + password PG baru (acak, tidak dicetak)
# opsional, hanya jika pengguna memberi key Carto BARU (key lama harus dirotasi):
#   read -rs K; printf 'CARTO_API_KEY=%s\n' "$K" >> infra/.env; unset K
# hanya setelah pengguna setuju dashboard dibuka ke jaringan kampus:
#   echo 'WEB_BIND=0.0.0.0' >> infra/.env
chmod 600 infra/.env
```

### 4.4 Build image (x86_64, ±15–40 menit)
```bash
make build && make build-app MODE=jc_full
docker images | grep citibike
```

### 4.5 Infra
```bash
make infra-up
docker compose -f infra/compose.infra.yaml --env-file infra/.env exec -T namenode hdfs dfsadmin -safemode get
```
Tunggu sampai `Safe mode is OFF` (biasanya < 1–2 menit).

### 4.6 Unduh + impor data
```bash
bash scripts/migrate/download_release.sh bda-migration-20261201 ~/citibike/import/bda_20261201
bash scripts/migrate/import_bundle.sh ~/citibike/import/bda_20261201
```
`import_bundle.sh` memverifikasi SHA256, menolak menimpa data yang sudah ada, memasukkan tiap unit ke HDFS,
lalu `pg_restore` skema `citibike_jc_full`. Tiga sink streaming sengaja diimpor dengan nama `*_annarbor`
(`bronze/gbfs_events_annarbor`, `silver/gbfs_annarbor`, `gold/windows_annarbor`): streaming baru di bda mulai dari
batch_id 0 dan akan menimpa `batch_id=N` lama / melewati tulisan karena `_spark_metadata` lama. Jangan pindahkan
kembali ke nama aslinya. Riwayat live annarbor tetap bisa dibaca dari folder `*_annarbor`.

### 4.7 Serving, topic, apps
```bash
make migrate MODE=jc_full          # role read-only citibike_web + grant (idempotent; migrasi yang sudah ada dilewati)
make hdfs-init MODE=jc_full        # idempotent
make kafka-topic MODE=jc_full
# streaming di bda mulai dengan checkpoint baru -> batch_id mulai lagi dari 0 dan akan menimpa baris
# stream_batches milik annarbor (kunci query_name,batch_id). Arsipkan dulu, SEKALI, sebelum apps-up:
docker compose -f infra/compose.infra.yaml --env-file infra/.env exec -T postgres psql -U citibike_admin -d citibike -v ON_ERROR_STOP=1 -c \
 "create table citibike_jc_full.stream_batches_annarbor as table citibike_jc_full.stream_batches; truncate citibike_jc_full.stream_batches;"
make apps-up MODE=jc_full SERVICES="collector streaming"
make apps-up-f3 MODE=jc_full       # forecaster-f3 (HH:08 UTC) + dashboard web-f3 :18504
```
Yang live di annarbor hanya: collector, streaming, forecaster-f3, web-f3. **Jangan** nyalakan `forecaster`/`web`
lama (f1), profil f2, atau `jc_smoke`.

### 4.8 Verifikasi (semua wajib, simpan outputnya)
```bash
make health MODE=jc_full                                   # harus failed_checks=0
docker ps --format '{{.Names}}\t{{.Status}}'                 # restart count stabil
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18504/   # 200
```
Setelah ±10 menit, stasiun segar (harus ±76 dari 78; 2 stasiun memang tidak terpasang menurut GBFS:
Port Liberte Ferry Terminal dan Grant Ave & MLK Dr):
```bash
docker compose -f infra/compose.infra.yaml --env-file infra/.env exec -T postgres psql -U citibike_admin -d citibike -Atc \
 "select count(*) filter (where is_installed and observed_at_utc > now()-interval '10 min'), count(*) from citibike_jc_full.station_latest"
```
Setelah lewat HH:08 UTC berikutnya, cek forecast baru (status harus sukses, target = jam berikutnya):
`... psql ... -Atc "select generated_at_utc, target_start_utc, n_rows, status from citibike_jc_full.forecast_runs order by generated_at_utc desc limit 3"`.
Jika WEB_BIND disetujui: `sudo ufw allow 18504/tcp`, lalu pengguna membuka `http://10.64.25.247:18504` dari laptop di WiFi kampus.

### 4.9 Catat hasil
Tulis `docs/migration/BDA_RESULT.md`: waktu mulai/selesai (UTC), commit, output ringkas tiap langkah 4.4–4.8,
masalah + perbaikannya, waktu collector bda mulai (`docker inspect -f '{{.State.StartedAt}}' citibike-jc-full-collector-1`).
Tambahkan baris `up` ke `evidence/vm_downtime.tsv` dengan catatan `bda collector start`. Jangan push.
Hapus token: `unset GH_TOKEN`. Hapus `~/citibike/import/` hanya setelah pengguna setuju.

## 5. Masalah yang pernah terjadi di annarbor (dan solusinya)

| Gejala | Penyebab | Solusi |
|---|---|---|
| Semua titik peta tidak aktif, streaming gagal tulis | HDFS **safe mode** karena disk Docker hampir penuh | Kosongkan disk (`docker image prune -f`, hapus file impor setelah sukses), lalu `hdfs dfsadmin -safemode leave` |
| Container streaming restart terus (exit 137) | OOM: micro-batch terlalu besar setelah lama mati | Sudah diperbaiki: `--max-offsets-per-trigger 20000` (default di `stream_job.py`). Jika masih OOM sesaat setelah start, biarkan beberapa restart; jangan naikkan batas memori tanpa cek `free -h` |
| `psql: role "root" does not exist` | psql tanpa `-U` | Selalu `-U citibike_admin -d citibike` |
| Forecast f3 gagal | Open-Meteo tidak terjangkau (job sengaja gagal, tanpa fallback) | Cek `curl https://api.open-meteo.com/v1/forecast` dan log `docker logs citibike-jc-full-forecaster-f3-1` |

Batas memori container ada di `infra/compose.*.yaml` (spark-worker 3,7 GB, streaming 1,4 GB, dst). Total limit > RAM fisik
tidak apa-apa (limit = batas atas, bukan reservasi), tapi jangan jalankan job batch Spark berat bersamaan dengan stack live.

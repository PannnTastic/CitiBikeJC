# Migrasi annarbor → bda: mode mandiri untuk Codex

Dokumen ini membuat Codex di server `bda` bisa menyelesaikan migrasi **tanpa diawasi**. Semua langkah ada di
`scripts/migrate/bda_autorun.sh` (bisa dilanjutkan kalau terputus). Tugas Codex: menjalankan script itu,
memperbaiki error hanya sesuai tabel di §4, dan menulis laporan. Detail latar belakang: `docs/migration/BDA_CODEX.md`.

---

## 1. Yang diketik PENGGUNA (sekali, ±1 menit) — sisanya semua Codex

Di console Proxmox `bda`, **4 perintah** saja:

```bash
# a) izinkan sudo tanpa password SEMENTARA (minta password sekali). Codex menghapusnya di akhir.
echo "$USER ALL=(ALL:ALL) NOPASSWD:ALL" | sudo tee /etc/sudoers.d/90-codex-migrasi >/dev/null && sudo chmod 440 /etc/sudoers.d/90-codex-migrasi

# b) token GitHub (fine-grained, hanya repo CitiBikeJC, Contents read) — paste, tidak tampil di layar
read -rs GH_TOKEN; export GH_TOKEN

# c) dashboard boleh dibuka ke jaringan kampus? 1 = ya (port 18504 dibuka di ufw), 0 = hanya lokal
export ALLOW_CAMPUS_DASHBOARD=1

# d) Codex di tmux (tetap jalan walau console Proxmox ditutup), tanpa sandbox supaya bisa sudo/docker/jaringan
tmux new -s migrasi
codex --sandbox danger-full-access --ask-for-approval never
```
Lalu paste prompt §2 ke Codex. Lepas dari tmux: `Ctrl+B` lalu `D`. Kembali melihat: `tmux attach -t migrasi`.

> Selama migrasi, user `kelompok01` (dan Codex) bisa sudo tanpa password. Itu sengaja dan sementara: langkah
> terakhir Codex menghapus `/etc/sudoers.d/90-codex-migrasi`. Kalau Codex berhenti di tengah, hapus sendiri:
> `sudo rm /etc/sudoers.d/90-codex-migrasi`.

---

## 2. Prompt untuk Codex (salin apa adanya)

> Kamu berjalan di server bda (Ubuntu 24.04 x86_64, user kelompok01, sudo tanpa password sementara).
> Variabel GH_TOKEN dan ALLOW_CAMPUS_DASHBOARD sudah di-export. JANGAN pernah mencetak GH_TOKEN atau isi infra/.env.
> Kerjakan migrasi proyek Citi Bike JC secara mandiri tanpa bertanya ke saya:
> 1. Instal Docker Engine + compose plugin dari repo apt resmi Docker, plus make, tmux, ca-certificates, curl;
>    `sudo systemctl enable --now docker`; `sudo usermod -aG docker $USER`. Mulai sekarang jalankan semua perintah
>    docker/make lewat `sg docker -c '...'` (grup baru belum aktif di sesi ini). Cek: `sg docker -c 'docker run --rm hello-world'`.
> 2. `mkdir -p ~/citibike && cd ~/citibike && git clone https://PannnTastic:$GH_TOKEN@github.com/PannnTastic/CitiBikeJC.git ProyekAkhir_20230140021_20230140002`,
>    lalu di folder itu `git remote set-url origin https://github.com/PannnTastic/CitiBikeJC.git` (token keluar dari .git/config).
> 3. Baca `docs/migration/BDA_AUTORUN.md` dan `docs/migration/BDA_CODEX.md` sampai habis. Patuhi semua aturan §3 BDA_AUTORUN.md.
> 4. Jika ALLOW_CAMPUS_DASHBOARD=1: `sudo ufw allow 18504/tcp` (hanya port itu).
> 5. Jalankan `sg docker -c 'bash scripts/migrate/bda_autorun.sh'` dari root repo. Tangani kegagalan HANYA sesuai tabel §4,
>    jalankan ulang setelah perbaikan (fase yang selesai dilewati). Script menunggu sendiri bila data di GitHub Release belum lengkap.
> 6. Berhenti ketika script exit 0 ATAU tabel §4 menyuruh berhenti. Apa pun hasilnya, langkah terakhir:
>    `sudo rm -f /etc/sudoers.d/90-codex-migrasi`, lalu lengkapi `docs/migration/BDA_RESULT.md` dan tampilkan isinya.

---

## 3. Aturan keras untuk Codex

1. **Jangan mencetak, menyalin, atau menyimpan** `GH_TOKEN` atau isi `infra/.env` ke mana pun (log, file, commit,
   output). Jangan jalankan `env`, `printenv`, `set`, atau `cat infra/.env`.
2. **Dilarang:** `docker compose down -v`, `docker volume rm/prune`, `docker system prune`, `hdfs dfs -rm` pada data
   hasil impor, `git push`, `sudo` untuk hal di luar langkah §2 (instal paket Docker, ufw 18504, hapus sudoers), memasang VPN/tunnel, membuka port selain 18504,
   mengubah `models/ACTIVE*.json`, menjalankan walk-forward/test-eval/retrain.
3. Jangan mengedit kode di `src/` atau file di `infra/` kecuali tabel §4 menyebutnya secara eksplisit.
4. Tidak ada hasil karangan: setiap baris di `BDA_RESULT.md` harus berasal dari output perintah nyata.
5. Jangan menghapus `~/citibike/import/` (bundel data) — pengguna yang memutuskan setelah membaca laporan.
6. Maksimal **3 kali** mencoba ulang untuk kegagalan yang sama. Setelah itu berhenti dan laporkan.

---

## 4. Tabel keputusan saat script gagal

Script keluar dengan kode berikut. Log lengkap: `~/citibike/logs/bda_autorun.log`. Penanda fase selesai:
`~/citibike/migration_state/` (jangan dihapus, kecuali baris tabel menyuruh).

| Exit | Fase | Penyebab umum | Tindakan Codex |
|---|---|---|---|
| 2 | preflight | docker butuh sudo / grup belum aktif | Pastikan script dijalankan lewat `sg docker -c '...'`; cek `getent group docker` memuat kelompok01. |
| 2 | preflight | `GH_TOKEN not exported` padahal sudah di-export (hilang di dalam `sg`) | Jalankan sebagai gantinya: `sudo --preserve-env=GH_TOKEN,ALLOW_CAMPUS_DASHBOARD -u $USER -g docker bash scripts/migrate/bda_autorun.sh` |
| 2 | preflight | `GH_TOKEN` tidak di-export / HTTP 404 | **Berhenti**, minta pengguna `read -rs GH_TOKEN; export GH_TOKEN` (token: repo CitiBikeJC, Contents read). |
| 2 | preflight | `no network to ...` | Ulangi sekali setelah 5 menit; jika masih gagal **berhenti** (mungkin diblokir kampus). |
| 2 | preflight | disk kurang | `docker image prune -f` (aman: hanya image tanpa tag), `docker builder prune -f`; ulangi. Jika tetap kurang, berhenti. |
| 3 | build | unduh jar Maven / Hadoop gagal (timeout) | Tunggu 5 menit, jalankan ulang script (maks 3x). |
| 3 | build | error kompilasi/paket di Dockerfile | **Berhenti**, laporkan 40 baris terakhir log. Jangan ubah Dockerfile. |
| 4 | infra | container tidak healthy | `docker compose -f infra/compose.infra.yaml --env-file infra/.env ps` + `logs --tail 80 <service>`; jika OOM/port bentrok laporkan dan berhenti; selain itu ulangi script sekali. |
| 4 | infra | HDFS safe mode | Cek `df -h`. Jika disk < 5 GB kosong: `docker image prune -f`, lalu `docker compose ... exec -T namenode hdfs dfsadmin -safemode leave`, ulangi script. Jika disk cukup, tunggu 5 menit lalu ulangi. |
| 5 | release | release belum lengkap (unggahan dari annarbor masih jalan) | Normal. Script menunggu sampai 240 menit. Jika habis, jalankan ulang script (maks 2x lagi), lalu berhenti dan laporkan. |
| 5 | download | checksum tidak cocok | Hapus HANYA file yang gagal di `~/citibike/import/bda_20261201/`, jalankan ulang (unduhan melewati file yang sudah benar). |
| 6 | import | `ABORT: ... already exists` | Fase impor sebelumnya terputus di tengah. **Berhenti** dan laporkan unit mana yang sudah ada (`hdfs dfs -ls` path itu). Jangan menghapus data HDFS. |
| 6 | import | `pg_restore` error | **Berhenti**, laporkan errornya. |
| 7 | apps | migrate/kafka-topic gagal | Pastikan infra up (`make health MODE=jc_full`), ulangi script sekali. |
| 7 | apps | apps-up gagal | `docker logs --tail 80 citibike-jc-full-<service>-1`, laporkan; ulangi sekali. |
| 8 | verify | stasiun segar < 70 | Cek `docker logs --tail 80 citibike-jc-full-collector-1` dan `...-streaming-1`. Streaming boleh restart beberapa kali di awal (OOM sesaat). Tunggu 10 menit lalu jalankan ulang script (fase verifikasi diulang). |
| 8 | verify | forecast f3 tidak muncul | `docker logs --tail 120 citibike-jc-full-forecaster-f3-1`. Jika Open-Meteo gagal: tunggu sampai HH:08 berikutnya, ulangi. Error lain: laporkan, berhenti. |
| 8 | verify | health check FAIL | Laporkan baris FAIL dari `~/citibike/migration_state/health.txt`; ulangi script sekali setelah 5 menit. |

Jika error tidak ada di tabel: **jangan improvisasi perubahan sistem**. Kumpulkan log yang relevan, tulis di
`BDA_RESULT.md`, berhenti.

---

## 5. Apa yang dilakukan `bda_autorun.sh` (urut, bisa dilanjutkan)

| Fase | Isi | Penanda |
|---|---|---|
| 0 preflight | docker tanpa sudo, compose, make, token bisa baca repo, jaringan (Maven, Apache, Docker Hub, GBFS, Open-Meteo), disk ≥ 30 GB | (selalu dijalankan) |
| 1 env | `~/citibike/env.sh`, `make init-env` (password baru), `WEB_BIND=0.0.0.0` bila `ALLOW_CAMPUS_DASHBOARD=1` | `env` |
| 2 build | `make build` + `make build-app MODE=jc_full` (x86_64, ±15–40 menit) | `build` |
| 3 infra | `make infra-up`, tunggu HDFS keluar safe mode | `infra` |
| 4 download | tunggu release `bda-migration-20261201` lengkap (cek tiap 5 menit, maks 240 menit), unduh, verifikasi SHA256 | `download` |
| 5 import | `import_bundle.sh`: HDFS (sink streaming → `*_annarbor`) + `pg_restore` skema `citibike_jc_full` | `import` |
| 6 apps | `make migrate`, `hdfs-init`, `kafka-topic`, arsip `stream_batches` → `stream_batches_annarbor`, collector + streaming + forecaster-f3 + web-f3 | `apps` |
| 7 verify | `make health` = 0 gagal, dashboard HTTP 200, ≥ 70 stasiun segar dari data bda, forecast f3 pertama tercatat | `verified` |

Hasil tiap fase ditambahkan otomatis ke `docs/migration/BDA_RESULT.md`.

## 6. Setelah selesai (untuk pengguna)

- Buka `http://10.64.25.247:18504` dari laptop di WiFi kampus (jika `ALLOW_CAMPUS_DASHBOARD=1` + ufw).
- Kirim isi `docs/migration/BDA_RESULT.md` ke Claude di laptop untuk dicatat di repo.
- Hapus token GitHub di Settings → Developer settings → Fine-grained tokens.
- Container memakai `restart: unless-stopped` dan Docker aktif saat boot → sistem live menyala sendiri setelah `bda` reboot.

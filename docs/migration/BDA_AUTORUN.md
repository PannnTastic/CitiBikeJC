# Migrasi annarbor → bda: mode mandiri untuk Codex

Dokumen ini membuat Codex di server `bda` bisa menyelesaikan migrasi **tanpa diawasi**. Semua langkah ada di
`scripts/migrate/bda_autorun.sh` (bisa dilanjutkan kalau terputus). Tugas Codex: menjalankan script itu,
memperbaiki error hanya sesuai tabel di §4, dan menulis laporan. Detail latar belakang: `docs/migration/BDA_CODEX.md`.

---

## 1. Yang dikerjakan PENGGUNA sebelum Codex mulai (sekali, ±5 menit, butuh sudo)

Di console Proxmox `bda`:

```bash
# a) Docker + make (sudo minta password)
sudo apt-get update && sudo apt-get install -y ca-certificates curl make tmux
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo $VERSION_CODENAME) stable" | sudo tee /etc/apt/sources.list.d/docker.list
sudo apt-get update && sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker && sudo usermod -aG docker $USER

# b) hanya jika dashboard BOLEH dibuka untuk jaringan kampus:
sudo ufw allow 18504/tcp
```
**Logout lalu login lagi** (supaya grup `docker` aktif), lalu:

```bash
# c) token GitHub (fine-grained, hanya repo CitiBikeJC, Contents read) — diketik, tidak tampil
read -rs GH_TOKEN; export GH_TOKEN

# d) clone, lalu hapus token dari config git
mkdir -p ~/citibike && cd ~/citibike
git clone https://PannnTastic:$GH_TOKEN@github.com/PannnTastic/CitiBikeJC.git ProyekAkhir_20230140021_20230140002
cd ProyekAkhir_20230140021_20230140002 && git remote set-url origin https://github.com/PannnTastic/CitiBikeJC.git

# e) jalankan Codex di tmux (tetap jalan walau console Proxmox ditutup), tanpa sandbox jaringan
export ALLOW_CAMPUS_DASHBOARD=1      # isi 0 jika dashboard hanya lokal
tmux new -s migrasi
codex --sandbox danger-full-access --ask-for-approval never
```
Lalu beri Codex prompt di §2. Lepas dari tmux: `Ctrl+B` lalu `D`. Kembali: `tmux attach -t migrasi`.

Cek: `docker run --rm hello-world` harus jalan **tanpa sudo** sebelum memulai Codex.

---

## 2. Prompt untuk Codex (salin apa adanya)

> Kamu berjalan di server bda (Ubuntu x86_64) di repo `~/citibike/ProyekAkhir_20230140021_20230140002`.
> Baca `docs/migration/BDA_AUTORUN.md` dan `docs/migration/BDA_CODEX.md` sampai habis, lalu kerjakan migrasi secara mandiri:
> jalankan `bash scripts/migrate/bda_autorun.sh`, tangani kegagalan HANYA sesuai tabel §4 BDA_AUTORUN.md,
> jalankan ulang script setelah perbaikan (script melewati fase yang sudah selesai), dan berhenti ketika
> script selesai dengan exit 0 ATAU ketika tabel §4 menyuruh berhenti. Jangan bertanya ke saya kecuali
> butuh sudo. Patuhi semua aturan di §3. Di akhir, lengkapi `docs/migration/BDA_RESULT.md` dan tampilkan isinya.

---

## 3. Aturan keras untuk Codex

1. **Jangan mencetak, menyalin, atau menyimpan** `GH_TOKEN` atau isi `infra/.env` ke mana pun (log, file, commit,
   output). Jangan jalankan `env`, `printenv`, `set`, atau `cat infra/.env`.
2. **Dilarang:** `docker compose down -v`, `docker volume rm/prune`, `docker system prune`, `hdfs dfs -rm` pada data
   hasil impor, `git push`, `sudo` (kecuali pengguna hadir), memasang VPN/tunnel, membuka port selain 18504,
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
| 2 | preflight | docker butuh sudo / grup belum aktif | **Berhenti**, minta pengguna logout-login atau ulangi §1a. |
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

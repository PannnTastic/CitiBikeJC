# Status akhir Proyek Analisis Big Data

## Selesai

- Perbaikan live di bda mempertahankan checkpoint Spark. Collector tetap menerbitkan 78 observasi per poll. Spark sebelumnya meminta offset Kafka 90636, di bawah offset tertua 90714. PostgreSQL terakhir tercatat segar pada 2 Desember 2026 07:59 UTC sebelum pemulihan.
- Empat layanan aplikasi `jc_full` dan enam layanan infra berjalan dengan kebijakan `unless-stopped`. Docker aktif saat boot. Dashboard f3 merespons HTTP 200 dari bda di port 18504. Semua layanan produksi tercatat nol restart saat verifikasi akhir. Forecast f3 pukul 10:08 UTC menghasilkan 80 prediksi berstatus OK untuk target 11:00 UTC.
- README mencakup sumber dan kebijakan penggunaan data, dependensi, setup, langkah batch dan live, serta struktur. Clean start namespace `jc_smoke` di bda berhasil dari data Januari 2025 sampai dashboard. Uji ini menggunakan infra yang sudah ada. Evaluasi penuh tetap memakai bukti historis `jc_full`.
- Paket `01_Final_Report/` memuat PDF bahasa Indonesia, tangkapan layar Chromium untuk peta, batang, heatmap dan garis hasil model, tautan repo, serta ZIP sumber. Volume historis terukur 1.745.393 baris × 13 kolom, 379.041.032 byte CSV, dan 61.547.207 byte ZIP.
- Bukti operasional ada pada `evidence/runs/20261214T094500Z_bda_live_recovery/`. `make health` lulus pada kedua mode, masing-masing 9 pemeriksaan. AppTest kedua mode lulus.
- Pemantauan lulus. PostgreSQL dipantau 31 menit 5 detik dan maju dari 09:59:51 menjadi 10:30:53 UTC. Dasbor Chromium dipantau 31 menit dan maju dari 10:00:52 menjadi 10:31:50 UTC tanpa reload. Masing-masing mencatat 31 perubahan dan 31 timestamp observasi ditemukan di kedua log. Umur maksimum pada browser 71,7 detik. Semua sampel PostgreSQL memiliki 77 stasiun terpasang dengan data segar. Window final maju hingga 10:15 UTC.

## Yang belum selesai

- Bda mati dari 2 Desember 08:01 UTC sampai 11 Desember 23:32 UTC berdasarkan riwayat boot. Pemulihan melanjutkan dari data Kafka yang tersedia. Observasi yang tidak tertangkap ketika host mati dan offset yang sudah keluar dari retensi tidak direkonstruksi.
- Uji jalan ulang lengkap di bda mencakup `jc_smoke`. Training `jc_full` 21 bulan tidak dijalankan ulang pada layanan live bersama.
- Dashboard teruji dari bda. Akses dari perangkat lain atau jaringan publik belum terverifikasi. Proyek belum memenuhi semua kewajiban pengumpulan mata kuliah.

## Yang perlu dikerjakan manual

1. Rekam video 5–10 menit dengan kedua anggota berbicara dan menunjukkan kontribusinya. Tambahkan kontribusi aktual ke `docs/team_contributions.md`.
2. Pastikan tautan PDF, video, dan dashboard dapat dibuka oleh penilai. Koordinasikan akses dashboard di luar kampus dengan pengelola server.
3. Kumpulkan tautan melalui MyKlass sesuai panduan mata kuliah.

## GitHub

Paket, kode, dan bukti dipublikasikan ke branch `main` pada commit `a9a3372270c6ad092a3e021fe08822bffa0f851e`. Hash diverifikasi langsung dari origin.

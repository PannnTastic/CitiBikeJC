CITI BIKE ULTRA PLAN v1.1 — JERSEY CITY PIPELINE PILOT

Dibuat 31 Oktober 2026 untuk Ahmad Alfan Alfian Irfan dan Nabil Nasruddin Al-Mutawakkil.

Scope aktif: Jersey City only. Input: arsip JC- 2025–Sep2026 + live GBFS terfilter JC.
Mulai satu bulan jc_smoke, lalu jc_full; stack dan seluruh tahap pipeline tetap dipakai.
Paket ini berisi rencana pelaksanaan, prompt awal, referensi asli dan template pelaporan.
Tidak ada aplikasi/training/deployment yang diklaim selesai dari paket ini.

CARA PAKAI
1. Ekstrak ZIP. Buka folder ProyekAkhir_20230140021_20230140002 di Claude Code atau agent
   coding lain. Semua source PDF dan diagram berada dalam references, jadi agent tidak
   perlu mengakses tautan sandbox ChatGPT.
2. Jika sudah punya repo, gabungkan file rencana secara hati-hati. Jangan menimpa CLAUDE.md,
   AGENTS.md atau progress yang sudah ada; minta agent membaca aturan keduanya dan merekonsiliasi.
3. Copy isi START_HERE.txt ke percakapan agent. ULTRA_PLAN.txt harus tetap ada dalam folder
   agar agent dapat membaca fase lengkap tanpa mengandalkan panjang konteks percakapan.
4. Agent mulai dari scope/preflight lalu pilot data nyata. Berikan akses/kredensial melalui
   mekanisme lokal yang sesuai jika diperlukan, bukan melalui file yang masuk git.
5. Pada sesi berikutnya, minta: "Baca project_state.json, PROGRESS.md, TODO.md, BLOCKERS.md,
   DECISIONS.md dan ULTRA_PLAN.txt; validasi state aktual, lalu lanjutkan next_action."
6. Bila ada kendala, gunakan BLOCKERS.md dan evidence untuk berdiskusi. Jangan menerima
   klaim selesai tanpa gate PASS dan artefak yang dapat diperiksa.

ISI PAKET
- ULTRA_PLAN.txt: kontrak lengkap 15 fase, IPO, stack, gates, tests, failure playbook,
  pelaporan dan seluruh ketentuan pengumpulan.
- START_HERE.txt: prompt awal yang ditempel di agent.
- SCOPE_JERSEY_CITY.txt: scope, dua mode, split dan 12 acceptance checks.
- configs/jc_pilot.json: spesifikasi konfigurasi, masih perlu runner/parser implementasi.
- diagrams/JC_Pipeline.mmd: diagram aktif; PNG proposal merupakan referensi versi awal.
- references/JC_SOURCE_CHECK.txt dan JC_SOURCE_AUDIT.json: bukti pemeriksaan sumber saja.
- CLAUDE.md / AGENTS.md: ringkasan aturan proyek; isi konsisten untuk agent berbeda.
- project_state.json, TODO.md, PROGRESS.md, BLOCKERS.md, DECISIONS.md: state awal.
- templates/: format laporan fase/kendala/keputusan, run manifest, audit dan kontribusi.
- references/: proposal revisi identitas, panduan mata kuliah, diagram pipeline,
  teks ekstraksi pendamping dan manifest checksum sumber.
- PACKAGE_CHECKSUMS.json: checksum isi paket sebelum ZIP.

15 FASE
0 Grounding; 1 Environment; 2 Pilot sumber; 3 Infrastruktur dan ingest;
4 Cleaning; 5 Crosswalk dan Gold; 6 Split dan fitur; 7 NMF;
8 Baseline/RF/GBT; 9 Evaluasi final; 10 Streaming;
11 Serving; 12 Dashboard; 13 Deploy/recovery; 14 Audit/pengumpulan.

Fase streaming dapat dikerjakan setelah infrastruktur dan metadata tersedia, tanpa
menunggu model. Seluruh implementasi belum dimulai dalam paket ini.

FORMAT PEMBAGIAN KERJA
Usulan awal: Alfan ingest/HDFS/streaming; Nabil pemodelan/dashboard. Keduanya review
metodologi dan laporan. Sesuaikan pembagian nyata dan catat kontribusi masing-masing;
agent tidak boleh mengarang kontribusi atau menggantikan kewajiban tampil di video.

PRIORITAS
Pipeline dan kualitas data; model/evaluasi yang sah; web yang jelas; dokumentasi dan bukti.
Paper adalah pengembangan berdasarkan hasil, bukan janji publikasi.

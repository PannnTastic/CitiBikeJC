# Progress

Plan version 1.1-jc · updated 2026-10-31T13:27Z · runtime annarbor → user-local Colima VM (4 vCPU / 10 GiB / 40 GiB)
Code + evidence: private repo PannnTastic/CitiBikeJC (ADR-006).

## Status
**JC_SMOKE_E2E_VERIFIED** (docs/JC_E2E_ACCEPTANCE_jc_smoke.tsv) and **JC_FULL_E2E_VERIFIED**
(docs/JC_E2E_ACCEPTANCE_jc_full.tsv). This is NOT SUBMISSION_READY: course deliverables below are pending.

| Phase | jc_smoke | jc_full |
|---|---|---|
| 0–2 grounding / env / pilot | PASS | shared |
| 3 ingest | 50,611 rows, rerun no-dup | 21 archives, 1,745,393 rows, 379 MB CSV |
| 4 cleaning | 50,590 retained, deterministic | 1,744,544 retained, reconciled |
| 5 Gold | 53 stations, 8/8 | 80 stations, 1,224,880 station-hours, 8/8 |
| 6–7 features/NMF | K=4 | K=4/8/12 |
| 8 validation | GBT selected (SMOKE_ONLY) | baseline best on winter validation; RF selected by frozen rule |
| 9 test | GBT 0.656 vs baseline 0.778 (dep) | RF 0.715 vs baseline 0.911 (dep), 0.705 vs 0.898 (arr) |
| 10 streaming | J06/J07 PASS incl. replay dedup | J06/J07 PASS |
| 11 serving/forecast | lineage PASS | lineage 6/6, hourly forecasts |
| 12 dashboard | PASS (after BLK-008/009 fixes, browser screenshots) | PASS, port 18502 |
| 13 recovery/deploy | drill 4/4 + persistence PASS; **public deployment not done** | streaming restart PASS |
| 14 audit/submission | IN_PROGRESS | — |

## Live now
jc_full collector + streaming + forecaster + web (annarbor 127.0.0.1:18502). jc_smoke web only (18501, STALE by design).
View from laptop: `ssh -N -L 18502:127.0.0.1:18502 -o IdentityFile=~/.ssh/id_ed25519 -o CertificateFile=none annarbor.ai-vnv.net`.

## Scientific findings (jc_full, FROZEN_TEMPORAL_TEST)
* Supervised models beat the proposal baseline on test by ≈0.19–0.20 MAE (CI excludes 0), but the baseline was best on the
  winter validation block → strong seasonal effect; models under-predict summer totals by ≈21%.
* NMF features: small consistent gain for GBT (≈−0.009 MAE), ≈0 for RF. Single training seed; day-bootstrap assumes independence.

## Pending (needs humans or authorisation)
1. Final report PDF `ProyekAkhir_20230140021_20230140002_Laporan.pdf` (draft can be generated from reports/ — needs team review).
2. Video 5–10 min, both members speaking (agent can prepare script/checklist only).
3. Real contributions in docs/team_contributions.md (from members).
4. Public links (repo public, dashboard URL, video) — public deployment needs user decision (host/tunnel), R17/B05.
5. Calendar deadlines of week 7/9/11/14 checkpoints (R18) unknown.

## Optional technical next steps
Deployment refit on Apr 2025–Sep 2026 (separate version), block bootstrap + 3-seed sensitivity, seasonality feature study
as a new protocol, exposure sensitivity check (ADR-008), raw GBFS archive compaction after several days.

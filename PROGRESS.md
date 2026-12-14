# Progress

Plan version 1.1-jc · updated 2026-12-14 · runtime bda, Ubuntu 24.04 x86_64, Docker native.
Code + evidence: public repo PannnTastic/CitiBikeJC. ADR-006 documents the earlier private setup.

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

`bda` runs the `jc_full` collector, streaming, forecaster-f3 and web-f3 services at
`http://10.64.25.247:18504/` on the campus network. Docker starts at boot, and all
long-running Compose services use `unless-stopped`. See [migration results](docs/migration/BDA_RESULT.md),
[final status](FINAL_STATUS.md) and [bda recovery evidence](evidence/runs/20261214T094500Z_bda_live_recovery/).

## Scientific findings (jc_full, FROZEN_TEMPORAL_TEST)
* Supervised models beat the proposal baseline on test by ≈0.19–0.20 MAE (CI excludes 0), but the baseline was best on the
  winter validation block → strong seasonal effect; models under-predict summer totals by ≈21%.
* NMF features: small consistent gain for GBT (≈−0.009 MAE), ≈0 for RF. Single training seed; day-bootstrap assumes independence.

## f2 / f3 experiments (2026-11-02; ADR-014, ADR-015)
* f2 (weather + holidays, frozen protocol): selected gbt_base_wx_c1 on winter validation (dep MAE 0.472 vs f1-control 0.707),
  but worse on the reopened test (0.753 vs control rf_base_c1 0.715; labelled POST_HOC). Served side by side on port 18503.
* f3 walk-forward, 12 monthly folds 2025-10..2026-09 (run 20261102T173744Z_walkforward_summary_f3_jc_full):
  selected gbt_f2recipe for both targets. Pooled MAE dep 0.668 / arr 0.657 vs f1_reference_baseline 0.832 / 0.822
  (paired day bootstrap −0.163 [−0.176, −0.150] dep), vs seasonal_naive_lag 0.778 / 0.769. Best in every season.
  Weather helps (f3wx − f3core −0.023 dep, CI excludes 0); holidays ≈0; causal lag features hurt (f3core − f2recipe +0.059)
  because the network grew 53→77 stations in Aug–Dec 2025. Worst fold 2025-12 (baseline 0.705 beats all ML).
  Folds 2026-04..09 post-hoc. Final refit jc_full-f3-walkforward-thru202609-20261102T174029 -> ACTIVE_f3.json.
* Served: f3 forecaster at HH:08 + dashboard 127.0.0.1:18504 (first forecast 20261102T175241Z: 80 stations, all seen).
  Live model ACTIVE.json is still f1 rf_base_c1 — switching needs an explicit decision (ideally after an Oct 2026 holdout).
* Tunnel for all dashboards: `ssh -N -L 18501:127.0.0.1:18501 -L 18502:127.0.0.1:18502 -L 18503:127.0.0.1:18503
  -L 18504:127.0.0.1:18504 -o IdentityFile=~/.ssh/id_ed25519 -o CertificateFile=none annarbor.ai-vnv.net`.

## Course submission

The PDF, dashboard screenshots, source ZIP and repo link go in `01_Final_Report/`.
The course also calls for a 5–10 minute video with both students speaking, actual contributions, and accessible
submission links. The repo is public. Dashboard access beyond campus and the video link still need verification or action.
The calendar dates for weeks 7/9/11/14 have not been supplied.

## Optional technical next steps
Deployment refit on Apr 2025–Sep 2026 (separate version), block bootstrap + 3-seed sensitivity, seasonality feature study
as a new protocol, exposure sensitivity check (ADR-008), raw GBFS archive compaction after several days.

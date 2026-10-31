# Phases 03–09 report — mode jc_smoke (January 2025)

All numbers below are copied from the evidence JSON of the named runs. Metrics are **SMOKE_ONLY**: they verify plumbing
and semantics on one month and are not research results.

## Phase 03 — Immutable ingestion (G3 smoke: PASS, engineering-only)
Runs: 20261031T110915Z_ingest_jc_smoke (exit 0, 3 s); rerun 20261031T110949Z_ingest_jc_smoke (exit 0, 1 s).
Process: frozen manifest → download (size+MD5/ETag+zip test) → raw ZIP and extracted CSV member uploaded via WebHDFS to
`…/jc_smoke/bronze/trips/year=2025/month=01/` and `…/bronze/trips_csv/…` (write `._COPYING_` then rename) → read back
and compare SHA-256 → manifest in HDFS `manifests/ingest/202501.json` and `manifests/jc_smoke/ingest_manifest.json`.
Output: 1 archive, 50,611 parsed rows, 1,742,971 B ZIP + 11,081,709 B CSV = 12,824,680 B in Bronze (`hdfs dfs -count`: 2 files).
Rerun: `SKIPPED_VERIFIED_IDENTICAL`, Bronze still 2 files / 12,824,680 B → no duplication (J02).
R02 is not claimed for smoke (50,611 rows < 500,000); measured in jc_full.

## Phase 04 — Cleaning and quality (G4 smoke: PASS)
Runs: 20261031T111024Z_clean_jc_smoke, rerun 20261031T111118Z_clean_jc_smoke (both exit 0, ~19 s).
Rules: configs/quality_rules.json (q1): regex-validated timestamps, America/New_York wall time → UTC with explicit
ambiguous/nonexistent detection, deterministic ride_id dedup (identical vs conflicting groups), nonpositive and >24 h durations.
| Count | Value |
|---|---|
| raw rows | 50,611 |
| retained (Silver) | 50,590 |
| excluded: extreme_duration (>24 h) | 21 |
| other exclusion classes | 0 (no parse failures, no DST issues, no duplicates, no nonpositive durations) |
| reconciliation raw = retained + excluded | true; Silver read-back = retained |
| retained with missing end_station_id | 112 (kept: valid departure, arrival-ineligible) |
| reference-block duration p50 / p99 / p99.9 | 317 s / 2,267 s / 5,618 s |
| determinism | identical Silver fingerprint `-534592092518498702622` and counts on rerun |
Local start-hour profile peaks at 08:00 (4,381) and 17:00 (5,023) → consistent with local wall-clock timestamps.

## Phase 05 — Crosswalk, scope, Gold (G5 smoke: PASS)
Runs: 20261031T111224Z_gbfs_snapshot_jc_smoke (allowlist jc-r70-1793445098-b9675670e2), 20261031T111445Z_gold_jc_smoke (exit 0, 16 s).
Crosswalk (ADR-007): 138 historical IDs; 53 Jersey City stations (52 by current region, JC104 inferred); HB508 unknown.
Archive keyed on ended_at (ADR-008). Grid: 53 stations × 744 hours = 39,432 station-hours, keys unique.
| Cohort | Trips |
|---|---|
| internal_jc | 23,713 |
| hoboken_to_hoboken (no JC endpoint) | 21,216 |
| jc_to_hoboken | 2,523 |
| hoboken_to_jc | 2,411 |
| jc_to_nyc_or_other | 106 |
| jc_to_missing (end id empty) | 71 |
| others (unknown/missing combos) | 550 |
Reconciliation (all true): departures 26,422 = eligible JC-origin trips in window; arrivals 26,139 = eligible JC-destination
trips; internal OD 23,711 trips in 20,601 unique (origin, destination, hour) keys; no HB/NYC station in internal OD;
scope join did not multiply rows. (2 internal trips started 31 Dec and are outside the departure window.)

## Phase 06–07 — Splits, profiles, NMF (G6/G7 smoke: PASS)
Run: 20261031T111708Z_features_jc_smoke (exit 0, 12 s). Station-hours per split: reference 8,904 · train 17,808 ·
validation 6,360 · test 6,360. Profiles and NMF fit on reference (1–7 Jan) only; station encoder on reference+train.
NMF: X = 168 weekly slots × 707 internal-JC edges (90% of reference internal trips; dropped 10% volume disclosed), mean count
per slot with exposure denominator; sklearn NMF K=4, nndsvda/cd/frobenius, seed 42, no convergence warning, relative
Frobenius error 0.843 (high: one sparse week). Components carry neutral labels pattern_1..4.
Checks (8/8 true): non-overlapping splits, reference-only fit, nonnegative X, K ≤ dims, no null baseline/NMF features.

## Phase 08 — Validation selection (G8 smoke: PASS)
Run: 20261031T111915Z_validate_jc_smoke (exit 0, 41 s). One config per candidate, seed 42, rule frozen before test
(lowest validation MAE; tie-break fewer features, then fit time). Validation MAE (n = 6,360 per target):
| model | departures | arrivals |
|---|---|---|
| baseline (reference station × hour-of-week mean) | 0.636 | 0.634 |
| RF base | 0.565 | 0.567 |
| RF + NMF(4) | 0.567 | 0.565 |
| **GBT base (selected)** | **0.546** | **0.557** |
| GBT + NMF(4) | 0.558 | 0.560 |

## Phase 09 — Frozen test (G9 smoke: PASS as engineering check)
Run: 20261031T112015Z_test_jc_smoke (exit 0, 61 s). Refit on 8–26 Jan, test 27–31 Jan once; manifest marked test_evaluated.
Departure test rows 5,088 (31 Jan excluded: partial tail), arrival rows 6,360.
| model | dep MAE | dep RMSE | arr MAE | arr RMSE |
|---|---|---|---|---|
| baseline | 0.778 | 1.476 | 0.740 | 1.503 |
| RF base | 0.684 | 1.215 | 0.670 | 1.197 |
| RF + NMF | 0.683 | 1.191 | 0.672 | 1.165 |
| GBT base (selected) | 0.656 | 1.175 | 0.646 | 1.184 |
| GBT + NMF | 0.659 | 1.173 | 0.644 | 1.172 |
Paired day bootstrap (2,000 resamples; only 4–5 days): GBT − baseline MAE −0.122 [−0.216, −0.055] (dep), −0.094 [−0.196, −0.025] (arr);
NMF effects ≈ 0 with CIs covering 0 (RF dep −0.001 [−0.013, 0.013]; GBT arr −0.002 [−0.011, 0.006]). Single seed → no robustness claim.
Models saved to HDFS `…/jc_smoke/models/jc_smoke-f1-refit20250127-20261031T112015/`; reload of the selected GBT reproduced
test predictions exactly (max |Δ| = 0.0, 5,088 and 6,360 rows). Row-level predictions in `gold/predictions_test`.
Registry: live_label MODEL_DEMO_ONLY, fitting cutoff 2025-01-27.

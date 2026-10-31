# Phases 03–09 report — mode jc_full (21 months, Jan 2025 – Sep 2026)

Metric label: **FROZEN_TEMPORAL_TEST** (test Apr–Sep 2026 evaluated once with the protocol frozen on validation).
All values are copied from evidence JSON of the named runs.

## Phase 03 — Ingest (G3 full: PASS; R02 PASS)
Run 20261031T115924Z_ingest_jc_full (exit 0, 63 s): 21 archives INGESTED_VERIFIED (SHA-256 read-back), 1,745,393 parsed
rows, 61,547,207 B ZIP, 379,041,032 B CSV in `/citibike/jersey_city_only/jc_full/bronze/`. R02 (≥500k rows or ≥50 MB) met on
raw data and on JC-scoped labels. B03 met on raw archives only (JC-scoped ≈1.07 M trips with ≥1 JC endpoint).

## Phase 04 — Cleaning (G4 full: PASS)
Run 20261031T120050Z_clean_jc_full (49 s): retained 1,744,544; excluded 849 = extreme duration 824 + nonpositive 7 +
identical duplicate ride_id 18; 0 conflicting duplicate groups; reconciliation true; Silver read-back equal.
Timezone: 79 rows with both ends in the repeated fall-back hour, 18 with one end (kept, flagged dst_ambiguous=90 retained);
0 nonexistent spring-forward times. Retained flags: missing start id 6, missing end id 7,476, invalid end coordinates 6,533.
Reference (Jan–Mar 2025) duration p50 322 s, p99 2,529 s, p99.9 7,607 s.

## Phase 05 — Crosswalk and Gold (G5 full: PASS 8/8)
Run 20261031T120142Z_gold_jc_full (38 s). Historical IDs: Jersey City 80 (77 by current region, 3 inferred: JC104, JC125,
JC148 — historical-only stations, prefix + 3 JC neighbours), Hoboken 33, NYC/other 488, unknown 2 (HB410, HB508).
Grid 80 × 15,311 h = 1,224,880 station-hours (unique). Coverage: covered 1,009,823 (of which 1,848 departure partial-tail),
unknown (station-month without activity) 214,929, dst_ambiguous 128. Zero share in covered hours: departures 61.6%,
arrivals 62.3% (true recorded zeros, kept).
Labels: departures 958,121 = eligible JC-origin trips in window; arrivals 946,691 = eligible JC-destination trips;
internal OD 836,655 in 713,054 keys. Cohorts: internal 836,657; JC→Hoboken 112,509; Hoboken→JC 109,236; JC→NYC 3,874;
JC→missing 4,251; others listed in gold_report.json. Stage timings: crosswalk 10 s, scope join 20 s, station_hour 28 s, OD 33 s.

## Phase 06–07 — Splits, profiles, NMF (G6/G7 full: PASS 8/8)
Run 20261031T120220Z_features_jc_full (27 s). Label-complete station-hours: reference 114,427 · train 394,592 ·
validation 164,084 · test 334,872 (dep) / 336,720 (arr). Reference stations 53; encoder fit stations 77 (+1 unseen bucket).
NMF on reference internal-JC OD: 80,974 trips; X = 168 × 1,007 edges (90.0% of reference trips; 10% volume dropped, disclosed).
| K | relative Frobenius error | iterations | warnings |
|---|---|---|---|
| 4 | 0.521 | 60 | none |
| 8 | 0.468 | 124 | none |
| 12 | 0.439 | 118 | none |
Seed "stability" = 1.0 for all K, but nndsvda initialisation is deterministic → seeds 42/43/44 give identical factors; this
is NOT evidence of robustness to random initialisation. 27 stations opened after the reference block (JC117–JC149 range)
have no selected reference edge → NMF affinity 0 (structural, documented in feature_contract).

## Phase 08 — Validation (G8 full: PASS — negative result recorded)
Run 20261031T120331Z_validate_jc_full (exit 0, 1,485 s; 32 fits ≤ budget 40). Grid: RF {80 trees, depth 10 | 14},
GBT {60 iter depth 5 step 0.1 | 100 iter depth 6 step 0.05}, each base and +NMF K∈{4,8,12}; seed 42.
Validation (Jan–Mar 2026) MAE: departures baseline **0.704**, best ML rf_base_c1 0.708; arrivals baseline **0.698**,
best ML gbt_nmf12_c1 0.702. The reference-profile baseline was best on validation. Diagnosis (not tuned on test):
training months Apr–Dec 2025 do not contain winter, while the baseline profile is itself a winter (Jan–Mar 2025) profile.
The frozen rule (lowest ML validation MAE; tie-break fewer features, fit time) selected rf_base_c1 for both targets; the
protocol was not changed after seeing validation.

## Phase 09 — Frozen test (G9 full: PASS)
Run 20261031T122928Z_test_jc_full (exit 0, 740 s). Refit on Apr 2025–Mar 2026 (train+validation); test Apr–Sep 2026 once.
| model | dep MAE | dep RMSE | arr MAE | arr RMSE |
|---|---|---|---|---|
| baseline | 0.911 | 1.566 | 0.898 | 1.526 |
| **RF base (selected)** | **0.715** | 1.345 | **0.705** | 1.335 |
| RF + NMF (dep K4 / arr K8) | 0.713 | 1.336 | 0.706 | 1.323 |
| GBT base | 0.726 | 1.354 | 0.716 | 1.347 |
| GBT + NMF (dep K4 / arr K12) | 0.717 | 1.342 | 0.706 | 1.326 |
Paired day bootstrap (2,000 resamples, 182/183 days; assumes day independence — block bootstrap not yet run):
RF − baseline −0.196 [−0.205, −0.188] (dep), −0.193 [−0.201, −0.185] (arr); GBT+NMF − GBT −0.008 [−0.010, −0.007] (dep),
−0.010 [−0.011, −0.009] (arr); RF+NMF − RF −0.0013 [−0.0022, −0.0005] (dep), +0.0006 [−0.0001, 0.0012] (arr);
GBT − RF +0.011 (both targets).
Slices (RF base, dep): peak weekday hours 1.104 vs off-peak 0.612; volume cohorts high 1.378 / mid 0.832 / low 0.533 /
new-since-reference 0.305; stations unseen by the encoder 1.363 (n 6,552) vs known 0.702. Macro station MAE: RF+NMF4 0.725,
RF 0.733, GBT+NMF4 0.729, GBT 0.755, baseline 0.911.
Bias: summed test predictions are ≈21% below summed actuals (e.g. arrivals RF 269,883 vs 337,619) — models under-predict
the summer level. Reload of the selected RF reproduced predictions exactly (max |Δ| 0.0 on 334,872 / 336,720 rows).
Interpretation: on this protocol NMF features give a small, consistent gain for GBT and ~no gain for RF; the main gain
over the proposal baseline comes from the supervised models. Single training seed (42) → no robustness-across-seeds claim.
Registry: model_version jc_full-f1-refit20260401-20261031T122928, live label EVALUATED_MODEL_FROZEN_TEST (fitting cutoff
2026-04-01). A separate deployment refit on Apr 2025–Sep 2026 has NOT been made yet.

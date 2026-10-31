# Progress

Plan version: 1.1-jc. Updated: 2026-10-31T12:05Z. Runtime: annarbor (shared macOS M4) → user-local Colima VM
(4 vCPU / 10 GiB / 40 GiB). Code + evidence: private repo PannnTastic/CitiBikeJC (ADR-006).

## Phase status
| Phase | jc_smoke | jc_full | Evidence |
|---|---|---|---|
| 0 Grounding | PASS | — | reports/phase_00.md, docs/requirements_traceability.tsv |
| 1 Environment | PASS (health 9/9) | shared | reports/phase_01.md |
| 2 Source pilot | PASS | shared | reports/phase_02.md |
| 3 Ingest | PASS (rerun no-dup) | PASS: 21 archives, 1,745,393 rows, 379 MB CSV | 20261031T115924Z_ingest_jc_full |
| 4 Cleaning | PASS (deterministic) | PASS: 1,744,544 retained, reconciled | 20261031T120050Z_clean_jc_full |
| 5 Crosswalk/Gold | PASS 8/8 | PASS 8/8, 80 stations, 1,224,880 station-hours | 20261031T120142Z_gold_jc_full |
| 6–7 Splits/NMF | PASS 8/8 | PASS 8/8, K 4/8/12 × 3 seeds | 20261031T120220Z_features_jc_full |
| 8 Validation | PASS (SMOKE_ONLY) | IN_PROGRESS | — |
| 9 Frozen test | PASS (SMOKE_ONLY) | NOT_STARTED | reports/phase_03_09_jc_smoke.md |
| 10 Streaming | RUNNING; J06 traced; J07 audit pending | NOT_STARTED | 20261031T115341Z_j06_trace_jc_smoke |
| 11 Serving/forecast | export lineage match; hourly forecast running | NOT_STARTED | 20261031T114429Z_export_jc_smoke |
| 12 Dashboard | AppTest 0 exceptions, 3 tabs | NOT_STARTED | 20261031T* web checks |
| 13 Recovery/deploy | drill pending; public URL NOT requested | — | — |
| 14 Audit/submission | NOT_STARTED (report PDF, video, public links, contributions = human/pending) | — | — |

## Key findings so far
* Archive month is keyed on trip end time (ADR-008) → last 24 h of a loaded period have partial departure labels.
* JC archives only contain trips starting at JC/Hoboken stations (BLK-007/ADR-009).
* Smoke metrics (SMOKE_ONLY): GBT beats the reference-profile baseline; NMF features ≈ no effect on one month.

## Open blockers
None blocking. BLK-007 accepted limitation. Course deliverables needing humans: video, both members speaking,
public links, real contribution records, final report approval.

## Next
Finish J07 window audit + J09/J10 recovery drill for jc_smoke → JC_SMOKE_E2E_VERIFIED decision; jc_full Phase 8–9,
then jc_full serving/streaming integration (topic/schema/web port 18502).

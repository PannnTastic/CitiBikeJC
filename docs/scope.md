# Scope — Citi Bike Jersey City pilot (v1.1)

Status: Phase 0 grounding, written 2026-10-31. This file summarises the active contract;
the authoritative sources are `SCOPE_JERSEY_CITY.txt`, `configs/jc_pilot.json` and
`ULTRA_PLAN.txt`. If they disagree with this summary, they win.

## Project
Citi Bike Jersey City — Trip Flow Forecasting and Real Time Station Monitoring.
Team: Ahmad Alfan Alfian Irfan (20230140021), Nabil Nasruddin Al-Mutawakkil (20230140002).

## Research questions (from proposal, unchanged)
1. Which origin–destination (OD) station pairs are used most, by hour/day? (internal-JC OD)
2. What aggregate mobility patterns does NMF find on reference-period OD counts?
3. How well do Spark MLlib RF and GBT forecast station departures/arrivals per hour?
4. Do NMF features improve the same model versus calendar/profile features only?
5. How do current GBFS status plus forecast flow help prioritise station checks?

## Data scope
| Item | Value |
|---|---|
| scope_id | `jersey_city_only` |
| Historical archives | `JC-` prefix only, 2025-01 … 2026-09 (21 archives, frozen list) |
| Departures | origin verified Jersey City |
| Arrivals | destination verified Jersey City |
| Internal-JC OD | both endpoints verified Jersey City |
| Boundary trips | exactly one JC endpoint → boundary report, eligible for the JC-side target |
| No JC endpoint | audited in raw, excluded from main model |
| Live | shared GBFS 2.3; `system_regions` → "JC District" → `station_information` → `station_status` by `station_id` |
| Timezone | America/New_York for patterns/splits; UTC for keys and joins |

GBFS is station state only. Bike-count deltas are never treated as trips or OD.

## Modes and splits (local half-open intervals)
| Mode | Months | reference | train | validation | test | label |
|---|---|---|---|---|---|---|
| jc_smoke | 2025-01 | 01-01…01-08 | 01-08…01-22 | 01-22…01-27 | 01-27…02-01 | SMOKE_ONLY |
| jc_full | 2025-01…2026-09 | 2025-01-01…04-01 | 2025-04-01…2026-01-01 | 2026-01-01…04-01 | 2026-04-01…10-01 | FROZEN_TEMPORAL_TEST |

Smoke and full are isolated in HDFS root, Kafka topic, checkpoints, PG schema, model registry.

## Locked stack
HDFS + Parquet; Spark batch + Structured Streaming + MLlib (RF, GBT); scikit-learn NMF on
bounded aggregated matrices; Python GBFS collector → Kafka (KRaft); PostgreSQL serving;
Streamlit + Plotly dashboard; Docker Compose on one host.

Runtime host (ADR-002): annarbor (shared macOS Apple M4) running a user-local Colima/Lima
Linux arm64 VM (4 vCPU, 10 GiB RAM, 40 GiB disk). No sudo, no shared-host changes.

## Targets
Engineering: `JC_SMOKE_E2E_VERIFIED` (J01–J12) then `JC_FULL_E2E_VERIFIED`.
Course submission (report PDF, video, public links, contributions) is tracked separately in
`docs/requirements_traceability.tsv` and is not implied by any engineering PASS.

## Out of scope unless re-requested
NYC archives, Hoboken as part of the JC cohort, Power BI/Tableau, Hive/Airflow/MLflow/Kubernetes,
unmet-demand or stock-out probability modelling.

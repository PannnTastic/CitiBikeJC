# Phases 10–13 report — live path, serving, dashboard, recovery (mode jc_smoke)

## Phase 10 — Live GBFS → Kafka → Structured Streaming
Services (compose project `citibike-jc-smoke`): collector (python:3.12 app image), streaming (Spark 3.5.9 driver on the
standalone cluster, 1 core / 1 GiB executor). Topic `citibike.jersey_city_only.jc_smoke.station_status.v1` (1 partition,
retention 72 h). Started 2026-10-31T11:34:47Z, polling every 60 s (TTL 60).
Per poll: raw_total 2,518 → scoped 78 JC events; unknown 0; no_region 12; other_region 2,428; rejected 0.
Queries: raw_archive (all records → HDFS bronze/gbfs_events, 2-min trigger), latest (validated snapshots → HDFS silver
batch paths + PG upsert with ordering guard), windows (event time = observed_at, watermark 10 min, dedup by event_id within
watermark, sliding 15/5 min, append → HDFS gold/windows + PG station_window).
Evidence: J06 trace (outbox → Kafka offset → raw archive → silver → PG, latency 9.8–50 s); J07 audits (0 mismatches over
780 final windows; 78 deliberately replayed records not double counted); flags bug BLK-006 found by the dashboard and fixed.
Raw hourly full-feed archive: gzip JSONL per UTC hour uploaded to HDFS bronze/gbfs/feed=station_status_raw/ when the hour closes.
Limitation: crosswalk GBFS→canonical is loaded at stream start (ADR-010); new stations appear unmapped until restart.

## Phase 11 — Serving and forecasts
`make export-serving` (20261031T114429Z): 10 tables replaced in ONE transaction (dim_station 53, hist_heatmap 168,
hist_station_heatmap 8,904, top_od 500, od_hour_profile 10,984, boundary_cohorts 14, test_predictions 57,240,
model_metrics 144, nmf_patterns 672, nmf_top_edges 60); lineage check PG = Gold (26,422 / 26,139).
Forecaster service: hourly at HH:05 for the next full hour; features = target-hour calendar + frozen reference artifacts;
selected GBT per target; clamp ≥ 0; DB CHECK generated_at < target_start; reruns are no-ops. Live-only stations (26 not in
Jan 2025 history) receive no forecast and are shown as unavailable (never 0). Label MODEL_DEMO_ONLY.
J11 lineage (20261031T121905Z): all 6 checks true.

## Phase 12 — Dashboard
Streamlit + Plotly at annarbor 127.0.0.1:18501 (loopback only). Tabs: Overview & Monitoring (banner: JC only, mode, model
period/cutoff, live/stale/offline by wall clock; KPIs; station map; next-hour forecast; exploratory priority list with
numerator/denominator; finalized windows line), Historical Mobility (top-15 internal-JC OD bar + straight-line map
labelled "not a route", hour/day filters, weekly heatmap per station-hour with coverage denominator, boundary cohorts,
NMF component heatmap + top edges), Model Evaluation (validation/test MAE/RMSE table + bar, actual vs predicted line per
model and station, paired-bootstrap ablation table, slices). Visual types: map, bar, heatmap, line (+ tables) → R14.
Every chart has title, units, timezone and a query-derived insight sentence → R15 (to be reviewed by the team).
Verification: headless AppTest (0 exceptions) in all states: live, stale (collector stopped), DB outage, empty windows.
Not yet done: human usability review and screenshots for the report.

## Phase 13 — Recovery (local); deployment
Recovery drill 20261031T121754Z: 4/4 PASS (see J10). Persistence across infra restart: pending (J11), runs after batch jobs.
Public deployment was not requested/authorised; the web is local to annarbor (view via SSH port-forward
`ssh -L 18501:127.0.0.1:18501 annarbor.ai-vnv.net`). Public URL, logged-out access check (R17/B05): PENDING.
Measured resource use and latency p50/p95 over a longer window: not yet measured (only point latencies above).

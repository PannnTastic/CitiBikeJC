# Citi Bike Jersey City pilot instructions — v1.1

Read `ULTRA_PLAN.txt` in full before implementation. It defines the scope, phase gates,
data semantics, reporting, recovery, and final course deliverables. Read the original
course guide, proposal, and pipeline in `references/`; obey existing workspace rules.

Team: Ahmad Alfan Alfian Irfan (20230140021) and Nabil Nasruddin Al-Mutawakkil (20230140002).

## Locked scope
- Active scope Jersey City only; raw JC- archives may include Hoboken/other endpoints.
- Historical source Jan–Dec2025 + Jan–Sep2026; start jc_smoke Jan2025, then jc_full.
- Read SCOPE_JERSEY_CITY.txt and configs/jc_pilot.json; these supersede old NYC scope.
- Current goal is full pipeline testing, with course submission tracked separately.
- GBFS for live station status; never treat bike-count changes as actual trips or OD.
- HDFS + Parquet main storage; Python collector -> Kafka -> Spark Structured Streaming.
- Spark batch/MLlib RF and GBT; scikit-learn NMF only on bounded aggregated matrices.
- PostgreSQL is a serving layer. Streamlit + Plotly is the dashboard. No Power BI.
- Full temporal protocol: Jan–Mar2025 reference, Apr–Dec2025 train, Jan–Mar2026 validation,
  Apr–Sep2026 test. Smoke uses January2025 daily blocks defined in config.
- Resolve JC District via system_regions; metadata -> station_status by station_id.
- Isolate smoke/full paths, topics, checkpoints, serving schemas, metrics and model versions.
- No invented results, data, sources, test passes, credentials, or deployment URLs.

## Execution discipline
Work phase by phase. Every gate requires measured evidence, not just code. Read
`project_state.json`, `PROGRESS.md`, `TODO.md`, `BLOCKERS.md`, `DECISIONS.md` on resume.
Preserve existing user changes; inspect first. Continue authorized reversible work without
asking at every stage. Ask only for genuinely missing access or material decisions;
keep independent work moving. Do not bypass runtime permissions or modify shared services.

Record commands, exit codes, versions, source hashes, actual counts/metrics and errors under
`evidence/runs/`. Redact secrets. Record blockers and resolutions, including unresolved
limitations; no silent fallback. Update the state files after durable results are written.
Use templates in `templates/`. A completed scaffold is not a completed pipeline.

This starter package is an execution plan, not an implemented application. All implementation
phases begin NOT_STARTED unless independently verified prior work is found. Read
`START_HERE.txt` for the first task; fulfill the course compliance matrix in `ULTRA_PLAN.txt`.

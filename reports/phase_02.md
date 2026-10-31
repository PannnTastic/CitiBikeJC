# Phase 02 report — Source verification and bounded real-data pilot

Status: PASS
Run ID: 20261031T105540Z_source_pilot (exit 0, 262 s) · runtime: python:3.12.16-slim, stdlib only, `python -I`
Requirement IDs: R03, R05 (partial), R02 (estimate only)

## Input
S3 listing prefixes `JC-2025`, `JC-2026`; GBFS discovery https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json; budget from Phase 1.

## Process (actual)
`make pilot` → `scripts/pilot/source_pilot.py`: freeze archive manifest; download+validate JC-202501 and JC-202609
(size, MD5=ETag, zip test, member enumeration, path-traversal check); stream-profile CSV; GBFS discovery → system_regions →
station_information → 5 real station_status polls at TTL (60 s); candidate crosswalk historical ID → short_name.

## Outputs
manifests/jc_archives_frozen.json, manifests/pilot.json, data/sample/real_sample_JC-202501-…csv (+manifest, first 500 rows,
unmodified), data/pilot/raw/ (gitignored; ZIPs + gzip GBFS payloads), evidence/runs/20261031T105540Z_source_pilot/
{pilot_summary.json, crosswalk_candidates_2025-01.csv, crosswalk_candidates_2026-09.csv}.

## Measured facts
| Item | Value |
|---|---|
| Archives in frozen manifest | 21/21 (2025-01 … 2026-09), none missing, none extra; 61,547,207 ZIP bytes |
| JC-202501 | 1,742,971 B ZIP; 2 members (1 data CSV + `__MACOSX/._…` ignored); 50,611 rows; 11,081,709 B CSV; 13 columns |
| JC-202609 | 3,713,499 B ZIP; 106,628 rows; 23,190,106 B CSV; same 13-column header |
| Header | ride_id, rideable_type, started_at, ended_at, start/end_station_name, start/end_station_id, start/end_lat, start/end_lng, member_casual |
| Timestamps | `YYYY-MM-DD HH:MM:SS.fff`, 0 parse failures; local-time interpretation supported by 08/17 h peaks (Phase 4) |
| Duplicates | 0 duplicate ride_id in both months |
| Duration | p0 ≈ 60 s (provider already drops <60 s); p100 ≈ 25 h |
| Missing end station | 132 (2025-01), 333 (2026-09) rows |
| Start station ID classes | only JC*/HB* → archive = trips starting at JC/HB (BLK-007) |
| End station ID classes | JC*, HB*, NYC numeric (142 / 274 rows), empty |
| GBFS | region "JC District" = 70 (matches hint, not hard-coded); 2,518 stations in shared feed; 78 JC metadata, 78 with status; 12 stations without region (e.g. HB609–HB611) |
| GBFS fields (JC) | status: num_bikes/ebikes/docks available, disabled counts, is_installed/renting/returning (as 1/0 — BLK-006), last_reported, vehicle_types_available, scooters; info: capacity, lat/lon, name, region_id, short_name |
| Poll size | station_status ≈1,078,500 B raw, ≈69,600 B gzip; TTL 60 s |
| Capacity ESTIMATE (60 s) | 1.55 GB/day raw feed, ≈100 MB/day gzip, 112,320 JC events/day — estimate, not collected volume |
| Crosswalk candidates | 2025-01: 138 IDs, 132 unique short_name match (all name-equal except 1, distance 0 m), 6 unmatched (JC104 Harborside, HB102, HB508, 3 NYC); 2026-09: 222/222 matched |

## Validation / gate
Samples come from the original source with recorded object names/hashes; schema assumptions tested on two months (start
and end of range); GBFS snapshots are station state, not trips; storage estimate and gaps recorded. **G2: PASS.**

## Gaps carried forward
Arrivals observability (BLK-007); historical-only stations (JC104) need evidence-based scope (ADR-007); CSV-to-Parquet
sizes for 21 months not yet measured (R02 measured in jc_full).

## Next
Phase 3 ingest for jc_smoke.

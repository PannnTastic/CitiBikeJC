# Data card — Citi Bike Jersey City (scope `jersey_city_only`)

All figures are measured by pipeline runs (run IDs in brackets). Nothing here is estimated unless labelled ESTIMATE.

## 1. Trip history (batch)
| Field | Value |
|---|---|
| Provider | Citi Bike (operated by Lyft) — https://citibikenyc.com/system-data |
| Usage policy | https://citibikenyc.com/data-sharing-policy (public data; attribution to Citi Bike) |
| Access | public S3 bucket `tripdata`, objects `JC-YYYYMM-citibike-tripdata.csv.zip`; frozen list `manifests/jc_archives_frozen.json` |
| Period | 2025-01 … 2026-09 (21 monthly archives); archive month = month of trip **end** (ADR-008) |
| Format | ZIP → one CSV member per archive (+ macOS `__MACOSX/._*` metadata member, ignored) |
| Compressed size | 61,547,207 bytes (21 ZIPs) [20261031T115924Z_ingest_jc_full] |
| Uncompressed CSV | 379,041,032 bytes [same run] |
| Raw rows | 1,745,393 [same run] |
| Columns (13) | ride_id, rideable_type, started_at, ended_at, start_station_name, start_station_id, end_station_name, end_station_id, start_lat, start_lng, end_lat, end_lng, member_casual |
| Types after cleaning | IDs/names kept as strings; timestamps: local wall time (America/New_York) + UTC; coordinates double; duration seconds |
| Retained after cleaning | 1,744,544 (excluded: 824 duration > 24 h, 7 duration ≤ 0, 18 identical duplicate ride_id) [20261031T120050Z_clean_jc_full] |
| Jersey City stations (scope s1) | 80 historical stations; 2 HB-prefixed IDs with inconclusive scope (HB410, HB508) kept `unknown` |
| Trips with ≥1 JC endpoint | internal-JC 836,657; JC→Hoboken 112,509; Hoboken→JC 109,236; JC→NYC 3,874; JC→missing end 4,251; JC↔unknown 1,626; missing→JC 4 [20261031T120142Z_gold_jc_full] |
| Trips with no JC endpoint | Hoboken-only etc. (e.g. 653,527 Hoboken→Hoboken) — audited, not modelled |
| Labels | departures 958,121 (JC origin), arrivals 946,691 (JC destination) on 1,224,880 station-hours (80 × 15,311 h) |
| Course volume requirement R02 | met on raw data (1.745 M rows; 379 MB CSV) and on JC-scoped labels (≥ 0.94 M trips per target) |
| Bonus B03 (≥1.5 M rows or ≥150 MB) | met on the raw archives; JC-scoped trips (≈1.07 M with ≥1 JC endpoint) are below 1.5 M — report both |

Known limitations: JC archives contain trips that start at JC/Hoboken stations; arrivals at JC from NYC-origin trips are not
observed (BLK-007). Station metadata validity dates are unknown (current GBFS = present location evidence only).

## 2. Live station status (stream)
| Field | Value |
|---|---|
| Provider / spec | Citi Bike GBFS 2.3, discovery https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json (resolved to gbfs.lyft.com/…/bkn/en/) |
| Feeds used | system_regions, station_information, station_status |
| Scope | region "JC District" (id 70 at observation, resolved by name each refresh) → 78 stations; shared feed has 2,518 stations |
| Poll | every max(60 s, ttl); TTL observed 60 s; raw ≈1.08 MB/poll, ≈70 KB gzip |
| ESTIMATE volume | ≈1.55 GB/day raw shared feed (≈100 MB/day gzip, archived hourly), ≈112k JC events/day |
| Semantics | station state snapshots (bikes, e-bikes, docks, disabled, flags, last_reported). Not trips, not OD, not used as labels. |
| Quirk | flags delivered as 1/0 → normalised to boolean (BLK-006); one JC station reports last_reported invalid (flagged) |

## 3. Derived datasets (HDFS, per mode)
bronze/trips (raw ZIP), bronze/trips_csv, bronze/gbfs (metadata snapshots), bronze/gbfs_events (all Kafka records),
silver/trips, silver/trips_scoped, silver/stations/crosswalk, silver/gbfs/snapshots, gold/station_hour, gold/od_hour,
gold/top_od, gold/features, gold/predictions_test, gold/windows, models/…, quarantine/…, manifests/….

## 4. External covariates for the f2 experiment (weather, holidays)
- **Weather:** Open-Meteo historical-forecast API (`https://historical-forecast-api.open-meteo.com/v1/forecast`), hourly,
  timezone GMT, one grid point at the mean of the 78 JC District stations (40.718, -74.0622). Variables: temperature_2m,
  apparent_temperature, precipitation, rain, snowfall, wind_speed_10m, relative_humidity_2m, cloud_cover, is_day.
  Licence CC BY 4.0, attribution "Weather data by Open-Meteo.com" (https://open-meteo.com/en/terms).
  Raw responses: bronze/weather/source=open_meteo_historical_forecast/fetch=<run_id>/ (SHA-256 read-back),
  manifest manifests/weather/CURRENT.json. Archived short-lead forecasts are used (not reanalysis) so model inputs
  match what the live forecast API gives at issue time.
- **Holidays:** US federal public holidays (5 U.S.C. 6103) computed by rule incl. observed days
  (src/citibike/features/external.py). NJ-only holidays, school calendars and events are not included.
- Mapping rules: configs/external_features.json. Output: gold/features_f2 (= gold/features + wx_* + hol_*).

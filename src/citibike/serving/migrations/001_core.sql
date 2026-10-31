-- Serving schema for one mode. {schema} is replaced by citibike_<mode>. Idempotent.
CREATE SCHEMA IF NOT EXISTS {schema};

CREATE TABLE IF NOT EXISTS {schema}.station_latest (
  station_id                text PRIMARY KEY,           -- GBFS station_id (kept even if unmapped)
  canonical_station_id      text,                       -- historical short id when mapped, else NULL
  short_name                text,
  station_name              text,
  lat double precision, lon double precision, capacity integer,
  num_bikes_available integer, num_ebikes_available integer, num_docks_available integer,
  num_bikes_disabled integer, num_docks_disabled integer,
  is_installed boolean, is_renting boolean, is_returning boolean,
  valid_counts boolean, quality_status text,
  source_last_reported_utc timestamptz, source_last_updated_utc timestamptz,
  observed_at_utc timestamptz NOT NULL,
  poll_id text NOT NULL, event_id text NOT NULL, allowlist_version text,
  kafka_partition integer, kafka_offset bigint,
  processed_at_utc timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS {schema}.station_window (
  station_id text NOT NULL,
  window_start_utc timestamptz NOT NULL,
  window_end_utc timestamptz NOT NULL,
  aggregate_version text NOT NULL,
  n_observations integer NOT NULL,
  n_fresh_valid integer NOT NULL,
  empty_obs_ratio double precision, full_obs_ratio double precision,
  min_bikes integer, mean_bikes double precision, min_docks integer,
  expected_observations integer, complete boolean,
  last_observed_at_utc timestamptz,
  batch_id bigint, processed_at_utc timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (station_id, window_start_utc, window_end_utc, aggregate_version)
);
CREATE INDEX IF NOT EXISTS station_window_end_idx ON {schema}.station_window (window_end_utc DESC);

CREATE TABLE IF NOT EXISTS {schema}.stream_batches (
  query_name text NOT NULL, batch_id bigint NOT NULL,
  n_rows integer NOT NULL, n_distinct_events integer, n_upserted integer,
  min_offset bigint, max_offset bigint, min_observed_at_utc timestamptz, max_observed_at_utc timestamptz,
  processed_at_utc timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (query_name, batch_id)
);

CREATE TABLE IF NOT EXISTS {schema}.forecast (
  model_version text NOT NULL,
  canonical_station_id text NOT NULL,
  target_start_utc timestamptz NOT NULL,
  target_end_utc timestamptz NOT NULL,
  gbfs_station_id text,
  predicted_departures double precision,
  predicted_arrivals double precision,
  generated_at_utc timestamptz NOT NULL,
  feature_version text NOT NULL,
  horizon_hours integer NOT NULL,
  fitting_cutoff_local text, metric_label text, live_label text,
  forecast_run_id text NOT NULL,
  PRIMARY KEY (model_version, canonical_station_id, target_start_utc),
  CHECK (generated_at_utc < target_start_utc)
);
CREATE INDEX IF NOT EXISTS forecast_target_idx ON {schema}.forecast (target_start_utc DESC);

CREATE TABLE IF NOT EXISTS {schema}.forecast_runs (
  forecast_run_id text PRIMARY KEY, model_version text NOT NULL, generated_at_utc timestamptz NOT NULL,
  target_start_utc timestamptz NOT NULL, n_rows integer NOT NULL, status text NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.active_model (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  model_version text NOT NULL, registry jsonb NOT NULL, activated_at_utc timestamptz NOT NULL DEFAULT now()
);

-- historical / analytical exports (written by the batch export job, replaced atomically per version)
CREATE TABLE IF NOT EXISTS {schema}.dim_station (
  canonical_station_id text PRIMARY KEY, station_name text, lat double precision, lon double precision,
  gbfs_station_id text, scope text, scope_method text, match_method text, metadata_version text,
  ref_departures_mean double precision, ref_arrivals_mean double precision,
  total_departures bigint, total_arrivals bigint, first_seen_utc timestamptz, last_seen_utc timestamptz,
  dataset_version text
);
CREATE TABLE IF NOT EXISTS {schema}.hist_heatmap (
  local_dow integer, local_hour integer, departures bigint, arrivals bigint, covered_hours bigint,
  dataset_version text, PRIMARY KEY (local_dow, local_hour)
);
CREATE TABLE IF NOT EXISTS {schema}.hist_station_heatmap (
  canonical_station_id text, local_dow integer, local_hour integer, departures bigint, arrivals bigint,
  covered_hours bigint, PRIMARY KEY (canonical_station_id, local_dow, local_hour)
);
CREATE TABLE IF NOT EXISTS {schema}.top_od (
  period text, rank integer, origin_id text, destination_id text, trip_count bigint,
  period_start_local text, period_end_local text, dataset_version text, PRIMARY KEY (period, rank)
);
CREATE TABLE IF NOT EXISTS {schema}.od_hour_profile (
  origin_id text, destination_id text, local_hour integer, is_weekend boolean, trip_count bigint,
  PRIMARY KEY (origin_id, destination_id, local_hour, is_weekend)
);
CREATE TABLE IF NOT EXISTS {schema}.boundary_cohorts (
  cohort text PRIMARY KEY, trips bigint, dataset_version text
);
CREATE TABLE IF NOT EXISTS {schema}.model_metrics (
  model_version text, metric_label text, split text, target text, model_name text, slice text,
  metric text, n bigint, value double precision,
  PRIMARY KEY (model_version, split, target, model_name, slice, metric)
);
CREATE TABLE IF NOT EXISTS {schema}.test_predictions (
  model_version text, target text, model_name text, canonical_station_id text, hour_start_utc timestamptz,
  local_date date, local_hour integer, actual double precision, prediction double precision,
  PRIMARY KEY (model_version, target, model_name, canonical_station_id, hour_start_utc)
);
CREATE INDEX IF NOT EXISTS test_predictions_hour_idx ON {schema}.test_predictions (target, model_name, hour_start_utc);
CREATE TABLE IF NOT EXISTS {schema}.nmf_patterns (
  nmf_version text, k integer, component integer, hour_of_week integer, weight double precision,
  PRIMARY KEY (nmf_version, k, component, hour_of_week)
);
CREATE TABLE IF NOT EXISTS {schema}.nmf_top_edges (
  nmf_version text, k integer, component integer, rank integer, origin_id text, destination_id text,
  weight double precision, PRIMARY KEY (nmf_version, k, component, rank)
);
CREATE TABLE IF NOT EXISTS {schema}.export_runs (
  export_run_id text PRIMARY KEY, dataset_version text, model_version text, exported_at_utc timestamptz NOT NULL DEFAULT now(),
  row_counts jsonb
);

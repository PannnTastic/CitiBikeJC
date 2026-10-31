-- Large modes export aggregated test predictions (row-level stays in HDFS gold/predictions_test).
-- granularity: station_hour (row level, small modes) | all_hour (sum over stations per hour) | station_day (per station per local day)
ALTER TABLE {schema}.test_predictions ADD COLUMN IF NOT EXISTS granularity text NOT NULL DEFAULT 'station_hour';
ALTER TABLE {schema}.test_predictions ADD COLUMN IF NOT EXISTS n_station_hours integer;
CREATE INDEX IF NOT EXISTS test_predictions_gran_idx ON {schema}.test_predictions (granularity, target, model_name, canonical_station_id);

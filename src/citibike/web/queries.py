"""Bounded, read-only SQL used by the Streamlit app (web role has SELECT only)."""
from __future__ import annotations

import os

import pandas as pd
import psycopg


class DBUnavailable(RuntimeError):
    pass


# Dashboard variant: f1 = original model (active_model); f2 = weather+holiday model, f3 = walk-forward-selected model
# (model_variant rows).
VARIANT = os.environ.get("MODEL_VARIANT", "f1")
if VARIANT not in ("f1", "f2", "f3"):
    raise ValueError(f"MODEL_VARIANT must be f1, f2 or f3, got {VARIANT!r}")


def mv_sql(schema):
    """SQL scalar subquery: model_version shown by this dashboard variant (whitelisted, no user input)."""
    if VARIANT == "f1":
        return f"(SELECT model_version FROM {schema}.active_model)"
    return f"(SELECT model_version FROM {schema}.model_variant WHERE variant = '{VARIANT}')"


def dsn() -> str:
    return (f"host={os.environ.get('PG_HOST', 'postgres')} port=5432 dbname=citibike user=citibike_web "
            f"password={os.environ['PG_WEB_PASSWORD']} connect_timeout=5")


def q(sql: str, params=None) -> pd.DataFrame:
    try:
        with psycopg.connect(dsn()) as conn, conn.cursor() as cur:
            cur.execute(sql, params or ())
            cols = [d.name for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    except psycopg.OperationalError as e:
        raise DBUnavailable(str(e).splitlines()[0]) from e


def latest(schema):
    return q(f"""SELECT l.*, f.predicted_departures, f.predicted_arrivals, f.target_start_utc, f.target_end_utc,
                        f.generated_at_utc, f.model_version AS f_model_version, f.live_label
                 FROM {schema}.station_latest l
                 LEFT JOIN LATERAL (
                     SELECT * FROM {schema}.forecast f
                     WHERE f.gbfs_station_id = l.station_id AND f.target_end_utc > now()
                       AND f.model_version = {mv_sql(schema)}
                     ORDER BY f.target_start_utc DESC LIMIT 1) f ON true""")


def collector_last(schema):
    return q(f"SELECT max(observed_at_utc) AS last_obs, max(processed_at_utc) AS last_processed, count(*) AS n FROM {schema}.station_latest")


def active_model(schema):
    if VARIANT == "f1":
        return q(f"SELECT model_version, registry, activated_at_utc FROM {schema}.active_model")
    return q(f"SELECT model_version, registry, activated_at_utc FROM {schema}.model_variant WHERE variant = %s", (VARIANT,))


def next_forecast_run(schema):
    return q(f"""SELECT target_start_utc, generated_at_utc, n_rows, model_version, status FROM {schema}.forecast_runs
                 WHERE target_start_utc + interval '1 hour' > now() AND n_rows > 0 AND model_version = {mv_sql(schema)}
                 ORDER BY target_start_utc DESC, generated_at_utc ASC LIMIT 1""")


def windows_recent(schema, hours=3):
    return q(f"""SELECT w.*, l.station_name FROM {schema}.station_window w LEFT JOIN {schema}.station_latest l USING (station_id)
                 WHERE w.window_end_utc > now() - make_interval(hours => %s) ORDER BY window_end_utc""", (hours,))


def dim_station(schema):
    return q(f"SELECT * FROM {schema}.dim_station")


def top_od(schema, period):
    return q(f"""SELECT t.rank, t.origin_id, t.destination_id, t.trip_count, t.period_start_local, t.period_end_local,
                        o.station_name AS origin_name, d.station_name AS destination_name,
                        o.lat AS o_lat, o.lon AS o_lon, d.lat AS d_lat, d.lon AS d_lon
                 FROM {schema}.top_od t LEFT JOIN {schema}.dim_station o ON o.canonical_station_id = t.origin_id
                 LEFT JOIN {schema}.dim_station d ON d.canonical_station_id = t.destination_id
                 WHERE t.period = %s ORDER BY t.rank LIMIT 100""", (period,))


def top_od_filtered(schema, hours, weekend):
    return q(f"""SELECT p.origin_id, p.destination_id, sum(p.trip_count) AS trip_count,
                        o.station_name AS origin_name, d.station_name AS destination_name,
                        o.lat AS o_lat, o.lon AS o_lon, d.lat AS d_lat, d.lon AS d_lon
                 FROM {schema}.od_hour_profile p LEFT JOIN {schema}.dim_station o ON o.canonical_station_id = p.origin_id
                 LEFT JOIN {schema}.dim_station d ON d.canonical_station_id = p.destination_id
                 WHERE p.local_hour = ANY(%s) AND (%s IS NULL OR p.is_weekend = %s)
                 GROUP BY 1,2,4,5,6,7,8,9 ORDER BY trip_count DESC LIMIT 15""", (hours, weekend, weekend))


def heatmap(schema, station=None):
    if station:
        return q(f"""SELECT local_dow, local_hour, departures, arrivals, covered_hours FROM {schema}.hist_station_heatmap
                     WHERE canonical_station_id = %s""", (station,))
    return q(f"SELECT local_dow, local_hour, departures, arrivals, covered_hours FROM {schema}.hist_heatmap")


def cohorts(schema):
    return q(f"SELECT cohort, trips FROM {schema}.boundary_cohorts ORDER BY trips DESC")


def metrics(schema):
    return q(f"SELECT * FROM {schema}.model_metrics WHERE model_version = {mv_sql(schema)}")


def test_series(schema, target, models, station=None):
    """Hourly series. Small modes store station_hour rows; large modes store all_hour totals and station_day sums."""
    if station:
        return q(f"""SELECT hour_start_utc, model_name, actual, prediction, granularity FROM {schema}.test_predictions
                     WHERE target = %s AND model_name = ANY(%s) AND canonical_station_id = %s AND model_version = {mv_sql(schema)}
                       AND granularity IN ('station_hour', 'station_day') ORDER BY hour_start_utc""", (target, models, station))
    return q(f"""SELECT hour_start_utc, model_name, sum(actual) AS actual, sum(prediction) AS prediction,
                        min(granularity) AS granularity
                 FROM {schema}.test_predictions WHERE target = %s AND model_name = ANY(%s) AND model_version = {mv_sql(schema)}
                   AND granularity IN ('station_hour', 'all_hour')
                 GROUP BY 1,2 ORDER BY 1""", (target, models))


def nmf(schema):
    return (q(f"SELECT * FROM {schema}.nmf_patterns ORDER BY k, component, hour_of_week"),
            q(f"""SELECT e.*, o.station_name AS origin_name, d.station_name AS destination_name,
                         o.lat AS o_lat, o.lon AS o_lon, d.lat AS d_lat, d.lon AS d_lon FROM {schema}.nmf_top_edges e
                  LEFT JOIN {schema}.dim_station o ON o.canonical_station_id = e.origin_id
                  LEFT JOIN {schema}.dim_station d ON d.canonical_station_id = e.destination_id ORDER BY k, component, rank"""))


def export_info(schema):
    return q(f"SELECT export_run_id, dataset_version, model_version, exported_at_utc FROM {schema}.export_runs ORDER BY exported_at_utc DESC LIMIT 1")

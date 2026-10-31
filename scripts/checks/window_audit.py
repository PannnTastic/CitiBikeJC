"""J07 audit: compare finalized windows (PG station_window) against an independent recomputation
from the raw archive (all Kafka records incl. replays) and from distinct event_ids.

  expected n_observations(station, window) = number of DISTINCT event_ids of that station whose
  observed_at falls in [window_start, window_end). Raw records >= distinct (replays kept for audit).
Also checks that station_latest equals the newest valid observation per station."""
import json
import os
import sys

import psycopg
from pyspark.sql import SparkSession, functions as F

mode = sys.argv[1]
root = f"/citibike/jersey_city_only/{mode}"
schema = f"citibike_{mode}"
s = SparkSession.builder.appName("j07_window_audit").getOrCreate()
raw = s.read.parquet(f"hdfs://namenode:8020{root}/bronze/gbfs_events")
ev = (raw.select(F.get_json_object("value", "$.event_id").alias("event_id"),
                 F.get_json_object("value", "$.poll_id").alias("poll_id"),
                 F.get_json_object("value", "$.station_id").alias("station_id"),
                 F.to_timestamp(F.regexp_replace(F.get_json_object("value", "$.observed_at_utc"), "Z$", ""),
                                "yyyy-MM-dd'T'HH:mm:ss.SSSSSS").alias("obs")))
n_raw, n_distinct = ev.count(), ev.select("event_id").distinct().count()
dup_events = ev.groupBy("event_id", "poll_id").count().filter("count > 1")
replayed_polls = [r["poll_id"] for r in dup_events.select("poll_id").distinct().collect()]

dsn = f"host=postgres dbname=citibike user=citibike_admin password={os.environ['PG_ADMIN_PASSWORD']}"
with psycopg.connect(dsn) as c, c.cursor() as cur:
    cur.execute(f"SELECT station_id, window_start_utc, window_end_utc, n_observations, complete FROM {schema}.station_window")
    pw = cur.fetchall()
    cur.execute(f"SELECT station_id, observed_at_utc FROM {schema}.station_latest")
    latest = {r[0]: r[1] for r in cur.fetchall()}
pg = s.createDataFrame([(a, b.replace(tzinfo=None), c_.replace(tzinfo=None), d, e) for a, b, c_, d, e in pw],
                       "station_id string, ws timestamp, we timestamp, n_pg int, complete boolean")
distinct_ev = ev.dropDuplicates(["event_id"])
exp = (pg.join(distinct_ev, (distinct_ev.station_id == pg.station_id) & (distinct_ev.obs >= pg.ws) & (distinct_ev.obs < pg.we), "left")
         .groupBy(pg.station_id, "ws", "we", "n_pg", "complete").agg(F.count("event_id").alias("n_expected")))
mism = exp.filter("n_pg != n_expected")
n_win, n_mis = exp.count(), mism.count()
complete = exp.filter("complete").count()
max_obs_per_station = {r["station_id"]: r["m"] for r in distinct_ev.groupBy("station_id").agg(F.max("obs").alias("m")).collect()}
# PG latest may be NEWER than the raw archive (archive triggers every 2 min) but must never be OLDER
lat_mis = [sid for sid, t in latest.items() if sid in max_obs_per_station and t.replace(tzinfo=None) < max_obs_per_station[sid]]
windows_with_replay = (exp.join(ev.filter(F.col("poll_id").isin(replayed_polls) if replayed_polls else F.lit(False))
                               .select("station_id", "obs").distinct().withColumnRenamed("station_id", "sid"),
                               (F.col("sid") == F.col("station_id")) & (F.col("obs") >= F.col("ws")) & (F.col("obs") < F.col("we")))
                         .select("station_id", "ws", "we", "n_pg", "n_expected").distinct())
rep = {"raw_records": n_raw, "distinct_event_ids": n_distinct, "replayed_records": n_raw - n_distinct,
       "replayed_poll_ids": replayed_polls, "pg_windows": n_win, "pg_complete_windows": complete,
       "windows_mismatch_vs_distinct_recount": n_mis,
       "finalized_windows_containing_replayed_poll": windows_with_replay.count(),
       "replayed_window_examples": [r.asDict() for r in windows_with_replay.orderBy("ws").limit(3).collect()],
       "latest_state_mismatch_stations": lat_mis[:10], "latest_state_ok": len(lat_mis) == 0,
       "example_complete_windows": [r.asDict() for r in exp.filter("complete").orderBy(F.desc("we")).limit(3).collect()]}
print("AUDIT " + json.dumps(rep, default=str))
s.stop()
sys.exit(0 if n_mis == 0 and not lat_mis else 8)

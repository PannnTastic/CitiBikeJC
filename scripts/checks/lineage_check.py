"""J11 lineage: PostgreSQL serving rows vs Gold in HDFS and scope.
  - per-station totals in PG dim_station == sum over Gold station_hour (covered rows)
  - top_od 'all' rank-1 count == Gold od_hour recount for that pair in the same period
  - forecast keys only for canonical JC-scope stations; generated_at < target_start; no duplicate keys
  - test_predictions row count == Gold predictions_test row count"""
import json
import os
import sys

import psycopg
from pyspark.sql import SparkSession, functions as F

mode = sys.argv[1]
root = f"hdfs://namenode:8020/citibike/jersey_city_only/{mode}"
schema = f"citibike_{mode}"
s = SparkSession.builder.appName("j11_lineage").getOrCreate()
sh = s.read.parquet(f"{root}/gold/features").filter("coverage_status = 'covered'")
gold_tot = {r["canonical_station_id"]: (r["d"], r["a"]) for r in sh.groupBy("canonical_station_id").agg(F.sum("departures").alias("d"), F.sum("arrivals").alias("a")).collect()}
xw = {r["historical_id"]: r["scope"] for r in s.read.parquet(f"{root}/silver/stations/crosswalk").select("historical_id", "scope").collect()}
od = s.read.parquet(f"{root}/gold/od_hour")
pr = s.read.parquet(f"{root}/gold/predictions_test")
gold_pred = {(r["target"], r["model_name"]): (round(r["a"], 3), round(r["p"], 3)) for r in pr.groupBy("target", "model_name").agg(F.sum("actual").alias("a"), F.sum("prediction").alias("p")).collect()}
dsn = f"host=postgres dbname=citibike user=citibike_admin password={os.environ['PG_ADMIN_PASSWORD']}"
with psycopg.connect(dsn) as c, c.cursor() as cur:
    cur.execute(f"SELECT canonical_station_id, total_departures, total_arrivals FROM {schema}.dim_station")
    pg_tot = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
    cur.execute(f"SELECT origin_id, destination_id, trip_count FROM {schema}.top_od WHERE period='all' AND rank=1")
    o, d, n_top = cur.fetchone()
    cur.execute(f"SELECT count(*), count(DISTINCT (model_version, canonical_station_id, target_start_utc)), "
                f"bool_and(generated_at_utc < target_start_utc), array_agg(DISTINCT canonical_station_id) FROM {schema}.forecast")
    n_fc, n_fc_keys, gen_ok, fc_ids = cur.fetchone()
    cur.execute(f"SELECT target, model_name, round(sum(actual)::numeric,3), round(sum(prediction)::numeric,3) FROM {schema}.test_predictions WHERE granularity IN ('station_hour','all_hour') GROUP BY 1,2")
    pg_pred = {(r[0], r[1]): (float(r[2]), float(r[3])) for r in cur.fetchall()}
recount = od.filter((F.col("origin_id") == o) & (F.col("destination_id") == d)).agg(F.sum("trip_count")).first()[0]
mism = {k: (pg_tot.get(k), v) for k, v in gold_tot.items() if pg_tot.get(k) != (v[0], v[1])}
bad_scope = [i for i in fc_ids if xw.get(i) != "jersey_city"]
checks = {"station_totals_match": not mism, "top_od_rank1_matches_gold": int(recount) == int(n_top),
          "forecast_keys_unique": n_fc == n_fc_keys, "forecast_generated_before_target": bool(gen_ok),
          "forecast_only_jc_scope": not bad_scope, "test_prediction_sums_match": all(abs(gold_pred[k][0] - pg_pred.get(k, (None, None))[0]) < 1e-3 and abs(gold_pred[k][1] - pg_pred[k][1]) < 1e-2 for k in gold_pred)}
print("LINEAGE " + json.dumps({"checks": checks, "stations_compared": len(gold_tot), "mismatches": list(mism.items())[:5],
                               "top_od_rank1": [o, d, n_top, int(recount)], "forecast_rows": n_fc, "bad_scope": bad_scope,
                               "pred_sums_gold_vs_pg": {f"{k[0]}|{k[1]}": [gold_pred[k], pg_pred.get(k)] for k in list(gold_pred)[:3]}}, default=str))
s.stop()
sys.exit(0 if all(checks.values()) else 9)

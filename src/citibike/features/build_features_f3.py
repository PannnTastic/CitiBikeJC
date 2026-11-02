"""f3 feature table for walk-forward evaluation: gold/features_f2 + causal "recent level" profiles, network growth and
smooth season features.

  spark-submit .../build_features_f3.py --mode jc_full

Every f3 feature of a row in local month m uses only information available when forecasting month m:
* lag_<t>_sh / lag_<t>_st / lag_<t>_gh: mean count per station x hour_of_week / per station / per hour_of_week over the
  complete-label rows of months m-4..m-2 (m-1 is skipped: its trip archive is usually not yet published during m).
  Fallbacks: sh -> st -> gh. Rows with no lag data at all (first two months) get lag_available = false.
* station_age_months: months since the station's first month with activity (the station exists in month m; live analog:
  installed in GBFS). n_stations_month: number of active JC stations in month m (live analog: installed JC stations).
* season_sin / season_cos: day-of-year on the unit circle (Dec 31 is next to Jan 1).
Nothing here is fit on a later month than the row's own month, so the table can be reused by every walk-forward fold."""
from __future__ import annotations

import argparse
import json
import math
import sys

from pyspark.sql import functions as F

from citibike.common.config import load_config, namespace
from citibike.common.spark_utils import Timer, get_spark, hdfs_du, hdfs_read_text, hdfs_write_text, run_id, save_evidence, spark_env

FEATURE_VERSION = "f3"
LAGS = (2, 3, 4)
TARGETS = {"departures": ("dep", "dep_label_ok"), "arrivals": ("arr", "arr_label_ok")}
F3_FEATURES = ["lag_{p}_sh", "lag_{p}_st", "lag_{p}_gh", "lag_{p}_sh_support", "station_age_months", "n_stations_month",
               "season_sin", "season_cos"]


def month_expr(col: str, minus: str) -> F.Column:
    return F.expr(f"date_format(add_months(to_date(concat({col}, '-01')), -{minus}), 'yyyy-MM')")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    args = ap.parse_args(argv)
    cfg = load_config()
    ns = namespace(cfg, args.mode)
    rid = run_id(f"features_f3_{args.mode}")
    spark = get_spark(f"citibike_features_f3_{args.mode}")
    timer = Timer()
    base = spark.read.parquet(ns.hdfs("gold/features_f2"))

    months = base.select("year_month").distinct()
    lagmap = (months.crossJoin(spark.createDataFrame([(k,) for k in LAGS], "lag int"))
              .withColumn("src_month", month_expr("year_month", "lag")).select(F.col("year_month").alias("target_month"), "src_month"))
    feat = base
    for tgt, (p, ok) in TARGETS.items():
        agg = (base.filter(F.col(ok)).groupBy("canonical_station_id", "hour_of_week", F.col("year_month").alias("src_month"))
                   .agg(F.sum(tgt).alias("s"), F.count(F.lit(1)).alias("n")))
        j = agg.join(lagmap, "src_month")
        sh = j.groupBy("target_month", "canonical_station_id", "hour_of_week").agg((F.sum("s") / F.sum("n")).alias(f"_{p}_sh"), F.sum("n").alias(f"lag_{p}_sh_support"))
        stt = j.groupBy("target_month", "canonical_station_id").agg((F.sum("s") / F.sum("n")).alias(f"_{p}_st"))
        gh = j.groupBy("target_month", "hour_of_week").agg((F.sum("s") / F.sum("n")).alias(f"_{p}_gh"))
        feat = (feat.join(sh.withColumnRenamed("target_month", "year_month"), ["year_month", "canonical_station_id", "hour_of_week"], "left")
                    .join(stt.withColumnRenamed("target_month", "year_month"), ["year_month", "canonical_station_id"], "left")
                    .join(gh.withColumnRenamed("target_month", "year_month"), ["year_month", "hour_of_week"], "left"))
        feat = (feat.withColumn(f"lag_{p}_gh", F.col(f"_{p}_gh"))
                    .withColumn(f"lag_{p}_st", F.coalesce(F.col(f"_{p}_st"), F.col(f"_{p}_gh")))
                    .withColumn(f"lag_{p}_sh", F.coalesce(F.col(f"_{p}_sh"), F.col(f"_{p}_st"), F.col(f"_{p}_gh")))
                    .withColumn(f"lag_{p}_sh_support", F.coalesce(F.col(f"lag_{p}_sh_support"), F.lit(0)).cast("double")))
    first = (base.filter("coverage_status = 'covered'").groupBy("canonical_station_id")
                 .agg(F.min("year_month").alias("first_month")))
    nst = base.filter("coverage_status = 'covered'").groupBy("year_month").agg(F.countDistinct("canonical_station_id").alias("n_stations_month"))
    feat = (feat.join(first, "canonical_station_id", "left").join(nst, "year_month", "left")
                .withColumn("station_age_months", F.months_between(F.to_date(F.concat("year_month", F.lit("-01"))),
                                                                   F.to_date(F.concat("first_month", F.lit("-01")))).cast("double"))
                .withColumn("n_stations_month", F.col("n_stations_month").cast("double"))
                .withColumn("season_sin", F.sin(F.dayofyear("local_date") / F.lit(365.25) * F.lit(2 * math.pi)))
                .withColumn("season_cos", F.cos(F.dayofyear("local_date") / F.lit(365.25) * F.lit(2 * math.pi)))
                .withColumn("lag_available", F.col("lag_dep_gh").isNotNull() & F.col("lag_arr_gh").isNotNull())
                .drop(*[c for c in feat.columns if c.startswith("_")], "first_month")
                .withColumn("feature_version", F.lit(FEATURE_VERSION)).withColumn("features_f3_run_id", F.lit(rid)))
    feat = feat.drop(*[c for c in feat.columns if c.startswith("_")])
    fpath = ns.hdfs("gold/features_f3")
    feat.repartition("year_month").write.mode("overwrite").partitionBy("year_month").parquet(fpath)
    feat = spark.read.parquet(fpath)
    timer.mark("features_f3")

    # ---- causality spot check: recompute lag_dep_sh for random rows directly from the source months
    sample = (feat.filter("lag_available AND dep_label_ok AND lag_dep_sh_support > 0")
                  .select("canonical_station_id", "hour_of_week", "year_month", "lag_dep_sh").orderBy(F.rand(7)).limit(25).collect())
    spot = []
    for r in sample:
        src = [spark.sql(f"SELECT date_format(add_months(to_date('{r['year_month']}-01'), -{k}), 'yyyy-MM') AS m").first()["m"] for k in LAGS]
        d = (base.filter((F.col("canonical_station_id") == r["canonical_station_id"]) & (F.col("hour_of_week") == r["hour_of_week"])
                         & F.col("year_month").isin(src) & F.col("dep_label_ok")).agg(F.avg("departures").alias("m")).first()["m"])
        spot.append({"station": r["canonical_station_id"], "hour_of_week": r["hour_of_week"], "month": r["year_month"],
                     "source_months": src, "feature": r["lag_dep_sh"], "recomputed": d,
                     "ok": d is not None and abs(float(d) - float(r["lag_dep_sh"])) < 1e-9 and max(src) < r["year_month"]})
    per_month = {r["year_month"]: {"rows": r["n"], "lag_available_share": round(float(r["la"]), 4), "n_stations_month": r["ns"],
                                   "mean_departures": round(float(r["d"]), 4) if r["d"] is not None else None,
                                   "mean_lag_dep_sh": round(float(r["l"]), 4) if r["l"] is not None else None}
                 for r in feat.filter("dep_label_ok").groupBy("year_month").agg(
                     F.count(F.lit(1)).alias("n"), F.avg(F.col("lag_available").cast("int")).alias("la"),
                     F.max("n_stations_month").alias("ns"), F.avg("departures").alias("d"), F.avg("lag_dep_sh").alias("l"))
                 .orderBy("year_month").collect()}
    n_f2, n_f3 = base.count(), feat.count()
    checks = {"rows_equal_f2": n_f2 == n_f3, "lag_spot_check_25_rows": bool(spot) and all(s["ok"] for s in spot),
              "no_null_lag_when_available": feat.filter("lag_available AND (lag_dep_sh IS NULL OR lag_arr_sh IS NULL)").count() == 0}
    f2_contract = json.loads(hdfs_read_text(spark, ns.hdfs("models", f"features-{args.mode}-f2", "feature_contract.json")))
    contract = {**f2_contract, "feature_version": FEATURE_VERSION, "parent_feature_version": "f2", "features_path": "gold/features_f3",
                "f3_features": {t: [c.format(p=p) for c in F3_FEATURES] for t, (p, _) in TARGETS.items()},
                "lag_months": list(LAGS),
                "availability_at_inference": f2_contract["availability_at_inference"]
                + "; f3 adds lag profiles from months m-4..m-2 (published archives), station age, active-station count, day-of-year season"}
    hdfs_write_text(spark, ns.hdfs("models", f"features-{args.mode}-{FEATURE_VERSION}", "feature_contract.json"), json.dumps(contract, indent=2))
    report = {"run_id": rid, "mode": args.mode, "step": "f3_features_walkforward", "rows": {"f2": n_f2, "f3": n_f3},
              "per_month_departure_rows": per_month, "lag_spot_check": spot, "checks": checks, "all_checks_pass": all(checks.values()),
              "feature_contract": contract, "outputs": {"features_f3": hdfs_du(spark, fpath)}, "timing_s": timer.marks,
              "spark": spark_env(spark)}
    save_evidence(spark, report, ns.hdfs("manifests/features", f"features_f3_report_{rid}.json"), f"evidence/runs/{rid}/features_f3_report.json")
    print(json.dumps({"checks": checks, "per_month": per_month, "timing": timer.marks}, default=str))
    spark.stop()
    if not report["all_checks_pass"]:
        sys.exit(5)


if __name__ == "__main__":
    main()

"""f2 feature table = f1 feature table (unchanged) + weather (Open-Meteo historical forecast) + US federal holidays.

  spark-submit .../build_features_f2.py --mode jc_full

Reads gold/features (f1) and the Bronze weather files listed in manifests/weather/CURRENT.json (SHA-256
re-verified), writes gold/features_f2 and models/features-<mode>-f2/feature_contract.json. Nothing of f1
(profiles, NMF, splits, live forecaster) is modified.

Availability at inference: holidays are a calendar function of the target local date; weather for the
target hour comes from the Open-Meteo forecast API at issue time. Training/evaluation use archived
short-lead forecasts from the same provider (historical-forecast API), not observations."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date

from pyspark.sql import functions as F

from citibike.common.config import load_config, namespace
from citibike.common.io_utils import sha256_bytes
from citibike.common.spark_utils import Timer, get_spark, hdfs_du, hdfs_read_text, hdfs_write_text, run_id, save_evidence, spark_env
from citibike.features.external import (HOL_FEATURES, WX_FEATURES, holiday_flags, load_external_config, merge_hourly,
                                        target_hour_weather)

FEATURE_VERSION = "f2"


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    args = ap.parse_args(argv)
    cfg = load_config()
    ext = load_external_config()
    ns = namespace(cfg, args.mode)
    rid = run_id(f"features_f2_{args.mode}")
    spark = get_spark(f"citibike_features_f2_{args.mode}")
    timer = Timer()

    # ---- weather: re-verify raw bytes, map to target hours
    wman = json.loads(hdfs_read_text(spark, ns.hdfs("manifests/weather/CURRENT.json")))
    docs, verified = [], []
    for f in wman["files"]:
        raw = spark.read.format("binaryFile").load(f["hdfs_path"]).first()["content"]
        ok = sha256_bytes(bytes(raw)) == f["sha256"]
        verified.append({"hdfs_path": f["hdfs_path"], "sha256_ok": ok})
        if not ok:
            raise SystemExit(f"SHA-256 mismatch: {f['hdfs_path']}")
        docs.append(json.loads(bytes(raw)))
    series = merge_hourly(docs)
    timer.mark("weather_read")

    f1 = spark.read.parquet(ns.hdfs("gold/features"))
    hours = sorted(r["hour_start_utc"] for r in f1.select("hour_start_utc").distinct().collect())
    wx_rows, missing = [], []
    for h in hours:
        w = target_hour_weather(series, h)
        if w is None:
            missing.append(h.isoformat())
            continue
        wx_rows.append((h.strftime("%Y-%m-%d %H:%M:%S"), *[w[c] for c in WX_FEATURES]))
    wx = (spark.createDataFrame(wx_rows, ["hour_ts"] + WX_FEATURES)
          .withColumn("hour_start_utc", F.to_timestamp("hour_ts")).drop("hour_ts"))
    dates = sorted(r["local_date"] for r in f1.select("local_date").distinct().collect())
    flags = holiday_flags(dates[0], date.fromordinal(dates[-1].toordinal() + 1))
    hol = spark.createDataFrame([(d.isoformat(), v["hol_is_holiday"], v["hol_adjacent"], v["hol_name"]) for d, v in flags.items()],
                                "d string, hol_is_holiday int, hol_adjacent int, hol_name string").withColumn("local_date", F.to_date("d")).drop("d")
    timer.mark("external_tables")

    feat = (f1.join(wx, "hour_start_utc", "left").join(hol, "local_date", "left")
              .withColumn("feature_version", F.lit(FEATURE_VERSION)).withColumn("features_f2_run_id", F.lit(rid)))
    fpath = ns.hdfs("gold/features_f2")
    feat.repartition("year_month").write.mode("overwrite").partitionBy("year_month").parquet(fpath)
    feat = spark.read.parquet(fpath)
    timer.mark("features_f2")

    used = feat.filter(F.col("split").isin("reference", "train", "validation", "test"))
    null_wx = used.filter(" OR ".join(f"{c} IS NULL" for c in WX_FEATURES)).count()
    null_hol = used.filter(" OR ".join(f"{c} IS NULL" for c in HOL_FEATURES)).count()
    n_f1, n_f2 = f1.count(), feat.count()
    checks = {"rows_equal_f1": n_f1 == n_f2, "no_null_weather_in_used_splits": null_wx == 0,
              "no_null_holiday_in_used_splits": null_hol == 0, "weather_raw_sha256_reverified": all(v["sha256_ok"] for v in verified)}

    # descriptive (reference+train only, never validation/test): does demand move with weather/holidays?
    d = (feat.filter(F.col("split").isin("reference", "train") & F.col("dep_label_ok"))
           .withColumn("wet", (F.col("wx_precip_mm") >= 0.1).cast("int"))
           .withColumn("temp_bin", F.when(F.col("wx_temp_c") < 0, "<0").when(F.col("wx_temp_c") < 10, "0-10")
                       .when(F.col("wx_temp_c") < 20, "10-20").when(F.col("wx_temp_c") < 28, "20-28").otherwise(">=28")))
    agg = lambda col: {str(r[col]): {"mean_departures_per_station_hour": round(float(r["m"]), 4), "station_hours": int(r["n"])}
                       for r in d.groupBy(col).agg(F.avg("departures").alias("m"), F.count(F.lit(1)).alias("n")).orderBy(col).collect()}
    wd = d.filter("is_weekend = 0 AND local_hour BETWEEN 7 AND 9")
    hol_am = {str(r["hol_is_holiday"]): {"mean_departures_per_station_hour": round(float(r["m"]), 4), "station_hours": int(r["n"])}
              for r in wd.groupBy("hol_is_holiday").agg(F.avg("departures").alias("m"), F.count(F.lit(1)).alias("n")).collect()}
    descriptive = {"scope": "reference+train rows with complete departure labels (no validation/test)",
                   "by_wet_hour_precip_ge_0_1mm": agg("wet"), "by_temperature_bin_c": agg("temp_bin"),
                   "weekday_07_09_by_holiday": hol_am}
    per_split = {r["split"]: {"wet_hour_share": round(float(r["wet"]), 4), "mean_temp_c": round(float(r["t"]), 2),
                              "holiday_dates": int(r["hd"])}
                 for r in used.groupBy("split").agg(F.avg((F.col("wx_precip_mm") >= 0.1).cast("int")).alias("wet"),
                                                    F.avg("wx_temp_c").alias("t"),
                                                    F.countDistinct(F.when(F.col("hol_is_holiday") == 1, F.col("local_date"))).alias("hd")).collect()}
    holidays_in_data = sorted({(str(r["local_date"]), r["hol_name"], r["split"]) for r in
                               used.filter("hol_is_holiday = 1").select("local_date", "hol_name", "split").distinct().collect()})

    f1_contract = json.loads(hdfs_read_text(spark, ns.hdfs("models", f"nmf-{args.mode}-f1", "feature_contract.json")))
    contract = {**f1_contract, "feature_version": FEATURE_VERSION, "parent_feature_version": "f1",
                "features_path": "gold/features_f2", "weather_features": WX_FEATURES, "holiday_features": HOL_FEATURES,
                "weather_source": {"provider": wman["provider"], "endpoint": wman["endpoint"], "license": wman["license"],
                                   "manifest_run_id": wman["run_id"], "hour_mapping": ext["weather"]["hour_mapping"]},
                "holiday_rule": ext["holidays"],
                "availability_at_inference": f1_contract["availability_at_inference"]
                + "; f2 adds: holidays = calendar of target local date; weather = Open-Meteo forecast for the target hour fetched at issue time"}
    cdir = ns.hdfs("models", f"features-{args.mode}-{FEATURE_VERSION}")
    hdfs_write_text(spark, f"{cdir}/feature_contract.json", json.dumps(contract, indent=2))
    report = {"run_id": rid, "mode": args.mode, "step": "f2_features_weather_holidays", "feature_version": FEATURE_VERSION,
              "weather_manifest_run_id": wman["run_id"], "weather_files_verified": verified,
              "target_hours": len(hours), "target_hours_missing_weather": len(missing), "missing_examples": missing[:10],
              "rows": {"f1": n_f1, "f2": n_f2}, "null_counts_used_splits": {"weather": null_wx, "holiday": null_hol},
              "per_split": per_split, "holidays_in_data": holidays_in_data, "descriptive_reference_train": descriptive,
              "checks": checks, "all_checks_pass": all(checks.values()), "feature_contract": contract,
              "outputs": {"features_f2": hdfs_du(spark, fpath)}, "timing_s": timer.marks, "spark": spark_env(spark)}
    save_evidence(spark, report, ns.hdfs("manifests/features", f"features_f2_report_{rid}.json"), f"evidence/runs/{rid}/features_f2_report.json")
    print(json.dumps({"checks": checks, "missing_hours": len(missing), "per_split": per_split,
                      "descriptive": descriptive, "holidays": holidays_in_data, "timing": timer.marks}, default=str))
    spark.stop()
    if not report["all_checks_pass"]:
        sys.exit(5)


if __name__ == "__main__":
    main()

"""Phase 5: station crosswalk + JC scope, endpoint cohorts, exposure grid, Gold aggregates.

  spark-submit .../build_gold.py --mode jc_smoke

Outputs (HDFS, mode-isolated): silver/stations/crosswalk, silver/trips_scoped, gold/station_hour,
gold/od_hour, gold/top_od; report with reconciliation, boundary cohorts, coverage, key uniqueness.

Label semantics: departures = trips whose ORIGIN is a verified JC station, counted at the start hour;
arrivals = trips whose DESTINATION is a verified JC station, counted at the end hour; internal-JC OD
requires both. A zero means zero recorded trips in a covered (exposed) station-hour, not zero demand."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import Window, functions as F, types as T

from citibike.batch.station_scope import classify
from citibike.common.config import PROJECT_ROOT, load_config, mode_months, namespace
from citibike.common.spark_utils import Timer, get_spark, hdfs_du, hdfs_read_text, run_id, save_evidence, spark_env
from citibike.ingest.profile_csv import id_class

DATASET_VERSION = "g1"


def period_bounds(cfg, mode):
    tz = ZoneInfo(cfg["timezone"])
    months = mode_months(cfg, mode)
    y0, m0 = map(int, months[0].split("-"))
    y1, m1 = map(int, months[-1].split("-"))
    start_local = datetime(y0, m0, 1, tzinfo=tz)
    end_local = datetime(y1 + (m1 == 12), (m1 % 12) + 1, 1, tzinfo=tz)
    return start_local, end_local


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    args = ap.parse_args(argv)
    cfg = load_config()
    ns = namespace(cfg, args.mode)
    rid = run_id(f"gold_{args.mode}")
    tzname = cfg["timezone"]
    q = json.loads((PROJECT_ROOT / "configs" / "quality_rules.json").read_text())
    overrides = json.loads((PROJECT_ROOT / "configs" / "station_scope_overrides.json").read_text())["overrides"]
    spark = get_spark(f"citibike_gold_{args.mode}")
    timer = Timer()

    silver = spark.read.parquet(ns.hdfs("silver/trips"))
    silver.cache()

    # ---- archive time-partition check (is the monthly archive keyed on start or end time?)
    arch = [r.asDict() for r in silver.groupBy("source_year", "source_month").agg(
        F.min("started_at_local").alias("min_start"), F.max("started_at_local").alias("max_start"),
        F.min("ended_at_local").alias("min_end"), F.max("ended_at_local").alias("max_end"),
        F.sum(F.when((F.year("started_at_local") != F.col("source_year")) | (F.month("started_at_local") != F.col("source_month")), 1).otherwise(0)).alias("start_outside_archive_month"),
        F.sum(F.when((F.year("ended_at_local") != F.col("source_year")) | (F.month("ended_at_local") != F.col("source_month")), 1).otherwise(0)).alias("end_outside_archive_month"),
        F.count(F.lit(1)).alias("rows")).orderBy("source_year", "source_month").collect()]
    archive_keyed_on = ("ended_at" if all(a["end_outside_archive_month"] == 0 for a in arch)
                        else "started_at" if all(a["start_outside_archive_month"] == 0 for a in arch) else "mixed")

    # ---- station history (both endpoints)
    ends = (silver.select(F.col("start_station_id").alias("sid"), F.col("start_station_name").alias("name"),
                          F.col("start_lat_d").alias("lat"), F.col("start_lng_d").alias("lng"),
                          F.lit(1).alias("is_start"), F.col("started_at_utc").alias("ts"))
            .unionByName(silver.select(F.col("end_station_id").alias("sid"), F.col("end_station_name").alias("name"),
                                       F.col("end_lat_d").alias("lat"), F.col("end_lng_d").alias("lng"),
                                       F.lit(0).alias("is_start"), F.col("ended_at_utc").alias("ts")))
            .filter(F.length(F.trim(F.coalesce("sid", F.lit("")))) > 0))
    name_rank = Window.partitionBy("sid").orderBy(F.desc("n"), F.asc("name"))
    names = (ends.groupBy("sid", "name").agg(F.count(F.lit(1)).alias("n"))
             .withColumn("r", F.row_number().over(name_rank)))
    hist_rows = (ends.groupBy("sid").agg(
        F.avg("lat").alias("hist_lat"), F.avg("lng").alias("hist_lng"),
        F.sum("is_start").alias("start_trips"), F.sum(1 - F.col("is_start")).alias("end_trips"),
        F.min("ts").alias("first_seen_utc"), F.max("ts").alias("last_seen_utc"))
        .join(names.filter("r = 1").select("sid", F.col("name").alias("historical_name")), "sid")
        .join(names.groupBy("sid").agg(F.count(F.lit(1)).alias("n_names")), "sid")
        .withColumnRenamed("sid", "historical_id").collect())
    hist = [r.asDict() for r in hist_rows]

    # ---- current GBFS metadata snapshot (versioned) for the crosswalk
    snap = json.loads(hdfs_read_text(spark, ns.hdfs("manifests/gbfs_metadata", "CURRENT.json")))
    info = json.loads(hdfs_read_text(spark, snap["files"]["station_information"]["hdfs_path"]))
    xw = classify(hist, info["data"]["stations"], snap["all_regions"], overrides, snap["allowlist_version"], id_class)
    xw_schema = T.StructType([
        T.StructField(n, t, True) for n, t in [
            ("historical_id", T.StringType()), ("historical_name", T.StringType()), ("n_names", T.LongType()),
            ("hist_lat", T.DoubleType()), ("hist_lng", T.DoubleType()), ("start_trips", T.LongType()),
            ("end_trips", T.LongType()), ("first_seen_utc", T.TimestampType()), ("last_seen_utc", T.TimestampType()),
            ("id_class", T.StringType()), ("gbfs_station_id", T.StringType()), ("gbfs_short_name", T.StringType()),
            ("gbfs_name", T.StringType()), ("gbfs_region_id", T.StringType()), ("gbfs_region_name", T.StringType()),
            ("gbfs_capacity_now", T.LongType()), ("name_equal", T.BooleanType()), ("distance_m", T.DoubleType()),
            ("match_method", T.StringType()), ("match_confidence", T.StringType()), ("scope", T.StringType()),
            ("scope_method", T.StringType()), ("scope_evidence", T.StringType()), ("metadata_version", T.StringType()),
            ("scope_rules_version", T.StringType())]])
    xw_df = spark.createDataFrame([{k: r.get(k) for k in xw_schema.fieldNames()} for r in xw], xw_schema) \
        .withColumn("canonical_station_id", F.col("historical_id")) \
        .withColumn("metadata_observed_at_utc", F.lit(snap["observed_at_utc"])) \
        .withColumn("gold_run_id", F.lit(rid))
    xw_df.write.mode("overwrite").parquet(ns.hdfs("silver/stations/crosswalk"))
    ev_dir = PROJECT_ROOT / "evidence" / "runs" / rid
    ev_dir.mkdir(parents=True, exist_ok=True)
    xw_df.toPandas().to_csv(ev_dir / "station_crosswalk.csv", index=False)
    timer.mark("crosswalk")

    # ---- endpoint scope on trips
    sc = xw_df.select("historical_id", "scope")
    t = (silver.join(sc.withColumnRenamed("historical_id", "start_station_id").withColumnRenamed("scope", "start_scope"),
                     "start_station_id", "left")
               .join(sc.withColumnRenamed("historical_id", "end_station_id").withColumnRenamed("scope", "end_scope"),
                     "end_station_id", "left"))
    t = (t.withColumn("start_scope", F.when(F.col("start_id_present"), F.coalesce("start_scope", F.lit("unknown"))).otherwise("missing"))
          .withColumn("end_scope", F.when(F.col("end_id_present"), F.coalesce("end_scope", F.lit("unknown"))).otherwise("missing"))
          .withColumn("departure_eligible", F.col("start_scope") == "jersey_city")
          .withColumn("arrival_eligible", F.col("end_scope") == "jersey_city")
          .withColumn("od_internal_eligible", F.col("departure_eligible") & F.col("arrival_eligible"))
          .withColumn("cohort", F.when(F.col("od_internal_eligible"), "internal_jc")
                      .when(F.col("departure_eligible"), F.concat(F.lit("jc_to_"), F.col("end_scope")))
                      .when(F.col("arrival_eligible"), F.concat(F.col("start_scope"), F.lit("_to_jc")))
                      .otherwise(F.concat(F.lit("no_jc_endpoint:"), F.col("start_scope"), F.lit("_to_"), F.col("end_scope"))))
          .withColumn("dep_hour_utc", F.date_trunc("hour", "started_at_utc"))
          .withColumn("arr_hour_utc", F.date_trunc("hour", "ended_at_utc")))
    # trip join must not multiply rows
    n_silver, n_scoped = silver.count(), t.count()
    t.write.mode("overwrite").partitionBy("source_year", "source_month").parquet(ns.hdfs("silver/trips_scoped"))
    t = spark.read.parquet(ns.hdfs("silver/trips_scoped"))
    cohorts = {r["cohort"]: r["count"] for r in t.groupBy("cohort").count().collect()}
    timer.mark("scoped")

    # ---- exposure grid: JC stations x UTC hours of the mode period
    start_local, end_local = period_bounds(cfg, args.mode)
    start_utc = start_local.astimezone(ZoneInfo("UTC")).replace(tzinfo=None)
    end_utc = end_local.astimezone(ZoneInfo("UTC")).replace(tzinfo=None)
    n_hours = int((end_utc - start_utc).total_seconds() // 3600)
    start_epoch = int(start_local.timestamp())
    hours = spark.range(n_hours).select(F.timestamp_seconds(F.lit(start_epoch) + F.col("id") * 3600).alias("hour_start_utc"))
    hours = (hours.withColumn("local_start", F.from_utc_timestamp("hour_start_utc", tzname))
                  .withColumn("utc_offset_h", ((F.col("local_start").cast("long") - F.col("hour_start_utc").cast("long")) / 3600).cast("int"))
                  .withColumn("local_date", F.to_date("local_start"))
                  .withColumn("local_hour", F.hour("local_start"))
                  .withColumn("year_month", F.date_format("local_start", "yyyy-MM")))
    lh = Window.partitionBy("local_date", "local_hour")
    hours = hours.withColumn("dst_repeated_local_hour", F.count(F.lit(1)).over(lh) > 1)
    jc_ids = [r["historical_id"] for r in xw if r["scope"] == "jersey_city"]
    stations = spark.createDataFrame([(s,) for s in jc_ids], "canonical_station_id string")

    dep = (t.filter("departure_eligible").groupBy(F.col("start_station_id").alias("canonical_station_id"),
                                                    F.col("dep_hour_utc").alias("hour_start_utc"))
            .agg(F.count(F.lit(1)).alias("departures")))
    arr = (t.filter("arrival_eligible").groupBy(F.col("end_station_id").alias("canonical_station_id"),
                                                  F.col("arr_hour_utc").alias("hour_start_utc"))
            .agg(F.count(F.lit(1)).alias("arrivals")))
    # exposure: station has >=1 eligible endpoint recorded in that local month (coverage proxy, ADR-007)
    act = (dep.select("canonical_station_id", "hour_start_utc").unionByName(arr.select("canonical_station_id", "hour_start_utc"))
           .withColumn("year_month", F.date_format(F.from_utc_timestamp("hour_start_utc", tzname), "yyyy-MM"))
           .select("canonical_station_id", "year_month").distinct().withColumn("month_exposed", F.lit(True)))
    tail_cut = end_utc - timedelta(seconds=q["extreme_duration_seconds"])
    grid = (stations.crossJoin(hours)
            .join(dep, ["canonical_station_id", "hour_start_utc"], "left")
            .join(arr, ["canonical_station_id", "hour_start_utc"], "left")
            .join(act, ["canonical_station_id", "year_month"], "left")
            .withColumn("month_exposed", F.coalesce("month_exposed", F.lit(False)))
            .withColumn("departures", F.coalesce("departures", F.lit(0)))
            .withColumn("arrivals", F.coalesce("arrivals", F.lit(0)))
            .withColumn("coverage_status",
                        F.when(~F.col("month_exposed"), "unknown_no_activity_in_month")
                         .when(F.col("dst_repeated_local_hour"), "dst_ambiguous")
                         .otherwise("covered"))
            .withColumn("departure_label_status",
                        F.when(F.col("coverage_status") != "covered", F.col("coverage_status"))
                         .when((F.lit(archive_keyed_on) == "ended_at") & (F.col("hour_start_utc") >= F.lit(tail_cut).cast("timestamp")),
                               "partial_tail_trips_end_after_last_archive")
                         .otherwise("complete"))
            .withColumn("arrival_label_status",
                        F.when(F.col("coverage_status") != "covered", F.col("coverage_status"))
                         .when((F.lit(archive_keyed_on) == "started_at") & (F.col("hour_start_utc") < F.lit(start_utc + timedelta(seconds=q["extreme_duration_seconds"])).cast("timestamp")),
                               "partial_head_trips_start_before_first_archive")
                         .otherwise("complete"))
            .withColumn("hour_end_utc", F.col("hour_start_utc") + F.expr("INTERVAL 1 HOUR"))
            .withColumn("dataset_version", F.lit(DATASET_VERSION))
            .withColumn("scope_id", F.lit(ns.scope_id))
            .withColumn("gold_run_id", F.lit(rid))
            .drop("local_start"))
    gpath = ns.hdfs("gold/station_hour")
    grid.repartition("year_month").write.mode("overwrite").partitionBy("year_month").parquet(gpath)
    sh = spark.read.parquet(gpath)
    timer.mark("station_hour")

    # ---- OD (internal JC only), keyed by departure hour
    od = (t.filter("od_internal_eligible")
            .groupBy(F.col("start_station_id").alias("origin_id"), F.col("end_station_id").alias("destination_id"),
                     F.col("dep_hour_utc").alias("departure_hour_utc"))
            .agg(F.count(F.lit(1)).alias("trip_count"))
            .filter((F.col("departure_hour_utc") >= F.lit(start_utc).cast("timestamp")) & (F.col("departure_hour_utc") < F.lit(end_utc).cast("timestamp")))
            .withColumn("local_start", F.from_utc_timestamp("departure_hour_utc", tzname))
            .withColumn("local_hour", F.hour("local_start"))
            .withColumn("local_dow", F.dayofweek("local_start"))
            .withColumn("year_month", F.date_format("local_start", "yyyy-MM"))
            .withColumn("scope_id", F.lit(ns.scope_id)).withColumn("dataset_version", F.lit(DATASET_VERSION))
            .drop("local_start"))
    opath = ns.hdfs("gold/od_hour")
    od.repartition("year_month").write.mode("overwrite").partitionBy("year_month").parquet(opath)
    od = spark.read.parquet(opath)

    # top OD per split period of this mode (the period label is assigned by local departure date)
    mcfg = cfg["modes"][args.mode]
    periods = {"all": [mcfg["reference"][0], mcfg["test"][1]]} | {k: mcfg[k] for k in ("reference", "train", "validation", "test")}
    tops = []
    for pname, (a, b) in periods.items():
        a_utc = datetime.fromisoformat(a).replace(tzinfo=ZoneInfo(tzname)).astimezone(ZoneInfo("UTC")).replace(tzinfo=None)
        b_utc = datetime.fromisoformat(b).replace(tzinfo=ZoneInfo(tzname)).astimezone(ZoneInfo("UTC")).replace(tzinfo=None)
        w = Window.orderBy(F.desc("trip_count"), F.asc("origin_id"), F.asc("destination_id"))
        tops.append(od.filter((F.col("departure_hour_utc") >= F.lit(a_utc).cast("timestamp")) & (F.col("departure_hour_utc") < F.lit(b_utc).cast("timestamp")))
                    .groupBy("origin_id", "destination_id").agg(F.sum("trip_count").alias("trip_count"))
                    .withColumn("rank", F.row_number().over(w)).filter("rank <= 100")
                    .withColumn("period", F.lit(pname)).withColumn("period_start_local", F.lit(a))
                    .withColumn("period_end_local", F.lit(b)))
    top = tops[0]
    for x in tops[1:]:
        top = top.unionByName(x)
    top = top.withColumn("dataset_version", F.lit(DATASET_VERSION)).withColumn("scope_id", F.lit(ns.scope_id))
    top.write.mode("overwrite").parquet(ns.hdfs("gold/top_od"))
    timer.mark("od")

    # ---- reconciliation
    in_window = (F.col("dep_hour_utc") >= F.lit(start_utc).cast("timestamp")) & (F.col("dep_hour_utc") < F.lit(end_utc).cast("timestamp"))
    in_window_arr = (F.col("arr_hour_utc") >= F.lit(start_utc).cast("timestamp")) & (F.col("arr_hour_utc") < F.lit(end_utc).cast("timestamp"))
    elig = t.agg(
        F.sum(F.when(F.col("departure_eligible") & in_window, 1).otherwise(0)).alias("dep_eligible_in_window"),
        F.sum(F.when(F.col("arrival_eligible") & in_window_arr, 1).otherwise(0)).alias("arr_eligible_in_window"),
        F.sum(F.when(F.col("od_internal_eligible") & in_window, 1).otherwise(0)).alias("od_eligible_in_window"),
        F.sum(F.when(F.col("departure_eligible") & ~in_window, 1).otherwise(0)).alias("dep_eligible_outside_window"),
        F.sum(F.when(F.col("arrival_eligible") & ~in_window_arr, 1).otherwise(0)).alias("arr_eligible_outside_window")).first().asDict()
    gold_tot = sh.agg(F.sum("departures").alias("dep"), F.sum("arrivals").alias("arr"),
                      F.count(F.lit(1)).alias("rows"),
                      F.countDistinct("canonical_station_id", "hour_start_utc").alias("distinct_keys")).first().asDict()
    od_tot = od.agg(F.sum("trip_count").alias("trips"), F.count(F.lit(1)).alias("rows"),
                    F.countDistinct("origin_id", "destination_id", "departure_hour_utc").alias("keys")).first().asDict()
    cov = {f"{r['coverage_status']}|dep:{r['departure_label_status']}|arr:{r['arrival_label_status']}": r["count"]
           for r in sh.groupBy("coverage_status", "departure_label_status", "arrival_label_status").count().collect()}
    zero_share = sh.filter("coverage_status = 'covered'").agg(
        F.avg((F.col("departures") == 0).cast("double")).alias("dep_zero_share"),
        F.avg((F.col("arrivals") == 0).cast("double")).alias("arr_zero_share")).first().asDict()
    checks = {
        "trip_scope_join_no_multiplication": n_silver == n_scoped,
        "departures_reconciled": gold_tot["dep"] == elig["dep_eligible_in_window"],
        "arrivals_reconciled": gold_tot["arr"] == elig["arr_eligible_in_window"],
        "station_hour_keys_unique": gold_tot["rows"] == gold_tot["distinct_keys"],
        "station_hour_rows_expected": gold_tot["rows"] == len(jc_ids) * n_hours,
        "od_reconciled": od_tot["trips"] == elig["od_eligible_in_window"],
        "od_keys_unique": od_tot["rows"] == od_tot["keys"],
        "no_hb_or_nyc_in_internal_od": od.join(xw_df.filter("scope != 'jersey_city'").select(F.col("historical_id").alias("origin_id")), "origin_id").count() == 0
                                       and od.join(xw_df.filter("scope != 'jersey_city'").select(F.col("historical_id").alias("destination_id")), "destination_id").count() == 0,
    }
    scope_counts = {}
    for r in xw:
        scope_counts.setdefault(r["scope"], {}).setdefault(r["scope_method"] or "none", 0)
        scope_counts[r["scope"]][r["scope_method"] or "none"] += 1
    report = {
        "run_id": rid, "mode": args.mode, "scope_id": ns.scope_id, "step": "phase05_crosswalk_gold",
        "dataset_version": DATASET_VERSION, "config_sha256": cfg["_config_sha256"],
        "metadata_version": snap["allowlist_version"], "metadata_observed_at_utc": snap["observed_at_utc"],
        "archive_time_partition_check": arch, "archive_keyed_on": archive_keyed_on,
        "period_local": [start_local.isoformat(), end_local.isoformat()],
        "period_utc": [start_utc.isoformat(), end_utc.isoformat()], "n_hours": n_hours,
        "crosswalk": {"distinct_historical_ids": len(xw),
                      "match_methods": {m: sum(1 for r in xw if r["match_method"] == m) for m in {r["match_method"] for r in xw}},
                      "scope_by_method": scope_counts,
                      "jc_stations": len(jc_ids),
                      "unknown_scope_ids": [{"id": r["historical_id"], "name": r["historical_name"], "endpoints": r["start_trips"] + r["end_trips"], "evidence": r["scope_evidence"]} for r in xw if r["scope"] == "unknown"],
                      "inferred_scope_ids": [{"id": r["historical_id"], "name": r["historical_name"], "scope": r["scope"], "evidence": r["scope_evidence"]} for r in xw if r["scope_method"] == "reviewed_inferred_prefix_neighbors"]},
        "trip_cohorts": dict(sorted(cohorts.items(), key=lambda kv: -kv[1])),
        "eligibility_counts": elig, "gold_totals": gold_tot, "od_totals": od_tot,
        "coverage_counts": cov, "covered_zero_share": zero_share,
        "checks": checks, "all_checks_pass": all(checks.values()),
        "outputs": {p: hdfs_du(spark, ns.hdfs(p)) for p in ("silver/stations/crosswalk", "silver/trips_scoped", "gold/station_hour", "gold/od_hour", "gold/top_od")},
        "spark_plan_station_hour": grid._jdf.queryExecution().simpleString()[:4000],
        "timing_s": timer.marks, "spark": spark_env(spark),
    }
    save_evidence(spark, report, ns.hdfs("manifests/gold", f"gold_report_{rid}.json"), f"evidence/runs/{rid}/gold_report.json")
    print(json.dumps({"checks": checks, "cohorts": report["trip_cohorts"], "gold_totals": gold_tot, "od_totals": od_tot,
                      "jc_stations": len(jc_ids), "archive_keyed_on": archive_keyed_on,
                      "unknown_scope": report["crosswalk"]["unknown_scope_ids"],
                      "inferred": report["crosswalk"]["inferred_scope_ids"], "timing": timer.marks}, default=str))
    spark.stop()
    if not report["all_checks_pass"]:
        sys.exit(4)


if __name__ == "__main__":
    main()

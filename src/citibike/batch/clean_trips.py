"""Phase 4: typed parsing, deterministic dedup, DST handling, quality flags -> Silver + quarantine.

  spark-submit .../clean_trips.py --mode jc_smoke

Raw rows = retained + sum(mutually exclusive excluded classes) is asserted (count reconciliation).
Endpoint eligibility (departure/arrival/OD) is NOT decided here: it needs the station scope (Phase 5)."""
from __future__ import annotations

import argparse
import json
import sys

from pyspark.sql import Window, functions as F

from citibike.common.config import PROJECT_ROOT, load_config, mode_months, namespace
from citibike.common.spark_utils import Timer, get_spark, hdfs_du, run_id, save_evidence, spark_env

TS_RE = r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,9})?$"


def local_wall_to_utc(col, tz: str):
    """Resolve a naive America/New_York wall time to UTC without guessing.
    Returns struct(utc, status) with status in {ok, ambiguous, nonexistent, unparsed}."""
    assert tz == "America/New_York", "offset candidates below are specific to America/New_York"
    cand_edt = col + F.expr("INTERVAL 4 HOURS")   # wall = utc - 4h (EDT)
    cand_est = col + F.expr("INTERVAL 5 HOURS")   # wall = utc - 5h (EST)
    ok_edt = F.from_utc_timestamp(cand_edt, tz) == col
    ok_est = F.from_utc_timestamp(cand_est, tz) == col
    status = (F.when(col.isNull(), F.lit("unparsed"))
              .when(ok_edt & ok_est, F.lit("ambiguous"))
              .when(ok_edt | ok_est, F.lit("ok"))
              .otherwise(F.lit("nonexistent")))
    # ambiguous: take the first occurrence (EDT); the row is flagged and its hour gets coverage dst_ambiguous.
    utc = F.when(ok_edt, cand_edt).when(ok_est, cand_est)
    return utc, status


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    args = ap.parse_args(argv)
    cfg = load_config()
    q = json.loads((PROJECT_ROOT / "configs" / "quality_rules.json").read_text())
    ns = namespace(cfg, args.mode)
    rid = run_id(f"clean_{args.mode}")
    tz = cfg["timezone"]
    spark = get_spark(f"citibike_clean_{args.mode}")
    timer = Timer()

    months = mode_months(cfg, args.mode)
    paths = [ns.hdfs("bronze/trips_csv", f"year={m[:4]}/month={m[5:]}") for m in months]
    raw = (spark.read.option("header", True).option("inferSchema", False).option("mode", "PERMISSIVE")
           .option("multiLine", False).csv(paths))
    missing = [c for c in q["required_columns"] if c not in raw.columns]
    if missing:
        raise SystemExit(f"schema adapter needed: missing columns {missing}; got {raw.columns}")
    extra_cols = [c for c in raw.columns if c not in q["required_columns"]]
    orig_cols = list(raw.columns)

    df = (raw
          .withColumn("source_file", F.input_file_name())
          .withColumn("source_year", F.regexp_extract("source_file", r"year=(\d{4})", 1).cast("int"))
          .withColumn("source_month", F.regexp_extract("source_file", r"month=(\d{2})", 1).cast("int"))
          .withColumn("row_sha256", F.sha2(F.concat_ws("\u0001", *[F.coalesce(F.col(c), F.lit("\u0000")) for c in orig_cols]), 256)))

    for side in ("started", "ended"):
        c = F.col(f"{side}_at")
        wall = F.when(c.rlike(TS_RE), c.cast("timestamp"))
        df = df.withColumn(f"{side}_at_local", wall)
        utc, st = local_wall_to_utc(F.col(f"{side}_at_local"), tz)
        df = df.withColumn(f"{side}_at_utc", utc).withColumn(f"{side}_tz_status", st)

    df = df.withColumn("duration_s", F.col("ended_at_utc").cast("double") - F.col("started_at_utc").cast("double"))
    for side in ("start", "end"):
        lat, lng = F.col(f"{side}_lat").cast("double"), F.col(f"{side}_lng").cast("double")
        box = q["coordinate_sanity_box"]
        df = (df.withColumn(f"{side}_lat_d", lat).withColumn(f"{side}_lng_d", lng)
              .withColumn(f"{side}_coord_valid", lat.isNotNull() & lng.isNotNull() & (lat != 0) & (lng != 0)
                          & lat.between(box["lat_min"], box["lat_max"]) & lng.between(box["lng_min"], box["lng_max"]))
              .withColumn(f"{side}_id_present", F.length(F.trim(F.coalesce(F.col(f"{side}_station_id"), F.lit("")))) > 0))

    parse_fail = (F.col("started_tz_status") == "unparsed") | (F.col("ended_tz_status") == "unparsed")
    dst_nonexist = (F.col("started_tz_status") == "nonexistent") | (F.col("ended_tz_status") == "nonexistent")
    df = df.withColumn("_pre_ok", ~parse_fail & ~dst_nonexist)

    # deterministic dedup among rows that parsed
    # rows failing parse/DST are excluded before dedup, so the windows run over _pre_ok rows only
    w = Window.partitionBy("ride_id").orderBy(F.col("started_at_utc").asc_nulls_last(), F.col("row_sha256").asc())
    pre = df.filter("_pre_ok")
    pre = (pre.withColumn("_rank", F.row_number().over(w))
              .withColumn("_group_n", F.count(F.lit(1)).over(Window.partitionBy("ride_id")))
              .withColumn("_kept_hash", F.first("row_sha256").over(w))
              .withColumn("_group_distinct", F.size(F.collect_set("row_sha256").over(Window.partitionBy("ride_id")))))
    bad = (df.filter(~F.col("_pre_ok")).withColumn("_rank", F.lit(None).cast("int"))
             .withColumn("_group_n", F.lit(None).cast("long")).withColumn("_kept_hash", F.lit(None).cast("string"))
             .withColumn("_group_distinct", F.lit(None).cast("int")))
    df = pre.unionByName(bad)

    reason = (F.when(parse_fail, "timestamp_parse_failure")
              .when(dst_nonexist, "dst_nonexistent_local_time")
              .when((F.col("_rank") > 1) & (F.col("row_sha256") == F.col("_kept_hash")), "duplicate_ride_id_identical")
              .when(F.col("_rank") > 1, "duplicate_ride_id_conflict_not_selected")
              .when(F.col("duration_s") <= 0, "nonpositive_duration")
              .when(F.col("duration_s") > q["extreme_duration_seconds"], "extreme_duration"))
    df = (df.withColumn("exclusion_reason", reason)
            .withColumn("dst_ambiguous", (F.col("started_tz_status") == "ambiguous") | (F.col("ended_tz_status") == "ambiguous"))
            .withColumn("dup_conflict_group", F.coalesce(F.col("_group_distinct") > 1, F.lit(False)))
            .withColumn("quality_rules_version", F.lit(q["quality_rules_version"]))
            .withColumn("clean_run_id", F.lit(rid)))
    df = df.drop("_pre_ok", "_rank", "_kept_hash")
    df.cache()

    # ---- reconciliation & profile
    n_raw = raw.count()
    n_after = df.count()
    reasons = {r["exclusion_reason"] or "RETAINED": r["count"]
               for r in df.groupBy("exclusion_reason").count().collect()}
    retained = reasons.get("RETAINED", 0)
    excluded = sum(v for k, v in reasons.items() if k != "RETAINED")
    overlap = df.filter(F.col("exclusion_reason").isNotNull()).agg(
        F.sum(F.when((F.col("exclusion_reason") != "nonpositive_duration") & (F.col("duration_s") <= 0), 1).otherwise(0)).alias("excluded_other_reason_but_also_nonpositive"),
        F.sum(F.when(F.col("exclusion_reason").startswith("duplicate") & (F.col("duration_s") > q["extreme_duration_seconds"]), 1).otherwise(0)).alias("duplicate_and_extreme")).first().asDict()
    per_file = [r.asDict() for r in df.groupBy("source_year", "source_month", "source_file")
                .agg(F.count(F.lit(1)).alias("raw_rows"),
                     F.sum(F.when(F.col("exclusion_reason").isNull(), 1).otherwise(0)).alias("retained_rows"))
                .orderBy("source_year", "source_month").collect()]

    def null_profile(frame, cols):
        return frame.agg(*[F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).alias(c)
                           for c in cols]).first().asDict()

    kept = df.filter(F.col("exclusion_reason").isNull())
    ref = cfg["modes"][args.mode]["reference"]
    ref_kept = kept.filter((F.col("started_at_local") >= F.lit(ref[0]).cast("timestamp")) &
                           (F.col("started_at_local") < F.lit(ref[1]).cast("timestamp")))
    qs = ref_kept.approxQuantile("duration_s", [0.0, 0.01, 0.5, 0.99, 0.999, 1.0], 0.0) if ref_kept.limit(1).count() else []
    hour_profile = {r["h"]: r["n"] for r in kept.groupBy(F.hour("started_at_local").alias("h")).agg(F.count(F.lit(1)).alias("n")).collect()}
    conflict_groups = df.filter("dup_conflict_group").select("ride_id").distinct().count()
    tz_status = {f"{r['started_tz_status']}|{r['ended_tz_status']}": r["count"]
                 for r in df.groupBy("started_tz_status", "ended_tz_status").count().collect()}
    fingerprint = kept.agg(F.sum(F.xxhash64("row_sha256").cast("decimal(38,0)")).alias("fp")).first()["fp"]
    timer.mark("profiled")

    # ---- write Silver (retained) and quarantine (excluded, with reason)
    keep_cols = (["ride_id", "rideable_type", "member_casual",
                  "start_station_id", "start_station_name", "end_station_id", "end_station_name",
                  "started_at", "ended_at", "started_at_local", "ended_at_local", "started_at_utc", "ended_at_utc",
                  "duration_s", "start_lat_d", "start_lng_d", "end_lat_d", "end_lng_d",
                  "start_coord_valid", "end_coord_valid", "start_id_present", "end_id_present",
                  "dst_ambiguous", "dup_conflict_group", "row_sha256", "source_file", "source_year", "source_month",
                  "quality_rules_version", "clean_run_id"] + extra_cols)
    silver_path = ns.hdfs("silver/trips")
    (kept.select(*keep_cols).repartition("source_year", "source_month")
         .write.mode("overwrite").partitionBy("source_year", "source_month").parquet(silver_path))
    quarantine_path = ns.hdfs("quarantine/trips", rid)
    df.filter(F.col("exclusion_reason").isNotNull()).select(*keep_cols, "exclusion_reason", "started_tz_status",
                                                             "ended_tz_status").write.mode("overwrite").parquet(quarantine_path)
    conflicts_path = ns.hdfs("quarantine/trips_dup_conflicts", rid)
    df.filter("dup_conflict_group").select(*keep_cols, "exclusion_reason").write.mode("overwrite").parquet(conflicts_path)
    timer.mark("written")
    n_silver = spark.read.parquet(silver_path).count()

    report = {
        "run_id": rid, "mode": args.mode, "scope_id": ns.scope_id, "step": "phase04_clean_trips",
        "quality_rules_version": q["quality_rules_version"], "config_sha256": cfg["_config_sha256"],
        "input_paths": paths, "columns_raw": orig_cols, "extra_columns_preserved": extra_cols,
        "raw_rows": n_raw, "rows_after_flagging": n_after,
        "retained_rows": retained, "excluded_rows_distinct": excluded,
        "excluded_by_primary_reason": {k: v for k, v in reasons.items() if k != "RETAINED"},
        "reconciliation_ok": n_raw == n_after == retained + excluded,
        "overlap_secondary_flags": overlap,
        "silver_rows_read_back": n_silver, "silver_matches_retained": n_silver == retained,
        "per_file": per_file,
        "null_or_empty_raw": null_profile(raw, orig_cols),
        "null_or_empty_retained": null_profile(kept, ["start_station_id", "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng"]),
        "retained_flag_counts": kept.agg(
            F.sum(F.when(~F.col("start_id_present"), 1).otherwise(0)).alias("missing_start_station_id"),
            F.sum(F.when(~F.col("end_id_present"), 1).otherwise(0)).alias("missing_end_station_id"),
            F.sum(F.when(~F.col("start_coord_valid"), 1).otherwise(0)).alias("start_coord_invalid"),
            F.sum(F.when(~F.col("end_coord_valid"), 1).otherwise(0)).alias("end_coord_invalid"),
            F.sum(F.when(F.col("dst_ambiguous"), 1).otherwise(0)).alias("dst_ambiguous"),
            F.countDistinct("ride_id").alias("distinct_ride_id")).first().asDict(),
        "timezone_status_counts": tz_status,
        "duplicate_conflict_groups": conflict_groups,
        "reference_block_duration_quantiles_s": dict(zip(["p0", "p1", "p50", "p99", "p99.9", "p100"], qs)),
        "retained_started_local_hour_profile": dict(sorted(hour_profile.items())),
        "retained_started_local_range": kept.agg(F.min("started_at_local").alias("min"), F.max("started_at_local").alias("max")).first().asDict(),
        "silver_fingerprint_sum_xxhash64": str(fingerprint),
        "outputs": {"silver": hdfs_du(spark, silver_path), "quarantine": hdfs_du(spark, quarantine_path),
                    "dup_conflicts": hdfs_du(spark, conflicts_path)},
        "timing_s": timer.marks, "spark": spark_env(spark),
    }
    save_evidence(spark, report, ns.hdfs("manifests/quality", f"quality_report_{rid}.json"),
                  f"evidence/runs/{rid}/quality_report.json")
    print(json.dumps({k: report[k] for k in ("raw_rows", "retained_rows", "excluded_by_primary_reason",
                                             "reconciliation_ok", "silver_matches_retained",
                                             "silver_fingerprint_sum_xxhash64", "timing_s")}, default=str))
    if not (report["reconciliation_ok"] and report["silver_matches_retained"]):
        sys.exit(3)
    spark.stop()


if __name__ == "__main__":
    main()

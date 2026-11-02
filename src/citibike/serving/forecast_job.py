"""Phase 11: next-full-hour forecast with the active (selected) models -> PostgreSQL.

  spark-submit .../forecast_job.py --mode jc_smoke [--target-start 2026-10-31T13:00:00Z]

Features for the target hour come only from its local calendar and the frozen reference artifacts
(identical columns to training). generated_at < target_start is enforced by a DB CHECK constraint.
Rerun for the same (model_version, station, target) is a no-op (ON CONFLICT DO NOTHING): the first
issued forecast stands. Live-only GBFS stations unknown to the model get no forecast (shown as
unavailable in the web), never 0. GBFS live counts are NOT used as features."""
from __future__ import annotations

import argparse
import json
import os
import urllib.parse
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import psycopg
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressionModel, RandomForestRegressionModel
from pyspark.sql import functions as F

from citibike.common.config import load_config, namespace
from citibike.common.io_utils import http_get
from citibike.common.spark_utils import get_spark, hdfs_read_text, run_id, save_evidence
from citibike.features.external import (HOL_FEATURES, WX_FEATURES, holiday_flags, load_external_config, merge_hourly,
                                        target_hour_weather)
from citibike.models.train_eval import prepare


def external_features_at_issue(target_utc: datetime, local_date) -> dict:
    """Weather for the target hour from the Open-Meteo *forecast* API (fetched now, before target start) and the
    holiday flags of the target local date. Raises if weather is unavailable: no silent fallback to f1 inputs."""
    ext = load_external_config()
    w = ext["weather"]
    params = {"latitude": w["latitude"], "longitude": w["longitude"], "hourly": ",".join(w["hourly_variables"]),
              "timezone": w["timezone"], "past_days": 1, "forecast_days": 2}
    # issued at HH:05 for HH+1:00 -> up to ~6.5 min of backoff still leaves the forecast well before target start
    # (Open-Meteo answered 503 "service is overloaded" from the server region on 2026-11-02)
    body, _ = http_get(w["live_endpoint"] + "?" + urllib.parse.urlencode(params), timeout=60, max_attempts=7, base_backoff=10.0)
    series = merge_hourly([json.loads(body)])
    wx = target_hour_weather(series, target_utc.astimezone(timezone.utc).replace(tzinfo=None))
    if wx is None:
        raise SystemExit("weather for target hour unavailable from Open-Meteo forecast API")
    hol = holiday_flags(local_date, local_date + timedelta(days=1))[local_date]
    return {**wx, "hol_is_holiday": hol["hol_is_holiday"], "hol_adjacent": hol["hol_adjacent"], "hol_name": hol["hol_name"]}


def pg_dsn():
    return (f"host={os.environ.get('PG_HOST', 'postgres')} port=5432 dbname=citibike user=citibike_admin "
            f"password={os.environ['PG_ADMIN_PASSWORD']}")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    ap.add_argument("--target-start", default=None, help="UTC hour start; default = next full hour")
    ap.add_argument("--variant", choices=["f1", "f2", "f3"], default=os.environ.get("FORECAST_VARIANT", "f1"),
                    help="f1 = ACTIVE.json (live model); f2/f3 = ACTIVE_<variant>.json (served side by side, live f1 untouched)")
    args = ap.parse_args(argv)
    cfg = load_config()
    ns = namespace(cfg, args.mode)
    tz = ZoneInfo(cfg["timezone"])
    rid = run_id(f"forecast_{args.mode}" + ("" if args.variant == "f1" else f"_{args.variant}"))
    generated_at = datetime.now(timezone.utc)
    if args.target_start:
        target = datetime.fromisoformat(args.target_start.replace("Z", "+00:00")).astimezone(timezone.utc)
    else:
        target = generated_at.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    if not generated_at < target:
        raise SystemExit(f"refusing: generated_at {generated_at} is not before target_start {target}")
    local = target.astimezone(tz)
    dow = (local.isoweekday() % 7) + 1                    # Spark dayofweek: 1=Sun..7=Sat
    how = (dow - 1) * 24 + local.hour
    spark = get_spark(f"citibike_forecast_{args.mode}")
    registry = json.loads(hdfs_read_text(spark, ns.hdfs("models", "ACTIVE.json" if args.variant == "f1" else f"ACTIVE_{args.variant}.json")))
    contract = json.loads(hdfs_read_text(spark, ns.hdfs("models", registry["nmf_version"], "feature_contract.json")))
    n_station_vals = int(contract["categorical"]["station_idx"])

    feat = spark.read.parquet(ns.hdfs("gold/features")).filter(F.col("hour_of_week") == how)
    keep = [c for c in feat.columns if c.startswith(("baseline_", "ref_", "nmf")) or c in ("canonical_station_id", "station_idx", "hour_of_week")]
    lookup = feat.select(*keep).dropDuplicates(["canonical_station_id"])
    x = (lookup.withColumn("local_hour", F.lit(local.hour)).withColumn("local_dow", F.lit(dow))
               .withColumn("is_weekend", F.lit(int(dow in (1, 7)))))
    needed = {c for sel in registry["selected"].values() for c in sel["features"]}
    external = {}
    if needed & set(WX_FEATURES + HOL_FEATURES):        # f2 model: same mapping as training (features/external.py)
        external = external_features_at_issue(target, local.date())
        for c in WX_FEATURES + HOL_FEATURES:
            x = x.withColumn(c, F.lit(float(external[c]) if c in WX_FEATURES else int(external[c])))
    x = prepare(x, n_station_vals)
    xw = (spark.read.parquet(ns.hdfs("silver/stations/crosswalk")).filter("scope = 'jersey_city'")
          .select("canonical_station_id", "gbfs_station_id"))
    out = x.join(xw, "canonical_station_id", "left")
    for target_name, sel in registry["selected"].items():
        if "station_idx_f" in sel["features"]:
            # f3 walk-forward encoder (models/walkforward.py with_fold_station_idx): stations in the final fit keep their
            # index, all others share the unseen bucket n_station_vals - 1
            seen = sorted(sel.get("stations_seen") or [])
            out = (out.withColumn("station_idx_f", F.when(F.col("canonical_station_id").isin(seen), F.col("station_idx"))
                                                    .otherwise(F.lit(float(n_station_vals - 1))))
                      .withMetadata("station_idx_f", {"ml_attr": {"type": "nominal", "name": "station_idx_f", "num_vals": n_station_vals}}))
        cls = RandomForestRegressionModel if sel["name"].startswith("rf") else GBTRegressionModel
        model = cls.load(sel["hdfs_path"])
        asm = VectorAssembler(inputCols=sel["features"], outputCol="features")
        out = (model.transform(asm.transform(out)).drop("features")
               .withColumn(f"pred_{target_name}", F.greatest(F.col("prediction"), F.lit(0.0))).drop("prediction"))
    rows = out.select("canonical_station_id", "gbfs_station_id", "pred_departures", "pred_arrivals").collect()
    seen_any = {s for sel in registry["selected"].values() for s in (sel.get("stations_seen") or [])}
    with psycopg.connect(pg_dsn()) as conn, conn.cursor() as cur:
        inserted = 0
        for r in rows:
            cur.execute(f"""INSERT INTO {ns.pg_schema}.forecast (model_version, canonical_station_id, target_start_utc, target_end_utc,
                              gbfs_station_id, predicted_departures, predicted_arrivals, generated_at_utc, feature_version, horizon_hours,
                              fitting_cutoff_local, metric_label, live_label, forecast_run_id)
                            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,1,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                        (registry["model_version"], r["canonical_station_id"], target, target + timedelta(hours=1), r["gbfs_station_id"],
                         r["pred_departures"], r["pred_arrivals"], generated_at, registry["feature_version"],
                         registry["fitting_cutoff_local"], registry["metric_label"], registry["live_label"], rid))
            inserted += cur.rowcount
        cur.execute(f"""INSERT INTO {ns.pg_schema}.forecast_runs (forecast_run_id, model_version, generated_at_utc, target_start_utc, n_rows, status)
                        VALUES (%s,%s,%s,%s,%s,%s)""", (rid, registry["model_version"], generated_at, target, inserted,
                                                       "OK" if inserted else "NOOP_ALREADY_ISSUED"))
        conn.commit()
    rep = {"run_id": rid, "mode": args.mode, "variant": args.variant, "model_version": registry["model_version"], "live_label": registry["live_label"],
           "generated_at_utc": generated_at.isoformat(), "target_start_utc": target.isoformat(), "target_local": local.isoformat(),
           "hour_of_week": how, "stations_forecast": len(rows), "inserted": inserted, "external_inputs": external or None,
           "stations_in_unseen_bucket": sorted(r["canonical_station_id"] for r in rows if seen_any and r["canonical_station_id"] not in seen_any),
           "sum_pred_departures": sum(r["pred_departures"] for r in rows), "sum_pred_arrivals": sum(r["pred_arrivals"] for r in rows)}
    save_evidence(spark, rep, None, f"evidence/runs/{rid}/forecast_report.json")
    print(json.dumps(rep))
    spark.stop()


if __name__ == "__main__":
    main()

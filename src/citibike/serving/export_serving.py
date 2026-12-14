"""Phase 11 (batch part): export bounded aggregates from Gold/models to PostgreSQL for the web.

  spark-submit .../export_serving.py --mode jc_smoke

Heavy data stays in HDFS; only small, pre-aggregated tables go to PG. All tables are replaced
inside ONE transaction, so the web never reads a half-written export (MVCC)."""
from __future__ import annotations

import argparse
import json
import os
import sys

import psycopg
from pyspark.sql import functions as F

from citibike.common.config import load_config, namespace
from citibike.common.spark_utils import Timer, get_spark, hdfs_read_text, run_id, save_evidence


ROW_LEVEL_LIMIT = 200_000


def pg_dsn():
    return (f"host={os.environ.get('PG_HOST', 'postgres')} port=5432 dbname=citibike user=citibike_admin "
            f"password={os.environ['PG_ADMIN_PASSWORD']}")


def copy_rows(cur, table, cols, rows):
    with cur.copy(f"COPY {table} ({', '.join(cols)}) FROM STDIN") as cp:
        for r in rows:
            cp.write_row([r[c] for c in cols])
    return len(rows)


PRED_COLS = ["model_version", "target", "model_name", "canonical_station_id", "hour_start_utc", "local_date", "local_hour",
             "actual", "prediction", "granularity", "n_station_hours"]


def aggregated_predictions(preds):
    """all_hour totals (sum over stations per hour) + station_day sums, for modes too large for row-level export."""
    keys = ["model_version", "target", "model_name"]
    all_hour = (preds.groupBy(*keys, "hour_start_utc", "local_date", "local_hour")
                .agg(F.sum("actual").alias("actual"), F.sum("prediction").alias("prediction"), F.count(F.lit(1)).alias("n_station_hours"))
                .withColumn("canonical_station_id", F.lit("__ALL__")).withColumn("granularity", F.lit("all_hour")))
    st_day = (preds.groupBy(*keys, "canonical_station_id", "local_date")
              .agg(F.sum("actual").alias("actual"), F.sum("prediction").alias("prediction"), F.count(F.lit(1)).alias("n_station_hours"))
              .withColumn("hour_start_utc", F.to_utc_timestamp(F.col("local_date").cast("timestamp"), "America/New_York"))
              .withColumn("local_hour", F.lit(None).cast("int")).withColumn("granularity", F.lit("station_day")))
    return all_hour.select(*PRED_COLS).unionByName(st_day.select(*PRED_COLS))


def walkforward_metrics(registry, wf) -> list:
    """f3: model_metrics rows from the walk-forward manifest (split = 'walkforward'; slices carry MAE only)."""
    mv, lab, rows = registry["model_version"], registry["metric_label"], []
    def add(r, slice_, metrics=("mae",)):
        for met in metrics:
            rows.append({"model_version": mv, "metric_label": lab, "split": "walkforward", "target": r["target"],
                         "model_name": r["model_name"], "slice": slice_, "metric": met, "n": int(r["n"]), "value": float(r[met])})
    for r in wf["pooled"]:
        add(r, "all", ("mae", "rmse", "mean_actual", "mean_pred"))
    for r in wf["per_fold"]:
        add(r, f"fold={r['fold_month']}")
    for r in wf["per_season"]:
        add(r, f"season={r['season']}")
    for r in wf["per_peak"]:
        add(r, f"peak={r['is_peak']}")
    for r in wf["per_volume_cohort"]:
        add(r, f"volume_cohort={r['volume_cohort']}")
    for target, pairs in wf["paired_day_bootstrap"].items():
        for pair, b in pairs.items():
            for met, val in (("mae_diff", b["mae_diff"]), ("ci95_low", b["ci95"][0]), ("ci95_high", b["ci95"][1])):
                rows.append({"model_version": mv, "metric_label": lab, "split": "walkforward", "target": target, "model_name": pair,
                             "slice": "paired_day_bootstrap", "metric": met, "n": int(b["n_days"]), "value": float(val)})
    return rows


def holdout_metrics(registry) -> list:
    """f3: model_metrics rows (split = 'holdout') from the latest ADR-016 holdout evidence (walkforward.py --stage holdout).
    The holdout is reported only; it never enters selection."""
    from pathlib import Path
    runs = sorted((Path(__file__).resolve().parents[3] / "evidence" / "runs").glob("*_walkforward_holdout_*/walkforward_holdout.json"))
    if not runs:
        return []
    ho = json.loads(runs[-1].read_text())
    mv, lab, rows = registry["model_version"], registry["metric_label"], []
    for r in ho["pooled"]:
        for met in ("mae", "rmse", "mean_actual", "mean_pred"):
            rows.append({"model_version": mv, "metric_label": lab, "split": "holdout", "target": r["target"],
                         "model_name": r["model_name"], "slice": "all", "metric": met, "n": int(r["n"]), "value": float(r[met])})
    for target, pairs in ho["paired_day_bootstrap"].items():
        for pair, b in pairs.items():
            for met, val in (("mae_diff", b["mae_diff"]), ("ci95_low", b["ci95"][0]), ("ci95_high", b["ci95"][1])):
                rows.append({"model_version": mv, "metric_label": lab, "split": "holdout", "target": target, "model_name": pair,
                             "slice": "paired_day_bootstrap", "metric": met, "n": int(b["n_days"]), "value": float(val)})
    print(f"[export] holdout metrics from {runs[-1].parent.name}: {len(rows)} rows", flush=True)
    return rows


def model_tables(preds, registry, test_report, manifest) -> dict:
    """test_predictions (row-level or aggregated) + model_metrics rows for one model_version."""
    out = {}
    n_pred_rows = preds.count()
    keys = ["model_version", "target", "model_name"]
    if n_pred_rows <= ROW_LEVEL_LIMIT:
        out["test_predictions"] = [r.asDict() for r in preds.select(*keys, "canonical_station_id", "hour_start_utc", "local_date",
                                      "local_hour", "actual", "prediction").withColumn("granularity", F.lit("station_hour"))
                                      .withColumn("n_station_hours", F.lit(1)).collect()]
    else:   # aggregate in Spark; row-level predictions remain in HDFS gold/predictions_test
        out["test_predictions"] = [r.asDict() for r in aggregated_predictions(preds).collect()]
    mv = registry["model_version"]
    metrics = []
    for target, models in test_report["test_metrics"].items():
        for name, m in models.items():
            for met in ("mae", "rmse"):
                metrics.append({"model_version": mv, "metric_label": registry["metric_label"], "split": "test", "target": target,
                                "model_name": name, "slice": "all", "metric": met, "n": int(m["n"]), "value": m[met]})
        for name, v in test_report["slices"][target]["macro_station_mae"].items():
            metrics.append({"model_version": mv, "metric_label": registry["metric_label"], "split": "test", "target": target,
                            "model_name": name, "slice": "macro_station", "metric": "mae", "n": None, "value": v})
        for grp in [g for g in ("peak", "weekend", "volume_cohort", "station_known", "holiday", "wet_hour") if g in test_report["slices"][target]]:
            for key, v in test_report["slices"][target][grp].items():
                name, val = key.split("|", 1)
                metrics.append({"model_version": mv, "metric_label": registry["metric_label"], "split": "test", "target": target,
                                "model_name": name, "slice": f"{grp}={val}", "metric": "mae", "n": v["n"], "value": v["mae"]})
    for target, rs in manifest["results"].items():
        for r in rs:
            for met in ("mae", "rmse"):
                metrics.append({"model_version": mv, "metric_label": registry["metric_label"], "split": "validation", "target": target,
                                "model_name": r["name"], "slice": "all", "metric": met, "n": int(r["validation"]["n"]), "value": r["validation"][met]})
    for target, pairs in test_report["paired_day_bootstrap"].items():
        for pair, b in pairs.items():
            for met, val in (("mae_diff", b["mae_diff"]), ("ci95_low", b["ci95"][0]), ("ci95_high", b["ci95"][1])):
                metrics.append({"model_version": mv, "metric_label": registry["metric_label"], "split": "test", "target": target,
                                "model_name": pair, "slice": "paired_day_bootstrap", "metric": met, "n": b["n_days"], "value": val})
    out["model_metrics"] = metrics
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    ap.add_argument("--variant", choices=["f1", "f2", "f3"], default="f1",
                    help="f2/f3: export only that variant's model tables (metrics, test or walk-forward predictions) + model_variant row")
    args = ap.parse_args(argv)
    cfg = load_config()
    ns = namespace(cfg, args.mode)
    schema = ns.pg_schema
    rid = run_id(f"export_{args.mode}")
    spark = get_spark(f"citibike_export_{args.mode}")
    timer = Timer()

    if args.variant != "f1":
        return export_variant(spark, ns, schema, args, rid, timer)
    feat = spark.read.parquet(ns.hdfs("gold/features"))
    covered = feat.filter("coverage_status = 'covered'")
    xw = spark.read.parquet(ns.hdfs("silver/stations/crosswalk")).filter("scope = 'jersey_city'")
    dataset_version = feat.select("dataset_version").first()["dataset_version"]
    registry = json.loads(hdfs_read_text(spark, ns.hdfs("models", "ACTIVE.json")))
    mv = registry["model_version"]
    test_report = json.loads(hdfs_read_text(spark, ns.hdfs("manifests/models", f"test_report_{registry['created_run_id']}.json")))
    manifest = json.loads(hdfs_read_text(spark, ns.hdfs("models", "experiment_manifest.json")))
    contract = json.loads(hdfs_read_text(spark, ns.hdfs("models", registry["nmf_version"], "feature_contract.json")))

    ref = covered.filter("split = 'reference'").groupBy("canonical_station_id").agg(
        F.avg(F.when(F.col("dep_label_ok"), F.col("departures"))).alias("ref_departures_mean"),
        F.avg(F.when(F.col("arr_label_ok"), F.col("arrivals"))).alias("ref_arrivals_mean"))
    tot = covered.groupBy("canonical_station_id").agg(F.sum("departures").alias("total_departures"),
                                                      F.sum("arrivals").alias("total_arrivals"))
    dim = (xw.select("canonical_station_id", F.col("historical_name").alias("station_name"), F.col("hist_lat").alias("lat"),
                     F.col("hist_lng").alias("lon"), "gbfs_station_id", "scope", "scope_method", "match_method",
                     "metadata_version", "first_seen_utc", "last_seen_utc")
             .join(ref, "canonical_station_id", "left").join(tot, "canonical_station_id", "left")
             .withColumn("dataset_version", F.lit(dataset_version)))
    heat = covered.groupBy("local_dow", "local_hour").agg(F.sum("departures").alias("departures"), F.sum("arrivals").alias("arrivals"),
                                                          F.count(F.lit(1)).alias("covered_hours")).withColumn("dataset_version", F.lit(dataset_version))
    sheat = covered.groupBy("canonical_station_id", "local_dow", "local_hour").agg(
        F.sum("departures").alias("departures"), F.sum("arrivals").alias("arrivals"), F.count(F.lit(1)).alias("covered_hours"))
    top = spark.read.parquet(ns.hdfs("gold/top_od")).select("period", "rank", "origin_id", "destination_id", "trip_count",
                                                             "period_start_local", "period_end_local", "dataset_version")
    odp = (spark.read.parquet(ns.hdfs("gold/od_hour")).withColumn("is_weekend", F.col("local_dow").isin(1, 7))
           .groupBy("origin_id", "destination_id", "local_hour", "is_weekend").agg(F.sum("trip_count").alias("trip_count")))
    coh = spark.read.parquet(ns.hdfs("silver/trips_scoped")).groupBy("cohort").agg(F.count(F.lit(1)).alias("trips")).withColumn("dataset_version", F.lit(dataset_version))
    preds = spark.read.parquet(ns.hdfs("gold/predictions_test"))

    tables = {
        "dim_station": [r.asDict() for r in dim.collect()],
        "hist_heatmap": [r.asDict() for r in heat.collect()],
        "hist_station_heatmap": [r.asDict() for r in sheat.collect()],
        "top_od": [r.asDict() for r in top.collect()],
        "od_hour_profile": [r.asDict() for r in odp.collect()],
        "boundary_cohorts": [r.asDict() for r in coh.collect()],
    }
    tables |= model_tables(preds, registry, test_report, manifest)
    nmf_rows, edge_rows = [], []
    for k in contract["nmf_features"]:
        W = json.loads(hdfs_read_text(spark, ns.hdfs("models", registry["nmf_version"], f"k{k}_W.json")))
        H = json.loads(hdfs_read_text(spark, ns.hdfs("models", registry["nmf_version"], f"k{k}_H.json")))
        edges = json.loads(hdfs_read_text(spark, ns.hdfs("models", registry["nmf_version"], f"k{k}_edges.json")))
        for t, row in enumerate(W):
            for c, w in enumerate(row):
                nmf_rows.append({"nmf_version": registry["nmf_version"], "k": int(k), "component": c, "hour_of_week": t, "weight": w})
        for c, h in enumerate(H):
            order = sorted(range(len(h)), key=lambda j: -h[j])[:15]
            for rank, j in enumerate(order, 1):
                edge_rows.append({"nmf_version": registry["nmf_version"], "k": int(k), "component": c, "rank": rank,
                                  "origin_id": edges[j][0], "destination_id": edges[j][1], "weight": h[j]})
    tables["nmf_patterns"], tables["nmf_top_edges"] = nmf_rows, edge_rows
    timer.mark("collected")

    counts = {}
    with psycopg.connect(pg_dsn()) as conn, conn.cursor() as cur:
        for t, rows in tables.items():
            if t in ("model_metrics", "test_predictions"):     # keep rows of served variants (e.g. f2)
                cur.execute(f"DELETE FROM {schema}.{t} WHERE model_version NOT IN "
                            f"(SELECT model_version FROM {schema}.model_variant WHERE variant <> 'f1')")
            else:
                cur.execute(f"DELETE FROM {schema}.{t}")
            counts[t] = copy_rows(cur, f"{schema}.{t}", list(rows[0].keys()), rows) if rows else 0
        cur.execute(f"""INSERT INTO {schema}.active_model (singleton, model_version, registry, activated_at_utc) VALUES (true, %s, %s, now())
                        ON CONFLICT (singleton) DO UPDATE SET model_version=EXCLUDED.model_version, registry=EXCLUDED.registry, activated_at_utc=now()""",
                    (mv, json.dumps(registry)))
        cur.execute(f"INSERT INTO {schema}.export_runs (export_run_id, dataset_version, model_version, row_counts) VALUES (%s,%s,%s,%s)",
                    (rid, dataset_version, mv, json.dumps(counts)))
        conn.commit()
    timer.mark("loaded")
    # lineage spot check: PG totals equal Gold totals
    with psycopg.connect(pg_dsn()) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT sum(departures), sum(arrivals) FROM {schema}.hist_heatmap")
        pg_dep, pg_arr = cur.fetchone()
    g = covered.agg(F.sum("departures").alias("d"), F.sum("arrivals").alias("a")).first()
    lineage = {"pg_heatmap_departures": int(pg_dep), "gold_covered_departures": int(g["d"]),
               "pg_heatmap_arrivals": int(pg_arr), "gold_covered_arrivals": int(g["a"]),
               "match": int(pg_dep) == int(g["d"]) and int(pg_arr) == int(g["a"])}
    report = {"run_id": rid, "mode": args.mode, "step": "phase11_export_serving", "schema": schema, "model_version": mv,
              "dataset_version": dataset_version, "row_counts": counts, "lineage_check": lineage, "timing_s": timer.marks}
    save_evidence(spark, report, ns.hdfs("manifests/serving", f"export_{rid}.json"), f"evidence/runs/{rid}/export_report.json")
    print(json.dumps(report, default=str))
    spark.stop()
    if not lineage["match"]:
        sys.exit(7)


def export_variant(spark, ns, schema, args, rid, timer):
    v = args.variant
    registry = json.loads(hdfs_read_text(spark, ns.hdfs("models", f"ACTIVE_{v}.json")))
    mv = registry["model_version"]
    stream_preds = None
    if v == "f3":   # walk-forward: metrics from the manifest, predictions aggregated and streamed (not collected at once)
        wf = json.loads(hdfs_read_text(spark, ns.hdfs("models", "walkforward_manifest_f3.json")))
        if wf["run_id"] != registry["walkforward_manifest_run_id"]:
            raise SystemExit(f"ACTIVE_f3 was fit from walk-forward run {registry['walkforward_manifest_run_id']}, manifest is {wf['run_id']}")
        tables = {"model_metrics": walkforward_metrics(registry, wf) + holdout_metrics(registry)}
        stream_preds = aggregated_predictions(spark.read.parquet(ns.hdfs("gold/predictions_walkforward_f3"))
                                              .withColumn("model_version", F.lit(mv)))
    else:
        test_report = json.loads(hdfs_read_text(spark, ns.hdfs("manifests/models", f"test_report_{registry['created_run_id']}.json")))
        manifest = json.loads(hdfs_read_text(spark, ns.hdfs("models", f"experiment_manifest_{v}.json")))
        preds = spark.read.parquet(ns.hdfs(f"gold/predictions_test_{v}"))
        tables = model_tables(preds, registry, test_report, manifest)
    timer.mark("collected")
    counts = {}
    with psycopg.connect(pg_dsn()) as conn, conn.cursor() as cur:
        for t, rows in tables.items():
            cur.execute(f"DELETE FROM {schema}.{t} WHERE model_version = %s", (mv,))
            counts[t] = copy_rows(cur, f"{schema}.{t}", list(rows[0].keys()), rows) if rows else 0
        if stream_preds is not None:
            cur.execute(f"DELETE FROM {schema}.test_predictions WHERE model_version = %s", (mv,))
            n = 0
            with cur.copy(f"COPY {schema}.test_predictions ({', '.join(PRED_COLS)}) FROM STDIN") as cp:
                for r in stream_preds.toLocalIterator(prefetchPartitions=False):
                    cp.write_row([r[c] for c in PRED_COLS])
                    n += 1
            counts["test_predictions"] = n
        cur.execute(f"""INSERT INTO {schema}.model_variant (variant, model_version, registry, activated_at_utc) VALUES (%s, %s, %s, now())
                        ON CONFLICT (variant) DO UPDATE SET model_version=EXCLUDED.model_version, registry=EXCLUDED.registry,
                        activated_at_utc=now()""", (v, mv, json.dumps(registry)))
        cur.execute(f"SELECT count(*) FROM {schema}.model_metrics WHERE model_version = %s", (mv,))
        n_pg = cur.fetchone()[0]
        conn.commit()
    timer.mark("loaded")
    report = {"run_id": rid, "mode": args.mode, "step": f"export_variant_{v}", "schema": schema, "model_version": mv,
              "row_counts": counts, "pg_model_metrics_rows": n_pg, "check_rows_match": n_pg == counts.get("model_metrics"),
              "timing_s": timer.marks}
    save_evidence(spark, report, ns.hdfs("manifests/serving", f"export_{rid}.json"), f"evidence/runs/{rid}/export_report.json")
    print(json.dumps(report, default=str))
    spark.stop()
    if not report["check_rows_match"]:
        sys.exit(7)


if __name__ == "__main__":
    main()

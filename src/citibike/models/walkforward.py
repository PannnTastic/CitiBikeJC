"""f3: monthly walk-forward (rolling-origin, expanding window) evaluation + final refit on all months.

  spark-submit .../walkforward.py --mode jc_full --stage evaluate
  spark-submit .../walkforward.py --mode jc_full --stage final

evaluate: for every test month m in FOLD_MONTHS, fit each candidate on all complete-label rows of months < m (expanding
          window) and predict month m. Station encoder per fold: stations unseen in the fold's training rows go to the shared
          unseen bucket. Selection rule (declared here, before looking at results): lowest pooled MAE over all folds per
          target among ML candidates; tie-break fewer features. Reports pooled / per-fold / per-season MAE+RMSE and a paired
          day bootstrap. The f1 test months (2026-04..09) are among the folds, so these numbers are post-hoc for those
          months; the first fresh holdout is any month after 2026-09 once its archive is ingested.
final:    refit the selected recipe per target on all rows (2025-03..2026-09) and write models/ACTIVE_f3.json
          (does not touch ACTIVE.json / the live f1 model)."""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
from pyspark.ml.feature import OneHotEncoder, VectorAssembler
from pyspark.ml.regression import GBTRegressor, GeneralizedLinearRegression
from pyspark import StorageLevel
from pyspark.sql import functions as F

from citibike.common.config import load_config, namespace
from citibike.common.spark_utils import (Timer, get_spark, hdfs_du, hdfs_exists, hdfs_read_text, hdfs_write_text, run_id,
                                         save_evidence, spark_env)

FOLD_MONTHS = ["2025-10", "2025-11", "2025-12", "2026-01", "2026-02", "2026-03",
               "2026-04", "2026-05", "2026-06", "2026-07", "2026-08", "2026-09"]
# ADR-016 (2026-11-17): fresh holdout after the freeze. Scored once via --stage evaluate --folds 2026-10 then --stage holdout.
# Not part of FOLD_MONTHS, so it never enters selection, the summary or the final refit (which ends at FOLD_MONTHS[-1]).
HOLDOUT_MONTHS = ["2026-10"]
HOLDOUT_REFERENCE = "gbt_f2recipe"   # selected by the 12-fold summary (run 20261102T173744Z_walkforward_summary_f3_jc_full)
TRAIN_START = "2025-03"          # first month with lag profiles (lag months m-4..m-2)
F1_PROFILE_TRAIN_START = "2025-04"   # f1 reference profiles are fit on 2025-01..03 -> keep those rows out of the f2 recipe
GBT_PARAMS = {"maxIter": 100, "maxDepth": 6, "stepSize": 0.05, "subsamplingRate": 0.8}   # = f2-selected gbt c1
TARGETS = {"departures": ("dep", "dep_label_ok"), "arrivals": ("arr", "arr_label_ok")}
SEASON = {12: "DJF", 1: "DJF", 2: "DJF", 3: "MAM", 4: "MAM", 5: "MAM", 6: "JJA", 7: "JJA", 8: "JJA", 9: "SON", 10: "SON", 11: "SON"}
WX = ["wx_temp_c", "wx_apparent_temp_c", "wx_precip_mm", "wx_precip_prev3h_mm", "wx_snowfall_cm", "wx_wind_kmh",
      "wx_humidity_pct", "wx_cloud_pct", "wx_daylight"]
HOL = ["hol_is_holiday", "hol_adjacent"]
CAL = ["station_idx_f", "local_hour", "dow0", "is_weekend", "hour_of_week"]
GLM_PARAMS = {"family": "poisson", "link": "log", "maxIter": 50, "regParam": 1e-3}       # ADR-019 benchmark
SELECTABLE_ALGOS = {"gbt"}     # ADR-019: GLM/SARIMAX are benchmarks only, never in the selection pool
SARIMAX_NAME = "sarimax_s24_8w"


def candidates():
    """name -> spec. Baselines need no fit. f2_recipe = f2's winning recipe (f1 features + weather) under walk-forward."""
    def f3core(p):
        return CAL + [f"lag_{p}_sh", f"lag_{p}_st", f"lag_{p}_gh", f"lag_{p}_sh_support", "station_age_months", "n_stations_month",
                      "season_sin", "season_cos"]
    return {
        "seasonal_naive_lag": {"algo": "baseline", "pred": lambda t, p: f"lag_{p}_sh"},
        "f1_reference_baseline": {"algo": "baseline", "pred": lambda t, p: f"baseline_{t}"},
        "gbt_f2recipe": {"algo": "gbt", "cols": lambda t, p: CAL + [f"baseline_{t}", f"ref_{t}_station_f"] + WX, "train_start": F1_PROFILE_TRAIN_START},
        # ADR-017 (pre-registered 2026-11-17): recipe pemenang + jaringan (jumlah stasiun aktif bulan itu, umur stasiun)
        "gbt_f2recipe_net": {"algo": "gbt", "cols": lambda t, p: CAL + [f"baseline_{t}", f"ref_{t}_station_f"] + WX
                             + ["n_stations_month", "station_age_months"], "train_start": F1_PROFILE_TRAIN_START},
        "gbt_f3core": {"algo": "gbt", "cols": lambda t, p: f3core(p)},
        "gbt_f3wx": {"algo": "gbt", "cols": lambda t, p: f3core(p) + WX},
        "gbt_f3wxhol": {"algo": "gbt", "cols": lambda t, p: f3core(p) + WX + HOL},
        # ADR-019 (pre-registered 2026-11-17): classical benchmarks, reported only
        "glm_poisson_f2recipe": {"algo": "glm", "cols": lambda t, p: ["station_idx_f", "hour_of_week", f"baseline_{t}",
                                                                      f"ref_{t}_station_f"] + WX,
                                 "train_start": F1_PROFILE_TRAIN_START},
        # scored by citibike.models.sarimax_walkforward (pandas/statsmodels per station), written to the same table
        SARIMAX_NAME: {"algo": "external", "cols": lambda t, p: [t, "is_weekend", "week_sin1", "week_cos1", "week_sin2",
                                                                "week_cos2"] + WX},
    }


def fold_test_cut_utc(m, cfg):
    """UTC cut for departure test rows of fold month m: start of the next local month minus extreme_duration_seconds
    (same tail rule as build_gold, anchored to the fold's own month end; ADR-018)."""
    from pathlib import Path
    q = json.loads((Path(__file__).resolve().parents[3] / "configs" / "quality_rules.json").read_text())
    y, mo = int(m[:4]), int(m[5:7])
    nxt = date(y + mo // 12, mo % 12 + 1, 1)
    end_local = datetime(nxt.year, nxt.month, 1, tzinfo=ZoneInfo(cfg["timezone"]))
    return end_local.astimezone(ZoneInfo("UTC")).replace(tzinfo=None) - timedelta(seconds=q["extreme_duration_seconds"])


def with_fold_station_idx(df, train, n_unseen):
    seen = train.select("canonical_station_id").distinct().withColumn("_seen", F.lit(True))
    meta = {"ml_attr": {"type": "nominal", "name": "station_idx_f", "num_vals": n_unseen + 1}}
    return (df.join(F.broadcast(seen), "canonical_station_id", "left")
              .withColumn("station_idx_f", F.when(F.col("_seen"), F.col("station_idx")).otherwise(F.lit(float(n_unseen))))
              .drop("_seen").withMetadata("station_idx_f", meta)
              .withColumn("dow0", (F.col("local_dow") - 1).cast("double"))
              .withMetadata("dow0", {"ml_attr": {"type": "nominal", "name": "dow0", "num_vals": 7}}))


def fit_predict(spec, t, p, train, test, max_bins, seed):
    if spec["algo"] == "baseline":
        return test.withColumn("prediction", F.col(spec["pred"](t, p)).cast("double")), 0.0, 0
    cols = spec["cols"](t, p)
    tr = train.filter(F.col("year_month") >= spec.get("train_start", TRAIN_START))
    if spec["algo"] == "glm":
        # Poisson GLM: one-hot station + hour-of-week, log1p of the two reference profiles, raw weather (ADR-019)
        def prep(df):
            df = df.withColumn("how_f", F.col("hour_of_week").cast("double"))
            for c in (f"baseline_{t}", f"ref_{t}_station_f"):
                df = df.withColumn(f"log1p_{c}", F.log1p(F.greatest(F.col(c).cast("double"), F.lit(0.0))))
            return df
        tr, te = prep(tr), prep(test)
        ohe = OneHotEncoder(inputCols=["station_idx_f", "how_f"], outputCols=["st_oh", "how_oh"], handleInvalid="keep").fit(tr)
        asm = VectorAssembler(inputCols=["st_oh", "how_oh", f"log1p_baseline_{t}", f"log1p_ref_{t}_station_f"] + WX,
                              outputCol="features")
        t0 = time.monotonic()
        model = GeneralizedLinearRegression(**GLM_PARAMS).fit(
            asm.transform(ohe.transform(tr)).select("features", F.col(t).cast("double").alias("label")))
        secs = round(time.monotonic() - t0, 2)
        out = (model.transform(asm.transform(ohe.transform(te))).drop("features", "st_oh", "how_oh")
               .withColumn("prediction", F.greatest(F.col("prediction"), F.lit(0.0))))
        return out, secs, len(cols), model
    asm = VectorAssembler(inputCols=cols, outputCol="features")
    t0 = time.monotonic()
    model = GBTRegressor(maxBins=max_bins, seed=seed, **GBT_PARAMS).fit(asm.transform(tr).select("features", F.col(t).cast("double").alias("label")))
    secs = round(time.monotonic() - t0, 2)
    out = model.transform(asm.transform(test)).drop("features").withColumn("prediction", F.greatest(F.col("prediction"), F.lit(0.0)))
    return out, secs, len(cols), model


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    ap.add_argument("--stage", choices=["evaluate", "summarize", "final", "holdout"], required=True)
    ap.add_argument("--folds", default=",".join(FOLD_MONTHS), help="comma list of fold months for this process")
    ap.add_argument("--fresh", action="store_true", help="delete existing walk-forward predictions first")
    args = ap.parse_args(argv)
    cfg = load_config()
    ns = namespace(cfg, args.mode)
    seed = cfg["modes"][args.mode]["seeds"][0]
    rid = run_id(f"walkforward_{args.stage}_{args.mode}")
    spark = get_spark(f"citibike_walkforward_{args.stage}_{args.mode}")
    timer = Timer()
    contract = json.loads(hdfs_read_text(spark, ns.hdfs("models", f"features-{args.mode}-f3", "feature_contract.json")))
    n_unseen = int(contract["categorical"]["station_idx"]) - 1
    max_bins = max(32, n_unseen + 2)
    feat = spark.read.parquet(ns.hdfs("gold/features_f3")).filter("lag_available")
    cands = candidates()
    manifest_path = ns.hdfs("models", "walkforward_manifest_f3.json")
    ppath = ns.hdfs("gold/predictions_walkforward_f3")

    if args.stage == "evaluate":
        # One Spark process per fold (Makefile loop): a single 144-fit process grew past the 4g container limit (exit 137
        # after 92 fits). Resume: (fold, target, model) combos already committed to the prediction table are skipped;
        # each append is one atomic Spark write job, so a combo is either fully present or absent.
        jvm = spark._jvm
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
        if args.fresh and fs.exists(jvm.org.apache.hadoop.fs.Path(ppath)):
            fs.delete(jvm.org.apache.hadoop.fs.Path(ppath), True)
        done = set()
        if fs.exists(jvm.org.apache.hadoop.fs.Path(ppath)):
            done = {(r["fold_month"], r["target"], r["model_name"]) for r in
                    spark.read.parquet(ppath).select("fold_month", "target", "model_name").distinct().collect()}
        fit_log = []
        for i, m in enumerate([f for f in args.folds.split(",") if f]):
            if m not in FOLD_MONTHS + HOLDOUT_MONTHS:
                raise SystemExit(f"unknown fold month {m}")
            for t, (p, ok) in TARGETS.items():
                # external candidates (SARIMAX) are scored by their own script after gbt_f2recipe exists for the fold
                todo = [n for n in cands if (m, t, n) not in done and cands[n]["algo"] != "external"]
                if not todo:
                    print(f"[walkforward] {m} {t}: all candidates already present (resume)", flush=True)
                    continue
                rows = feat.filter(F.col(ok))
                train = rows.filter((F.col("year_month") >= TRAIN_START) & (F.col("year_month") < m))
                test = rows.filter(F.col("year_month") == m)
                if (m, t, "gbt_f2recipe") in done:
                    # Candidates added after a fold was scored use exactly the committed gbt_f2recipe test rows (ADR-019:
                    # identical rows). The frozen folds cut the departure tail only in the month where the data ended at
                    # freeze time, so re-applying the anchored cut below to an old fold would drop one day per fold.
                    ref = (spark.read.parquet(ppath).filter((F.col("fold_month") == m) & (F.col("target") == t)
                                                            & (F.col("model_name") == "gbt_f2recipe"))
                           .select("canonical_station_id", "hour_start_utc"))
                    test = test.join(ref, ["canonical_station_id", "hour_start_utc"], "left_semi")
                elif t == "departures":
                    # ADR-018: departure labels of the last extreme_duration before a month end are partial (build_gold
                    # tail rule). The cut is anchored to THIS fold's month end, so adding later months cannot change the
                    # frozen test set of earlier folds.
                    test = test.filter(F.col("hour_start_utc") < F.lit(fold_test_cut_utc(m, cfg)).cast("timestamp"))
                train = with_fold_station_idx(train, train, n_unseen).cache()
                test = with_fold_station_idx(test, train, n_unseen).cache()
                n_tr, n_te = train.count(), test.count()
                for name in todo:
                    spec = cands[name]
                    res = fit_predict(spec, t, p, train, test, max_bins, seed)
                    out, secs, nf = res[0], res[1], res[2]
                    (out.select("canonical_station_id", "hour_start_utc", "local_date", "local_hour", "is_peak", "is_weekend",
                                "volume_cohort", F.col(t).cast("double").alias("actual"), "prediction")
                        .withColumn("target", F.lit(t)).withColumn("model_name", F.lit(name)).withColumn("fold_month", F.lit(m))
                        .write.mode("append")
                        .partitionBy("fold_month").parquet(ppath))
                    fit_log.append({"fold_month": m, "target": t, "model": name, "fit_seconds": secs, "n_features": nf,
                                    "train_rows": n_tr, "test_rows": n_te})
                    print(f"[walkforward] {m} {t} {name}: fit={secs}s train={n_tr} test={n_te}", flush=True)
                train.unpersist(); test.unpersist()
        timer.mark("folds")
        save_evidence(spark, {"run_id": rid, "folds": args.folds, "skipped_already_present": sorted(map(list, done)),
                              "fit_log": fit_log, "timing_s": timer.marks}, None, f"evidence/runs/{rid}/walkforward_fold_log.json")
        spark.stop()
        return

    if args.stage == "holdout":
        # ADR-016: fresh holdout month(s), scored once with the candidates fitted on months < holdout. Never used for
        # selection: the selection (summarize) reads only FOLD_MONTHS.
        hp = spark.read.parquet(ppath).filter(F.col("fold_month").isin(HOLDOUT_MONTHS)).persist(StorageLevel.DISK_ONLY)
        if hp.count() == 0:
            raise SystemExit("no holdout predictions; run --stage evaluate --folds 2026-10 first")
        e = F.col("prediction") - F.col("actual")
        pooled = [r.asDict() for r in hp.groupBy("target", "model_name").agg(
            F.avg(F.abs(e)).alias("mae"), F.sqrt(F.avg(e * e)).alias("rmse"), F.count(F.lit(1)).alias("n"),
            F.avg("actual").alias("mean_actual"), F.avg("prediction").alias("mean_pred")).collect()]
        daily = hp.groupBy("target", "model_name", "local_date").agg(F.sum(F.abs(e)).alias("ae"), F.count(F.lit(1)).alias("n")).collect()
        rng = np.random.default_rng(seed)
        boot = {}
        for t in TARGETS:
            tab = {(r["model_name"], r["local_date"]): (r["ae"], r["n"]) for r in daily if r["target"] == t}
            days = sorted({d for (_, d) in tab})
            boot[t] = {}
            for name in sorted({m for (m, _) in tab}):
                if name == HOLDOUT_REFERENCE:
                    continue
                aa = np.array([tab[(name, d)][0] for d in days]); bb = np.array([tab[(HOLDOUT_REFERENCE, d)][0] for d in days])
                nn = np.array([tab[(HOLDOUT_REFERENCE, d)][1] for d in days])
                obs = (aa.sum() - bb.sum()) / nn.sum()
                idx = rng.integers(0, len(days), size=(2000, len(days)))
                diffs = (aa[idx].sum(1) - bb[idx].sum(1)) / nn[idx].sum(1)
                boot[t][f"{name} - {HOLDOUT_REFERENCE}"] = {
                    "mae_diff": float(obs), "ci95": [float(np.percentile(diffs, 2.5)), float(np.percentile(diffs, 97.5))],
                    "n_days": len(days)}
        save_evidence(spark, {"run_id": rid, "holdout_months": HOLDOUT_MONTHS, "reference_model": HOLDOUT_REFERENCE,
                              "label": "HOLDOUT_FRESH_ADR016 (dinilai sekali; tidak dipakai seleksi)",
                              "pooled": pooled, "paired_day_bootstrap": boot, "timing_s": timer.marks}, None,
                      f"evidence/runs/{rid}/walkforward_holdout.json")
        spark.stop()
        return

    if args.stage == "summarize":
        # selection uses the 12 frozen folds only; holdout months are excluded here (ADR-016)
        preds = spark.read.parquet(ppath).filter(F.col("fold_month").isin(FOLD_MONTHS)).persist(StorageLevel.DISK_ONLY)
        have = {(r["fold_month"], r["target"], r["model_name"]): r["n"] for r in
                preds.groupBy("fold_month", "target", "model_name").agg(F.count(F.lit(1)).alias("n")).collect()}
        missing = [(m, t, n) for m in FOLD_MONTHS for t in TARGETS for n in cands if (m, t, n) not in have]
        if missing:
            raise SystemExit(f"incomplete walk-forward: {len(missing)} combos missing, e.g. {missing[:5]}")
        uneven = [(m, t) for m in FOLD_MONTHS for t in TARGETS if len({have[(m, t, n)] for n in cands}) != 1]
        if uneven:
            raise SystemExit(f"candidates scored on different row counts in {uneven[:5]}")
        # ADR-018 guard: test-row counts per fold must equal the frozen 12-fold summary (configs/walkforward_expected_*.json)
        expected = json.loads((Path(__file__).resolve().parents[3] / "configs" / "walkforward_expected_test_rows_f3.json")
                              .read_text())["expected_test_rows"]
        drift = [(m, t, have[(m, t, "gbt_f2recipe")], expected[m][t]) for m in FOLD_MONTHS for t in TARGETS
                 if have[(m, t, "gbt_f2recipe")] != expected[m][t]]
        if drift:
            raise SystemExit(f"test-row drift vs frozen summary (ADR-018) (fold, target, now, frozen): {drift}")
        fit_log = []
        e = F.col("prediction") - F.col("actual")
        def agg(*keys):
            return [r.asDict() for r in preds.groupBy("target", "model_name", *keys).agg(
                F.avg(F.abs(e)).alias("mae"), F.sqrt(F.avg(e * e)).alias("rmse"), F.count(F.lit(1)).alias("n"),
                F.avg("actual").alias("mean_actual"), F.avg("prediction").alias("mean_pred")).collect()]
        pooled = agg()
        per_fold = agg("fold_month")
        season_map = F.create_map(*[x for k, v in SEASON.items() for x in (F.lit(k), F.lit(v))])
        preds_s = preds.withColumn("season", season_map[F.month(F.to_date(F.concat("fold_month", F.lit("-01"))))])
        per_season = [r.asDict() for r in preds_s.groupBy("target", "model_name", "season").agg(
            F.avg(F.abs(e)).alias("mae"), F.sqrt(F.avg(e * e)).alias("rmse"), F.count(F.lit(1)).alias("n"),
            F.avg("actual").alias("mean_actual"), F.avg("prediction").alias("mean_pred")).collect()]
        per_peak = agg("is_peak")
        per_cohort = agg("volume_cohort")
        nfeat = {(t, n): (len(v["cols"](t, p)) if v["algo"] != "baseline" else 0) for t, (p, _) in TARGETS.items() for n, v in cands.items()}
        # paired day bootstrap over all fold days (defined before selection: the ADR-017 check needs it)
        boot, rng = {}, np.random.default_rng(seed)
        daily = preds.groupBy("target", "model_name", "local_date").agg(F.sum(F.abs(e)).alias("ae"), F.count(F.lit(1)).alias("n")).collect()
        tabs = {t: {(r["model_name"], r["local_date"]): (r["ae"], r["n"]) for r in daily if r["target"] == t} for t in TARGETS}

        def paired(t, a, b):
            tab = tabs[t]
            days = sorted({d for (_, d) in tab})
            aa = np.array([tab[(a, d)][0] for d in days]); bb = np.array([tab[(b, d)][0] for d in days])
            n = np.array([tab[(a, d)][1] for d in days])
            obs = (aa.sum() - bb.sum()) / n.sum()
            idx = rng.integers(0, len(days), size=(2000, len(days)))
            diffs = (aa[idx].sum(1) - bb[idx].sum(1)) / n[idx].sum(1)
            return {"mae_diff": float(obs), "ci95": [float(np.percentile(diffs, 2.5)), float(np.percentile(diffs, 97.5))],
                    "n_days": len(days), "relative_improvement_vs_b": float(-obs / (bb.sum() / n.sum()))}

        # ADR-017 (pre-registered): gbt_f2recipe_net is adopted only if, for BOTH targets, its pooled MAE is lower than
        # gbt_f2recipe AND the 95% paired-bootstrap CI of (net - recipe) lies entirely below zero. Otherwise gbt_f2recipe is kept.
        ADOPT, REF = "gbt_f2recipe_net", "gbt_f2recipe"
        adr017 = {}
        for t in TARGETS:
            mae_t = {r["model_name"]: r["mae"] for r in pooled if r["target"] == t}
            d_net = paired(t, ADOPT, REF)
            adr017[t] = {"mae_net": mae_t[ADOPT], "mae_recipe": mae_t[REF], "mae_lower": mae_t[ADOPT] < mae_t[REF],
                         "bootstrap_net_minus_recipe": d_net, "ci_entirely_below_zero": d_net["ci95"][1] < 0}
        net_adopted = all(c["mae_lower"] and c["ci_entirely_below_zero"] for c in adr017.values())
        selected = {}
        for t in TARGETS:
            ml = [r for r in pooled if r["target"] == t and cands[r["model_name"]]["algo"] in SELECTABLE_ALGOS]
            pick = sorted(ml, key=lambda r: (round(r["mae"], 6), nfeat[(t, r["model_name"])]))[0]["model_name"]
            if pick == ADOPT and not net_adopted:
                pick = REF
            selected[t] = pick
        for t in TARGETS:
            pairs = [(selected[t], "seasonal_naive_lag"), (selected[t], "f1_reference_baseline"), (selected[t], "gbt_f2recipe"),
                     ("gbt_f3wx", "gbt_f3core"), ("gbt_f3wxhol", "gbt_f3wx"), ("gbt_f3core", "gbt_f2recipe"),
                     (ADOPT, REF), (selected[t], "glm_poisson_f2recipe"), (selected[t], SARIMAX_NAME)]
            boot[t] = {}
            for a, b in dict.fromkeys(pairs):
                if a == b:
                    continue
                if (a, b) == (ADOPT, REF):
                    boot[t][f"{a} - {b}"] = adr017[t]["bootstrap_net_minus_recipe"]
                    continue
                boot[t][f"{a} - {b}"] = paired(t, a, b)
        timer.mark("metrics")
        manifest = {"frozen_at_utc": datetime.utcnow().isoformat() + "Z", "run_id": rid, "mode": args.mode, "feature_version": "f3",
                    "protocol": "monthly walk-forward, expanding window from " + TRAIN_START + "; station encoder per fold",
                    "metric_label": "WALKFORWARD_F3 (2026-04..09 folds post-hoc: those months were the opened f1 test)",
                    "fold_months": FOLD_MONTHS, "gbt_params": GBT_PARAMS, "seed": seed, "max_bins": max_bins,
                    "candidates": {k: {"algo": v["algo"], "features": {t: (v["cols"](t, p) if v["algo"] != "baseline" else [v["pred"](t, p)])
                                                                       for t, (p, _) in TARGETS.items()},
                                       "train_start": v.get("train_start", TRAIN_START)} for k, v in cands.items()},
                    "selection_rule": "lowest pooled walk-forward MAE per target among GBT candidates (GLM/SARIMAX = "
                                      "ADR-019 benchmarks, not selectable); tie-break fewer features; "
                                      "gbt_f2recipe_net only if the ADR-017 adoption rule holds for both targets, else gbt_f2recipe",
                    "adr017_adoption": {"adopted": net_adopted, "candidate": ADOPT, "reference": REF, "per_target": adr017},
                    "selected": selected, "pooled": pooled, "per_fold": per_fold, "per_season": per_season, "per_peak": per_peak,
                    "per_volume_cohort": per_cohort, "paired_day_bootstrap": boot, "fit_log": fit_log}
        hdfs_write_text(spark, manifest_path, json.dumps(manifest, indent=2, default=str))
        report = {**manifest, "predictions": hdfs_du(spark, ppath), "timing_s": timer.marks, "spark": spark_env(spark)}
        save_evidence(spark, report, ns.hdfs("manifests/models", f"walkforward_report_{rid}.json"), f"evidence/runs/{rid}/walkforward_report.json")
        print("WALKFORWARD " + json.dumps({"selected": selected, "adr017_net_adopted": net_adopted,
                                           "pooled_mae": {f"{r['target']}|{r['model_name']}": round(r["mae"], 4) for r in pooled},
                                           "per_season_mae": {f"{r['target']}|{r['model_name']}|{r['season']}": round(r["mae"], 4) for r in per_season},
                                           "timing": timer.marks}, default=str))
        spark.stop()
        return

    # ---------------- final refit on all months for the selected recipe
    if not hdfs_exists(spark, manifest_path):
        raise SystemExit("no walk-forward manifest; run --stage evaluate first")
    manifest = json.loads(hdfs_read_text(spark, manifest_path))
    last = FOLD_MONTHS[-1]
    model_version = f"{args.mode}-f3-walkforward-thru{last.replace('-', '')}-{rid[:15]}"
    mdir = ns.hdfs("models", model_version)
    selected, fitted = {}, {}
    for t, (p, ok) in TARGETS.items():
        name = manifest["selected"][t]
        spec = cands[name]
        rows = feat.filter(F.col(ok) & (F.col("year_month") >= spec.get("train_start", TRAIN_START)) & (F.col("year_month") <= last))
        rows = with_fold_station_idx(rows, rows, n_unseen).cache()
        out, secs, nf, model = fit_predict(spec, t, p, rows, rows.limit(1), max_bins, seed)
        path = f"{mdir}/{t}/{name}"
        model.write().overwrite().save(path)
        fitted[t] = {"name": name, "hdfs_path": path, "features": spec["cols"](t, p), "params": GBT_PARAMS, "fit_seconds": secs,
                     "train_rows": rows.count(), "train_months": [spec.get("train_start", TRAIN_START), last],
                     "stations_seen": [r["canonical_station_id"] for r in rows.select("canonical_station_id").distinct().collect()]}
        rows.unpersist()
    registry = {"mode": args.mode, "model_version": model_version, "feature_version": "f3", "nmf_version": f"nmf-{args.mode}-f1",
                "feature_contract_path": ns.hdfs("models", f"features-{args.mode}-f3", "feature_contract.json"),
                "features_path": ns.hdfs("gold/features_f3"), "metric_label": manifest["metric_label"],
                "live_label": "F3_WALKFORWARD_SELECTED_FRESH_TEST_PENDING", "fitting_interval_local": [TRAIN_START + "-01", "2026-10-01"],
                "fitting_cutoff_local": "2026-10-01", "reference_interval_local": cfg["modes"][args.mode]["reference"],
                "walkforward_manifest_run_id": manifest["run_id"], "selected": fitted, "created_run_id": rid,
                "created_at_utc": datetime.utcnow().isoformat() + "Z"}
    hdfs_write_text(spark, f"{mdir}/registry.json", json.dumps(registry, indent=2))
    hdfs_write_text(spark, ns.hdfs("models", "ACTIVE_f3.json"), json.dumps(registry, indent=2))
    save_evidence(spark, {**registry, "timing_s": timer.marks}, None, f"evidence/runs/{rid}/walkforward_final_registry.json")
    save_evidence(spark, registry, None, f"models/{args.mode}_registry_f3.json")
    print(json.dumps({"model_version": model_version, "selected": {t: v["name"] for t, v in fitted.items()}, "timing": timer.marks}))
    spark.stop()


if __name__ == "__main__":
    main()

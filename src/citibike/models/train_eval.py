"""Phase 8 (validation selection) and Phase 9 (frozen test evaluation) for baseline, RF, GBT
with/without NMF features, for both targets (departures, arrivals).

  spark-submit .../train_eval.py --mode jc_smoke --stage validate
  spark-submit .../train_eval.py --mode jc_smoke --stage test

validate: fit on train, score validation, freeze experiment_manifest (selection rule declared
          before test: min validation MAE per target; tie-break fewer features, then shorter fit).
test:     refuses to run without a frozen manifest; refits the frozen configs on supervised_refit,
          scores test ONCE, saves models + row-level predictions, reload check, slices, paired
          day bootstrap. Postprocessing (declared): predictions clamped at 0 for every model."""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import (GBTRegressionModel, GBTRegressor, RandomForestRegressionModel,
                                   RandomForestRegressor)
from pyspark.sql import functions as F

from citibike.common.config import PROJECT_ROOT, load_config, namespace
from citibike.common.spark_utils import (Timer, get_spark, hdfs_du, hdfs_exists, hdfs_read_text, hdfs_write_text,
                                         run_id, save_evidence, spark_env)

TARGETS = {"departures": "dep_label_ok", "arrivals": "arr_label_ok"}
GRIDS = {
    "jc_smoke": {"rf": [{"numTrees": 50, "maxDepth": 8, "subsamplingRate": 0.8, "featureSubsetStrategy": "onethird"}],
                 "gbt": [{"maxIter": 50, "maxDepth": 5, "stepSize": 0.1, "subsamplingRate": 0.8}]},
    "jc_full": {"rf": [{"numTrees": 80, "maxDepth": 10, "subsamplingRate": 0.8, "featureSubsetStrategy": "onethird"},
                       {"numTrees": 80, "maxDepth": 14, "subsamplingRate": 0.8, "featureSubsetStrategy": "onethird"}],
                "gbt": [{"maxIter": 60, "maxDepth": 5, "stepSize": 0.1, "subsamplingRate": 0.8},
                        {"maxIter": 100, "maxDepth": 6, "stepSize": 0.05, "subsamplingRate": 0.8}]},
}
COST_LIMIT_FITS = {"jc_smoke": 16, "jc_full": 40}
# f2 = f1 base features (+ control) with weather and/or holiday covariates; NMF variants not repeated (f1 ablation: ~0 gain)
F2_SETS = ["base", "base_hol", "base_wx", "base_wxhol"]
WX_FEATURES = ["wx_temp_c", "wx_apparent_temp_c", "wx_precip_mm", "wx_precip_prev3h_mm", "wx_snowfall_cm",
               "wx_wind_kmh", "wx_humidity_pct", "wx_cloud_pct", "wx_daylight"]
HOL_FEATURES = ["hol_is_holiday", "hol_adjacent"]


def base_features(target):
    return ["station_idx", "local_hour", "dow0", "is_weekend", "hour_of_week", f"baseline_{target}", f"ref_{target}_station_f"]


def nmf_features(k):
    return [f"nmf{k}_out_{c}" for c in range(k)] + [f"nmf{k}_in_{c}" for c in range(k)]


def version_paths(ns, mode, fv):
    """(contract, features, manifest, predictions) HDFS paths per feature version; f1 paths are the original ones."""
    if fv == "f1":
        return (ns.hdfs("models", f"nmf-{mode}-f1", "feature_contract.json"), ns.hdfs("gold/features"),
                ns.hdfs("models", "experiment_manifest.json"), ns.hdfs("gold/predictions_test"))
    return (ns.hdfs("models", f"features-{mode}-{fv}", "feature_contract.json"), ns.hdfs(f"gold/features_{fv}"),
            ns.hdfs("models", f"experiment_manifest_{fv}.json"), ns.hdfs(f"gold/predictions_test_{fv}"))


def prepare(df, n_station_vals):
    meta_station = {"ml_attr": {"type": "nominal", "name": "station_idx", "num_vals": n_station_vals}}
    meta_dow = {"ml_attr": {"type": "nominal", "name": "dow0", "num_vals": 7}}
    return (df.withColumn("dow0", (F.col("local_dow") - 1).cast("double"))
              .withMetadata("station_idx", meta_station)
              .withMetadata("dow0", meta_dow))


def candidates(mode, k_list, fv="f1"):
    out = [{"name": "baseline", "algo": "baseline", "features": "reference_profile", "params": {}}]
    for algo in ("rf", "gbt"):
        for i, p in enumerate(GRIDS[mode][algo]):
            if fv == "f1":
                out.append({"name": f"{algo}_base_c{i}", "algo": algo, "features": "base", "k": None, "params": p})
                for k in k_list:
                    out.append({"name": f"{algo}_nmf{k}_c{i}", "algo": algo, "features": f"nmf{k}", "k": k, "params": p})
            else:
                for fs in F2_SETS:
                    out.append({"name": f"{algo}_{fs}_c{i}", "algo": algo, "features": fs, "k": None, "params": p})
    return out


def families(fv):
    return [(a, fs) for a in ("rf", "gbt") for fs in (("base", "nmf") if fv == "f1" else F2_SETS)]


def in_family(r, fs, fv):
    if fv == "f1":
        return (r["features"] == "base") == (fs == "base")
    return r["features"] == fs


def feature_cols(c, target):
    if c["algo"] == "baseline":
        return []
    fs = c["features"]
    extra = (WX_FEATURES if fs in ("base_wx", "base_wxhol") else []) + (HOL_FEATURES if fs in ("base_hol", "base_wxhol") else [])
    return base_features(target) + (nmf_features(c["k"]) if c.get("k") else []) + extra


def fit(c, target, train_df, max_bins, seed):
    cols = feature_cols(c, target)
    asm = VectorAssembler(inputCols=cols, outputCol="features")
    data = asm.transform(train_df).select("features", F.col(target).cast("double").alias("label"))
    if c["algo"] == "rf":
        est = RandomForestRegressor(maxBins=max_bins, seed=seed, **c["params"])
    else:
        est = GBTRegressor(maxBins=max_bins, seed=seed, **c["params"])
    t0 = time.monotonic()
    model = est.fit(data)
    return model, asm, round(time.monotonic() - t0, 2)


def predict(c, target, model, asm, df):
    if c["algo"] == "baseline":
        return df.withColumn("prediction", F.col(f"baseline_{target}").cast("double"))
    out = model.transform(asm.transform(df)).drop("features")
    return out.withColumn("prediction", F.greatest(F.col("prediction"), F.lit(0.0)))   # declared clamp


def metrics(pred, target):
    e = F.col("prediction") - F.col(target)
    r = pred.agg(F.avg(F.abs(e)).alias("mae"), F.sqrt(F.avg(e * e)).alias("rmse"), F.count(F.lit(1)).alias("n"),
                 F.avg(F.col(target)).alias("mean_actual"), F.avg("prediction").alias("mean_pred")).first().asDict()
    return {k: (float(v) if v is not None else None) for k, v in r.items()}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    ap.add_argument("--stage", choices=["validate", "test"], required=True)
    ap.add_argument("--feature-version", choices=["f1", "f2"], default="f1")
    ap.add_argument("--activate", action="store_true", help="f2 only: also make the refit models ACTIVE for the live forecaster")
    args = ap.parse_args(argv)
    cfg = load_config()
    ns = namespace(cfg, args.mode)
    mcfg = cfg["modes"][args.mode]
    tz = cfg["timezone"]
    fv = args.feature_version
    sfx = "" if fv == "f1" else f"_{fv}"
    rid = run_id(f"{args.stage}{sfx}_{args.mode}")
    spark = get_spark(f"citibike_{args.stage}{sfx}_{args.mode}")
    timer = Timer()
    seed = mcfg["seeds"][0]
    feats_report_path, feat_path, manifest_path, ppath = version_paths(ns, args.mode, fv)
    contract = json.loads(hdfs_read_text(spark, feats_report_path))
    n_station_vals = int(contract["categorical"]["station_idx"])
    max_bins = max(32, n_station_vals + 1)
    k_list = sorted(int(k) for k in contract["nmf_features"].keys())
    feat = prepare(spark.read.parquet(feat_path), n_station_vals)
    # f2 is evaluated after the f1 frozen test was opened on the same months -> label it honestly
    label = mcfg["metric_label"] if fv == "f1" else "POST_HOC_F2_TEST_PERIOD_REOPENED"

    def split_rows(split_names, target):
        return feat.filter(F.col("split").isin(*split_names) & F.col(TARGETS[target]))

    if args.stage == "validate":
        cands = candidates(args.mode, k_list, fv)
        n_fits = 2 * sum(1 for c in cands if c["algo"] != "baseline")
        if n_fits > COST_LIMIT_FITS[args.mode]:
            raise SystemExit(f"cost check: {n_fits} fits > budget {COST_LIMIT_FITS[args.mode]}")
        results = {}
        for target in TARGETS:
            tr = split_rows(["train"], target).cache()
            va = split_rows(["validation"], target).cache()
            results[target] = []
            for c in cands:
                model, asm, secs = (None, None, 0.0) if c["algo"] == "baseline" else fit(c, target, tr, max_bins, seed)
                m = metrics(predict(c, target, model, asm, va), target)
                results[target].append({**c, "n_features": len(feature_cols(c, target)), "fit_seconds": secs,
                                        "train_rows": tr.count(), "validation": m})
                print(f"[validate] {target} {c['name']}: MAE={m['mae']:.4f} RMSE={m['rmse']:.4f} n={int(m['n'])} fit={secs}s", flush=True)
            tr.unpersist(); va.unpersist()
        timer.mark("validated")
        selected, per_family = {}, {}
        for target, rs in results.items():
            ml = [r for r in rs if r["algo"] != "baseline"]
            best = sorted(ml, key=lambda r: (round(r["validation"]["mae"], 6), r["n_features"], r["fit_seconds"]))[0]
            selected[target] = best["name"]
            fam = {}
            for algo, fs in families(fv):
                pool = [r for r in ml if r["algo"] == algo and in_family(r, fs, fv)]
                fam[f"{algo}_{fs}"] = sorted(pool, key=lambda r: (round(r["validation"]["mae"], 6), r["n_features"], r["fit_seconds"]))[0]["name"]
            per_family[target] = fam
        manifest = {
            "frozen_at_utc": datetime.utcnow().isoformat() + "Z", "run_id": rid, "mode": args.mode, "metric_label": label,
            "primary_metric": "MAE (per target)", "secondary_metric": "RMSE",
            "selection_rule": "lowest validation MAE among ML candidates per target; tie-break fewer features, then shorter fit time; baseline kept as reference",
            "postprocessing": "clamp predictions at 0 for all models (validation/test/inference)",
            "seed": seed, "max_bins": max_bins, "k_candidates": k_list, "grid": GRIDS[args.mode],
            "label_rules": contract["label_rules"], "feature_version": contract["feature_version"],
            "results": results, "selected": selected, "ablation_family_best": per_family,
            "test_evaluated": False,
        }
        if fv != "f1":
            manifest["feature_sets"] = {fs: feature_cols({"algo": "rf", "features": fs}, "<target>") for fs in F2_SETS}
            manifest["protocol_note"] = ("f2 selection uses validation only (same rule as f1). The test months were already "
                                         "opened for f1, so f2 test numbers are post-hoc, not a fresh holdout; a fresh check "
                                         "needs months after 2026-09 (published later).")
        if hdfs_exists(spark, manifest_path):
            prev = json.loads(hdfs_read_text(spark, manifest_path))
            if prev.get("test_evaluated"):
                raise SystemExit("REFUSED: a manifest already used for test exists; new protocol needs a new holdout (Phase 9 rule)")
        hdfs_write_text(spark, manifest_path, json.dumps(manifest, indent=2, default=str))
        save_evidence(spark, manifest, None, f"evidence/runs/{rid}/experiment_manifest.json")
        print(json.dumps({"selected": selected, "family_best": per_family,
                          "validation_mae": {t: {r["name"]: round(r["validation"]["mae"], 4) for r in rs} for t, rs in results.items()}}))
        spark.stop()
        return

    # ---------------- test stage
    if not hdfs_exists(spark, manifest_path):
        raise SystemExit("no frozen experiment manifest; run --stage validate first")
    manifest = json.loads(hdfs_read_text(spark, manifest_path))
    if manifest.get("test_evaluated"):
        raise SystemExit("REFUSED: test already evaluated for this manifest (no re-tuning/re-testing on test)")
    by_name = {t: {r["name"]: r for r in rs} for t, rs in manifest["results"].items()}
    refit_end = mcfg["supervised_refit"][1]
    model_version = f"{args.mode}-{manifest['feature_version']}-refit{refit_end.replace('-', '')}-{rid[:15]}"
    mdir = ns.hdfs("models", model_version)
    test_metrics, slices, boot, reload_checks, fitted_info = {}, {}, {}, {}, {}
    # each model's predictions are appended to HDFS as soon as they exist (no in-memory union of all models;
    # the union+persist variant hung/OOM-ed in local mode with 9 models x 2 targets)
    jfs = spark._jvm.org.apache.hadoop.fs
    fs = jfs.FileSystem.get(spark._jsc.hadoopConfiguration())
    if fs.exists(jfs.Path(ppath)):
        fs.delete(jfs.Path(ppath), True)
    for target in TARGETS:
        fit_rows = feat.filter(F.col("split").isin("train", "validation") & F.col(TARGETS[target])).cache()
        te = split_rows(["test"], target).cache()
        names = ["baseline"] + sorted(set(manifest["ablation_family_best"][target].values()))
        test_metrics[target] = {}
        for name in names:
            c = by_name[target][name]
            model, asm, secs = (None, None, 0.0) if c["algo"] == "baseline" else fit(c, target, fit_rows, manifest["max_bins"], manifest["seed"])
            p = predict(c, target, model, asm, te)
            extra_cols = [] if fv == "f1" else ["hol_is_holiday", (F.col("wx_precip_mm") >= 0.1).cast("int").alias("is_wet")]
            (p.select("canonical_station_id", "hour_start_utc", "local_date", "local_hour", "is_weekend", "is_peak",
                      "volume_cohort", "station_known", *extra_cols, F.col(target).cast("double").alias("actual"), "prediction")
              .withColumn("target", F.lit(target)).withColumn("model_name", F.lit(name))
              .withColumn("split", F.lit("test")).withColumn("model_version", F.lit(model_version))
              .withColumn("metric_label", F.lit(label)).withColumn("feature_version", F.lit(manifest["feature_version"]))
              .write.mode("append").parquet(ppath))
            written = spark.read.parquet(ppath).filter((F.col("target") == target) & (F.col("model_name") == name))
            test_metrics[target][name] = metrics(written.withColumnRenamed("actual", target), target) | {"fit_seconds": secs, "refit_rows": fit_rows.count()}
            print(f"[test] {target} {name}: MAE={test_metrics[target][name]['mae']:.4f} fit={secs}s", flush=True)
            if model is not None:
                path = f"{mdir}/{target}/{name}"
                model.write().overwrite().save(path)
                fitted_info[f"{target}/{name}"] = {"hdfs_path": path, "params": c["params"], "features": feature_cols(c, target)}
                if name == manifest["selected"][target]:
                    cls = RandomForestRegressionModel if c["algo"] == "rf" else GBTRegressionModel
                    re = predict(c, target, cls.load(path), asm, te)
                    diff = (p.select("canonical_station_id", "hour_start_utc", F.col("prediction").alias("p1"))
                             .join(re.select("canonical_station_id", "hour_start_utc", F.col("prediction").alias("p2")),
                                   ["canonical_station_id", "hour_start_utc"])
                             .agg(F.max(F.abs(F.col("p1") - F.col("p2"))).alias("d"), F.count(F.lit(1)).alias("n")).first())
                    reload_checks[target] = {"model": name, "max_abs_diff": float(diff["d"]), "rows": int(diff["n"]),
                                             "ok": float(diff["d"]) < 1e-9}
        preds_t = spark.read.parquet(ppath).filter(F.col("target") == target)
        # slices
        e = F.abs(F.col("prediction") - F.col("actual"))
        def sl(colname):
            return {f"{r['model_name']}|{r[colname]}": {"mae": float(r["mae"]), "n": int(r["n"])}
                    for r in preds_t.groupBy("model_name", colname).agg(F.avg(e).alias("mae"), F.count(F.lit(1)).alias("n")).collect()}
        macro = {r["model_name"]: float(r["macro_mae"]) for r in preds_t.groupBy("model_name", "canonical_station_id")
                 .agg(F.avg(e).alias("m")).groupBy("model_name").agg(F.avg("m").alias("macro_mae")).collect()}
        slices[target] = {"peak": sl("is_peak"), "weekend": sl("is_weekend"), "volume_cohort": sl("volume_cohort"),
                          "station_known": sl("station_known"), "macro_station_mae": macro}
        if fv != "f1":
            slices[target] |= {"holiday": sl("hol_is_holiday"), "wet_hour": sl("is_wet")}
        # paired day bootstrap of MAE differences
        daily = preds_t.groupBy("model_name", "local_date").agg(F.sum(e).alias("ae"), F.count(F.lit(1)).alias("n")).collect()
        days = sorted({r["local_date"] for r in daily})
        tab = {(r["model_name"], r["local_date"]): (r["ae"], r["n"]) for r in daily}
        rng = np.random.default_rng(seed)
        fam = manifest["ablation_family_best"][target]
        if fv == "f1":
            pairs = [(fam["rf_nmf"], fam["rf_base"]), (fam["gbt_nmf"], fam["gbt_base"]),
                     (manifest["selected"][target], "baseline"), (fam["gbt_base"], fam["rf_base"])]
        else:   # f2 vs the f1-feature control inside the same run
            pairs = [(fam["rf_base_wxhol"], fam["rf_base"]), (fam["rf_base_wx"], fam["rf_base"]), (fam["rf_base_hol"], fam["rf_base"]),
                     (fam["gbt_base_wxhol"], fam["gbt_base"]), (manifest["selected"][target], "baseline"),
                     (manifest["selected"][target], fam["rf_base"])]
            pairs = [(a, b) for a, b in dict.fromkeys(pairs) if a != b]
        boot[target] = {}
        for a, b in pairs:
            ae_a = np.array([tab[(a, d)][0] for d in days]); ae_b = np.array([tab[(b, d)][0] for d in days])
            n = np.array([tab[(a, d)][1] for d in days])
            obs = (ae_a.sum() - ae_b.sum()) / n.sum()
            idx = rng.integers(0, len(days), size=(2000, len(days)))
            diffs = (ae_a[idx].sum(1) - ae_b[idx].sum(1)) / n[idx].sum(1)
            boot[target][f"{a} - {b}"] = {"mae_diff": float(obs), "ci95": [float(np.percentile(diffs, 2.5)), float(np.percentile(diffs, 97.5))],
                                          "n_days": len(days), "resamples": 2000,
                                          "relative_improvement_vs_b": (float(-obs / (ae_b.sum() / n.sum())) if ae_b.sum() > 0 else None)}
        fit_rows.unpersist(); te.unpersist()
    timer.mark("tested")
    registry = {
        "mode": args.mode, "model_version": model_version, "metric_label": label,
        "fitting_interval_local": mcfg["supervised_refit"], "fitting_cutoff_local": refit_end,
        "reference_interval_local": mcfg["reference"], "feature_version": manifest["feature_version"],
        "nmf_version": f"nmf-{args.mode}-f1",
        "feature_contract_path": feats_report_path, "features_path": feat_path,
        "selected": {t: {"name": manifest["selected"][t], **fitted_info[f"{t}/{manifest['selected'][t]}"]} for t in TARGETS},
        "live_label": ("MODEL_DEMO_ONLY" if args.mode == "jc_smoke" else
                       "EVALUATED_MODEL_FROZEN_TEST" if fv == "f1" else "F2_MODEL_POST_HOC_TEST"),
        "created_run_id": rid, "created_at_utc": datetime.utcnow().isoformat() + "Z",
    }
    hdfs_write_text(spark, f"{mdir}/registry.json", json.dumps(registry, indent=2))
    if fv == "f1" or args.activate:
        hdfs_write_text(spark, ns.hdfs("models", "ACTIVE.json"), json.dumps(registry, indent=2))
    if fv != "f1":   # variant pointer for the side-by-side f2 forecaster/dashboard (never replaces ACTIVE by itself)
        hdfs_write_text(spark, ns.hdfs("models", f"ACTIVE_{fv}.json"), json.dumps(registry, indent=2))
    manifest["test_evaluated"] = True
    manifest["test_run_id"] = rid
    hdfs_write_text(spark, manifest_path, json.dumps(manifest, indent=2, default=str))
    report = {"run_id": rid, "mode": args.mode, "step": "phase09_frozen_test", "metric_label": label,
              "model_version": model_version, "selected": manifest["selected"], "family_best": manifest["ablation_family_best"],
              "test_metrics": test_metrics, "slices": slices, "paired_day_bootstrap": boot, "reload_checks": reload_checks,
              "fitted_models": fitted_info, "registry": registry,
              "predictions": hdfs_du(spark, ppath), "models": hdfs_du(spark, mdir),
              "seeds_note": f"single seed {manifest['seed']} for supervised models in this run" if len(mcfg['seeds']) == 1 or args.mode == 'jc_smoke' else f"seed {manifest['seed']}",
              "timing_s": timer.marks, "spark": spark_env(spark)}
    save_evidence(spark, report, ns.hdfs("manifests/models", f"test_report_{rid}.json"), f"evidence/runs/{rid}/test_report.json")
    (PROJECT_ROOT / "models").mkdir(exist_ok=True)
    save_evidence(spark, registry, None, f"models/{args.mode}_registry{sfx}.json")
    print(json.dumps({"label": label, "model_version": model_version,
                      "test_mae": {t: {n: round(v["mae"], 4) for n, v in m.items()} for t, m in test_metrics.items()},
                      "test_rmse": {t: {n: round(v["rmse"], 4) for n, v in m.items()} for t, m in test_metrics.items()},
                      "reload": reload_checks, "bootstrap": boot, "timing": timer.marks}, default=str))
    spark.stop()
    if not all(v["ok"] for v in reload_checks.values()):
        sys.exit(6)


if __name__ == "__main__":
    main()

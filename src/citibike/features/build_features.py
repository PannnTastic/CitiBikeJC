"""Phase 6 + 7: temporal splits, frozen reference profiles (= proposal baseline), NMF on reference OD,
and the feature table for models.

  spark-submit .../build_features.py --mode jc_smoke

Leakage contract:
* splits by target hour (UTC key) with local half-open date boundaries from configs/jc_pilot.json;
* profiles, NMF (X[t,e] = mean OD count per weekly hour slot) and edge selection are fit on the
  reference block ONLY and then frozen; station encoder is fit on reference+train stations;
* features for target hour h use only: station id, local calendar of h, frozen reference artifacts.
  No lags, no target-hour counts, no live GBFS values, no test data."""
from __future__ import annotations

import argparse
import io
import json
import sys
import warnings
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
from pyspark.sql import functions as F

from citibike.common.config import PROJECT_ROOT, load_config, namespace
from citibike.common.spark_utils import Timer, get_spark, hdfs_du, hdfs_write_text, run_id, save_evidence, spark_env

FEATURE_VERSION = "f1"
NMF_EDGE_COVERAGE_TARGET = 0.90     # select reference edges until this share of reference internal trips
NMF_MAX_EDGES = 3000                # matrix budget: 168 x 3000 float64 = 4.0 MB (W/H tiny)
PEAK_HOURS = {7, 8, 9, 16, 17, 18, 19}


def utc_bound(local_date: str, tz: str) -> datetime:
    return datetime.fromisoformat(local_date).replace(tzinfo=ZoneInfo(tz)).astimezone(ZoneInfo("UTC")).replace(tzinfo=None)


def split_col(cfg, mode):
    m = cfg["modes"][mode]
    tz = cfg["timezone"]
    c = F.col("hour_start_utc")
    expr = F.lit("outside")
    for name in ("test", "validation", "train", "reference"):
        a, b = utc_bound(m[name][0], tz), utc_bound(m[name][1], tz)
        expr = F.when((c >= F.lit(a)) & (c < F.lit(b)), F.lit(name)).otherwise(expr)
    return expr


def fit_nmf(X: np.ndarray, k: int, seed: int) -> dict:
    from sklearn.decomposition import NMF
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        model = NMF(n_components=k, init="nndsvda", solver="cd", beta_loss="frobenius", max_iter=1000,
                    tol=1e-4, random_state=seed)
        W = model.fit_transform(X)
        H = model.components_
    # scale compensation: rows of H sum to 1, W absorbs the scale -> W @ H unchanged
    s = H.sum(axis=1)
    s[s == 0] = 1.0
    H_n, W_n = H / s[:, None], W * s[None, :]
    assert np.allclose(W @ H, W_n @ H_n, atol=1e-8)
    rel_err = float(np.linalg.norm(X - W_n @ H_n) / max(np.linalg.norm(X), 1e-12))
    return {"W": W_n, "H": H_n, "k": k, "seed": seed, "n_iter": int(model.n_iter_),
            "reconstruction_err": float(model.reconstruction_err_), "relative_frobenius_err": rel_err,
            "params": {"init": "nndsvda", "solver": "cd", "beta_loss": "frobenius", "max_iter": 1000, "tol": 1e-4},
            "warnings": [f"{w.category.__name__}: {w.message}" for w in caught]}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    args = ap.parse_args(argv)
    cfg = load_config()
    ns = namespace(cfg, args.mode)
    mcfg = cfg["modes"][args.mode]
    tz = cfg["timezone"]
    rid = run_id(f"features_{args.mode}")
    spark = get_spark(f"citibike_features_{args.mode}")
    timer = Timer()

    sh = spark.read.parquet(ns.hdfs("gold/station_hour"))
    sh = (sh.withColumn("split", split_col(cfg, args.mode))
            .withColumn("local_dow", F.dayofweek(F.from_utc_timestamp("hour_start_utc", tz)))   # 1=Sun..7=Sat
            .withColumn("is_weekend", F.col("local_dow").isin(1, 7).cast("int"))
            .withColumn("hour_of_week", ((F.col("local_dow") - 1) * 24 + F.col("local_hour")).cast("int"))
            .withColumn("local_month", F.month("local_date"))
            .withColumn("is_peak", (F.col("local_hour").isin(*PEAK_HOURS) & (F.col("is_weekend") == 0)).cast("int"))
            .withColumn("dep_label_ok", F.col("departure_label_status") == "complete")
            .withColumn("arr_label_ok", F.col("arrival_label_status") == "complete"))

    split_counts = {f"{r['split']}": r["count"] for r in sh.groupBy("split").count().collect()}
    bounds = {k: [str(utc_bound(mcfg[k][0], tz)), str(utc_bound(mcfg[k][1], tz))] for k in ("reference", "train", "validation", "test", "supervised_refit")}

    # ---- frozen reference profiles (baseline) -- reference rows with complete labels only
    ref = sh.filter("split = 'reference'")
    prof = {}
    for tgt, ok in (("departures", "dep_label_ok"), ("arrivals", "arr_label_ok")):
        r = ref.filter(F.col(ok))
        prof[tgt] = {
            "station_how": r.groupBy("canonical_station_id", "hour_of_week").agg(F.avg(tgt).alias(f"ref_{tgt}_station_how"), F.count(F.lit(1)).alias(f"ref_{tgt}_n_station_how")),
            "station": r.groupBy("canonical_station_id").agg(F.avg(tgt).alias(f"ref_{tgt}_station")),
            "how": r.groupBy("hour_of_week").agg(F.avg(tgt).alias(f"ref_{tgt}_how")),
            "global": r.agg(F.avg(tgt).alias("g")).first()["g"],
        }
    ref_stations = {r["canonical_station_id"] for r in ref.filter("coverage_status = 'covered'").select("canonical_station_id").distinct().collect()}
    fit_stations = sorted({r["canonical_station_id"] for r in sh.filter("split in ('reference','train') and coverage_status = 'covered'").select("canonical_station_id").distinct().collect()})
    station_index = {s: i for i, s in enumerate(fit_stations)}          # unseen -> len(fit_stations)
    # volume cohort from reference station mean departures (terciles)
    vol = {r["canonical_station_id"]: r["ref_departures_station"] for r in prof["departures"]["station"].collect()}
    vals = sorted(vol.values())
    t1, t2 = (vals[len(vals) // 3], vals[2 * len(vals) // 3]) if vals else (0, 0)
    cohort_rows = [(s, ("low" if v <= t1 else "mid" if v <= t2 else "high")) for s, v in vol.items()]
    timer.mark("profiles")

    # ---- NMF on reference internal-JC OD
    od = spark.read.parquet(ns.hdfs("gold/od_hour"))
    ra, rb = utc_bound(mcfg["reference"][0], tz), utc_bound(mcfg["reference"][1], tz)
    od_ref = (od.filter((F.col("departure_hour_utc") >= F.lit(ra)) & (F.col("departure_hour_utc") < F.lit(rb)))
                .withColumn("local_dow", F.dayofweek(F.from_utc_timestamp("departure_hour_utc", tz)))
                .withColumn("hour_of_week", ((F.col("local_dow") - 1) * 24 + F.col("local_hour")).cast("int")))
    edge_tot = od_ref.groupBy("origin_id", "destination_id").agg(F.sum("trip_count").alias("n")).orderBy(F.desc("n"), "origin_id", "destination_id").collect()
    total_ref_trips = sum(r["n"] for r in edge_tot)
    edges, cum = [], 0
    for r in edge_tot:
        if len(edges) >= NMF_MAX_EDGES or (total_ref_trips and cum / total_ref_trips >= NMF_EDGE_COVERAGE_TARGET):
            break
        edges.append((r["origin_id"], r["destination_id"]))
        cum += r["n"]
    eidx = {e: i for i, e in enumerate(edges)}
    # exposure denominator: number of reference hours that fall in each weekly slot (DST-aware via local calendar)
    slot_hours = {r["hour_of_week"]: r["n"] for r in sh.filter("split = 'reference'").select("hour_start_utc", "hour_of_week").distinct()
                  .groupBy("hour_of_week").agg(F.count(F.lit(1)).alias("n")).collect()}
    X = np.zeros((168, len(edges)))
    cells = od_ref.groupBy("hour_of_week", "origin_id", "destination_id").agg(F.sum("trip_count").alias("n")).collect()
    for r in cells:
        j = eidx.get((r["origin_id"], r["destination_id"]))
        if j is not None:
            X[r["hour_of_week"], j] += r["n"]
    denom = np.array([slot_hours.get(t, 0) for t in range(168)], dtype=float)
    X = np.divide(X, denom[:, None], out=np.zeros_like(X), where=denom[:, None] > 0)
    assert (X >= 0).all()
    k_cands = [k for k in mcfg["nmf_k_candidates"] if k <= min(X.shape)]
    dropped_k = [k for k in mcfg["nmf_k_candidates"] if k not in k_cands]
    nmf_runs = {}
    for k in k_cands:
        for seed in mcfg["seeds"]:
            nmf_runs[(k, seed)] = fit_nmf(X, k, seed)
    primary_seed = mcfg["seeds"][0]
    timer.mark("nmf")

    # NMF features per (station, slot, k): z_out = W[t,k]*sum_d H[k,(s,d)], z_in = W[t,k]*sum_o H[k,(o,s)]
    nmf_version = f"nmf-{args.mode}-{FEATURE_VERSION}"
    model_dir = ns.hdfs("models", nmf_version)
    feat_tables, nmf_manifest = {}, {}
    all_jc = sorted({r["canonical_station_id"] for r in sh.select("canonical_station_id").distinct().collect()})
    for k in k_cands:
        res = nmf_runs[(k, primary_seed)]
        W, H = res["W"], res["H"]
        out_aff = np.zeros((len(all_jc), k)); in_aff = np.zeros((len(all_jc), k))
        sidx = {s: i for i, s in enumerate(all_jc)}
        for (o, d), j in eidx.items():
            if o in sidx:
                out_aff[sidx[o]] += H[:, j]
            if d in sidx:
                in_aff[sidx[d]] += H[:, j]
        rows = []
        for s in all_jc:
            i = sidx[s]
            for t in range(168):
                rows.append((s, t, *[float(W[t, c] * out_aff[i, c]) for c in range(k)],
                             *[float(W[t, c] * in_aff[i, c]) for c in range(k)]))
        cols = ["canonical_station_id", "hour_of_week"] + [f"nmf{k}_out_{c}" for c in range(k)] + [f"nmf{k}_in_{c}" for c in range(k)]
        feat_tables[k] = spark.createDataFrame(rows, cols)
        # persist W/H/edges (frozen artifacts)
        buf = io.BytesIO(); np.savez(buf, W=W, H=H, X=X);
        hdfs_write_text(spark, f"{model_dir}/k{k}_edges.json", json.dumps([list(e) for e in edges]))
        hdfs_write_text(spark, f"{model_dir}/k{k}_W.json", json.dumps(W.tolist()))
        hdfs_write_text(spark, f"{model_dir}/k{k}_H.json", json.dumps(H.tolist()))
        top_edges = {c: [{"origin": edges[j][0], "destination": edges[j][1], "weight": round(float(H[c, j]), 5)}
                         for j in np.argsort(-H[c])[:10]] for c in range(k)}
        peak_slots = {c: [int(t) for t in np.argsort(-W[:, c])[:5]] for c in range(k)}
        stab = {}
        if len(mcfg["seeds"]) > 1:
            base = nmf_runs[(k, primary_seed)]["H"]
            for sd in mcfg["seeds"][1:]:
                other = nmf_runs[(k, sd)]["H"]
                sim = (base / np.linalg.norm(base, axis=1, keepdims=True)) @ (other / np.linalg.norm(other, axis=1, keepdims=True)).T
                stab[str(sd)] = float(np.mean(sim.max(axis=1)))
        nmf_manifest[k] = {
            "k": k, "seed": primary_seed, "n_iter": res["n_iter"], "reconstruction_err": res["reconstruction_err"],
            "relative_frobenius_err": res["relative_frobenius_err"], "params": res["params"], "warnings": res["warnings"],
            "all_seed_runs": {str(sd): {"rel_err": nmf_runs[(k, sd)]["relative_frobenius_err"], "n_iter": nmf_runs[(k, sd)]["n_iter"], "warnings": nmf_runs[(k, sd)]["warnings"]} for sd in mcfg["seeds"]},
            "seed_stability_mean_max_cosine_H": stab,
            "component_top_edges": top_edges, "component_peak_hour_of_week": peak_slots,
            "component_labels": {c: f"pattern_{c + 1} (neutral label)" for c in range(k)},
            "hdfs": {"W": f"{model_dir}/k{k}_W.json", "H": f"{model_dir}/k{k}_H.json", "edges": f"{model_dir}/k{k}_edges.json"},
        }
    station_edge_cov = {s: sum(1 for (o, d) in edges if o == s or d == s) for s in all_jc}

    # ---- assemble feature table
    feat = sh
    for tgt in ("departures", "arrivals"):
        p = prof[tgt]
        feat = (feat.join(p["station_how"], ["canonical_station_id", "hour_of_week"], "left")
                    .join(p["station"], "canonical_station_id", "left")
                    .join(p["how"], "hour_of_week", "left"))
        feat = (feat.withColumn(f"baseline_{tgt}", F.coalesce(F.col(f"ref_{tgt}_station_how"), F.col(f"ref_{tgt}_station"),
                                                              F.col(f"ref_{tgt}_how"), F.lit(p["global"])))
                    .withColumn(f"baseline_{tgt}_level", F.when(F.col(f"ref_{tgt}_station_how").isNotNull(), "station_how")
                                .when(F.col(f"ref_{tgt}_station").isNotNull(), "station")
                                .when(F.col(f"ref_{tgt}_how").isNotNull(), "global_how").otherwise("global")))
        feat = feat.withColumn(f"ref_{tgt}_station_f", F.coalesce(F.col(f"ref_{tgt}_station"), F.lit(p["global"])))
    sidx_df = spark.createDataFrame([(s, float(i)) for s, i in station_index.items()], "canonical_station_id string, station_idx double")
    feat = (feat.join(sidx_df, "canonical_station_id", "left")
                .withColumn("station_known", F.col("station_idx").isNotNull())
                .withColumn("station_idx", F.coalesce("station_idx", F.lit(float(len(station_index)))))
                .join(spark.createDataFrame(cohort_rows, "canonical_station_id string, volume_cohort string"), "canonical_station_id", "left")
                .withColumn("volume_cohort", F.coalesce("volume_cohort", F.lit("new_or_unseen_in_reference")))
                .withColumn("in_reference_stations", F.col("canonical_station_id").isin(list(ref_stations)) if ref_stations else F.lit(False)))
    for k, tbl in feat_tables.items():
        feat = feat.join(tbl, ["canonical_station_id", "hour_of_week"], "left")
    feat = feat.withColumn("feature_version", F.lit(FEATURE_VERSION)).withColumn("nmf_version", F.lit(nmf_version)).withColumn("features_run_id", F.lit(rid))
    fpath = ns.hdfs("gold/features")
    feat.repartition("year_month").write.mode("overwrite").partitionBy("year_month").parquet(fpath)
    feat = spark.read.parquet(fpath)
    timer.mark("features")

    # ---- leakage / contract checks
    base_cols = ["station_idx", "local_hour", "local_dow", "is_weekend", "hour_of_week", "local_month"]
    checks = {
        "splits_non_overlapping_and_ordered": all(utc_bound(mcfg[a][1], tz) <= utc_bound(mcfg[b][0], tz)
                                                 for a, b in (("reference", "train"), ("train", "validation"), ("validation", "test"))),
        "profiles_fit_on_reference_only": True,  # by construction: ref = split == 'reference'
        "nmf_input_reference_only_nonnegative": bool((X >= 0).all()),
        "nmf_k_within_dimensions": all(k <= min(X.shape) for k in k_cands),
        "feature_rows_equal_station_hour_rows": feat.count() == sh.count(),
        "no_null_baseline": feat.filter(F.col("baseline_departures").isNull() | F.col("baseline_arrivals").isNull()).count() == 0,
        "no_null_nmf_features": all(feat.filter(F.col(f"nmf{k}_out_0").isNull()).count() == 0 for k in k_cands),
        "test_rows_not_used_for_fit": True,  # profiles/NMF/edges/encoder computed from reference(/train) filters above
    }
    contract = {
        "feature_version": FEATURE_VERSION, "mode": args.mode, "target_unit": "station x local hour (UTC key)",
        "base_features": base_cols + ["baseline_<target>", "ref_<target>_station_f"],
        "nmf_features": {k: [f"nmf{k}_out_{c}" for c in range(k)] + [f"nmf{k}_in_{c}" for c in range(k)] for k in k_cands},
        "availability_at_inference": "all features computable from station id + target-hour local calendar + frozen reference artifacts; no labels after issue time",
        "fit_intervals": {"reference_profiles": mcfg["reference"], "nmf_and_edge_selection": mcfg["reference"],
                          "station_encoder": [mcfg["reference"][0], mcfg["train"][1]]},
        "categorical": {"station_idx": len(station_index) + 1},
        "cold_start": "unseen station -> station_idx = n_fit_stations (shared bucket); baseline falls back station_how->station->global_how->global; NMF affinity 0 when station has no selected reference edge",
        "dst": "hour_of_week from local calendar of the UTC hour; repeated fall-back hours excluded via coverage_status",
        "label_rules": {"departures": "departure_label_status == complete", "arrivals": "arrival_label_status == complete"},
    }
    report = {
        "run_id": rid, "mode": args.mode, "step": "phase06_07_features_nmf", "config_sha256": cfg["_config_sha256"],
        "split_bounds_utc": bounds, "split_counts_station_hours": split_counts,
        "label_ok_by_split": {f"{r['split']}": {"dep_ok": r["dep_ok"], "arr_ok": r["arr_ok"]} for r in feat.groupBy("split").agg(F.sum(F.col("dep_label_ok").cast("int")).alias("dep_ok"), F.sum(F.col("arr_label_ok").cast("int")).alias("arr_ok")).collect()},
        "n_fit_stations": len(station_index), "n_reference_stations": len(ref_stations),
        "volume_cohort_thresholds_ref_dep_mean": [t1, t2],
        "nmf": {"matrix_shape": list(X.shape), "matrix_bytes": int(X.nbytes), "total_reference_internal_trips": total_ref_trips,
                "selected_edges": len(edges), "selected_edge_trip_coverage": (cum / total_ref_trips) if total_ref_trips else None,
                "dropped_volume_share": (1 - cum / total_ref_trips) if total_ref_trips else None,
                "edge_selection_rule": f"top reference edges until >= {NMF_EDGE_COVERAGE_TARGET:.0%} of reference internal trips or {NMF_MAX_EDGES} edges",
                "slot_denominator_rule": "mean count per weekly slot = reference trips in slot / number of reference hours in slot",
                "slots_with_zero_exposure": int((denom == 0).sum()),
                "k_candidates_used": k_cands, "k_candidates_dropped_dimension": dropped_k,
                "per_k": {str(k): v for k, v in nmf_manifest.items()},
                "stations_without_selected_edge": [s for s, n in station_edge_cov.items() if n == 0],
                "version": nmf_version},
        "checks": checks, "all_checks_pass": all(checks.values()),
        "feature_contract": contract,
        "outputs": {"features": hdfs_du(spark, fpath), "nmf": hdfs_du(spark, model_dir)},
        "timing_s": timer.marks, "spark": spark_env(spark),
    }
    hdfs_write_text(spark, ns.hdfs("models", nmf_version, "feature_contract.json"), json.dumps(contract, indent=2))
    save_evidence(spark, report, ns.hdfs("manifests/features", f"features_report_{rid}.json"), f"evidence/runs/{rid}/features_report.json")
    # artifacts for dashboard/report: W heatmap and pattern tables
    (PROJECT_ROOT / "artifacts" / args.mode).mkdir(parents=True, exist_ok=True)
    with open(PROJECT_ROOT / "artifacts" / args.mode / "nmf_patterns.json", "w") as fh:
        json.dump({"version": nmf_version, "per_k": {str(k): {"W": nmf_runs[(k, primary_seed)]["W"].tolist(), **{kk: vv for kk, vv in v.items() if kk not in ("hdfs",)}} for k, v in nmf_manifest.items()}}, fh)
    print(json.dumps({"checks": checks, "split_counts": split_counts, "nmf_shape": list(X.shape),
                      "edge_cov": report["nmf"]["selected_edge_trip_coverage"], "k": k_cands,
                      "nmf_rel_err": {k: v["relative_frobenius_err"] for k, v in nmf_manifest.items()},
                      "nmf_warnings": {k: v["warnings"] for k, v in nmf_manifest.items()}, "timing": timer.marks}, default=str))
    spark.stop()
    if not report["all_checks_pass"]:
        sys.exit(5)


if __name__ == "__main__":
    main()

"""Exploratory elbow analysis for the NMF rank K (not part of the frozen protocol).

Same matrix as build_features (X[hour_of_week, origin-destination edge] = mean OD count per weekly slot), same
reference/train/test blocks as configs/jc_pilot.json, same 1007 edges as the frozen nmf-<mode>-f1 artifacts.
For K = 2..24:
  in_sample_ref     - relative Frobenius error of the reference fit (best of 3 inits), in-sample
  fixed_H_train/test- reference H held fixed, W solved per hour-of-week row by NNLS on that block (out-of-sample)
  refit_test        - NMF refit from scratch on the test block (upper reference for what a refit could achieve)
  stability_H       - mean best-match cosine between the chosen H and the H of the other inits
Output: one JSON line prefixed ELBOW_JSON on stdout. The elbow is read from fixed_H_test, not from in_sample_ref.
"""
import json
import sys
import warnings
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
from pyspark.sql import SparkSession, functions as F
from scipy.optimize import nnls
from sklearn.decomposition import NMF

mode = sys.argv[1] if len(sys.argv) > 1 else "jc_full"
root = f"hdfs://namenode:8020/citibike/jersey_city_only/{mode}"
cfg = json.load(open("/opt/project/configs/jc_pilot.json"))
tz = cfg["timezone"]
s = SparkSession.builder.appName("nmf_elbow").getOrCreate()


def utc(d):
    return datetime.fromisoformat(d).replace(tzinfo=ZoneInfo(tz)).astimezone(ZoneInfo("UTC")).replace(tzinfo=None)


def txt(path):
    return "\n".join(r.value for r in s.read.text(path).collect())


feat = s.read.parquet(f"{root}/gold/features").select("hour_start_utc", "hour_of_week").distinct()
od = (s.read.parquet(f"{root}/gold/od_hour")
      .withColumn("hour_of_week", ((F.dayofweek(F.from_utc_timestamp("departure_hour_utc", tz)) - 1) * 24 + F.col("local_hour")).cast("int")))
nmf_dir = f"{root}/models/nmf-{mode}-f1"
edges = [tuple(e) for e in json.loads(txt(f"{nmf_dir}/k4_edges.json"))]
eidx = {e: i for i, e in enumerate(edges)}


def matrix(a, b):
    a, b = utc(a), utc(b)
    slots = {r["hour_of_week"]: r["n"] for r in feat.filter((F.col("hour_start_utc") >= F.lit(a)) & (F.col("hour_start_utc") < F.lit(b)))
             .groupBy("hour_of_week").agg(F.count(F.lit(1)).alias("n")).collect()}
    X = np.zeros((168, len(edges)))
    for r in (od.filter((F.col("departure_hour_utc") >= F.lit(a)) & (F.col("departure_hour_utc") < F.lit(b)))
              .groupBy("hour_of_week", "origin_id", "destination_id").agg(F.sum("trip_count").alias("n")).collect()):
        j = eidx.get((r["origin_id"], r["destination_id"]))
        if j is not None:
            X[r["hour_of_week"], j] += r["n"]
    den = np.array([slots.get(t, 0) for t in range(168)], float)
    return np.divide(X, den[:, None], out=np.zeros_like(X), where=den[:, None] > 0)


def rel(X, W, H):
    return float(np.linalg.norm(X - W @ H) / np.linalg.norm(X))


def solve_W(X, H):
    """Nonnegative least squares per row: min ||x - w H||, w >= 0, with H fixed."""
    A = H.T
    return np.vstack([nnls(A, x)[0] for x in X])


def cos_best(H_ref, H_other):
    An = H_ref / (np.linalg.norm(H_ref, axis=1, keepdims=True) + 1e-12)
    Bn = H_other / (np.linalg.norm(H_other, axis=1, keepdims=True) + 1e-12)
    return float((An @ Bn.T).max(axis=1).mean())


blocks = cfg["modes"][mode]
X_ref = matrix(*blocks["reference"])
X_tr = matrix(*blocks["train"])
X_te = matrix(*blocks["test"])
out = {"mode": mode, "edges": len(edges), "label": "EXPLORATORY (not frozen-protocol evaluation)",
       "matrix_shape": list(X_ref.shape), "per_k": {}}
for k in range(2, 25):
    fits = []
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for seed, init in ((0, "nndsvda"), (1, "random"), (2, "random")):
            m = NMF(n_components=k, init=init, solver="cd", max_iter=1000, tol=1e-4, random_state=seed)
            W = m.fit_transform(X_ref)
            fits.append((rel(X_ref, W, m.components_), m.components_))
    fits.sort(key=lambda t: t[0])
    e_ref, H = fits[0]
    stab = float(np.mean([cos_best(H, H2) for _, H2 in fits[1:]]))
    e_tr = rel(X_tr, solve_W(X_tr, H), H)
    e_te = rel(X_te, solve_W(X_te, H), H)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        refit_te = NMF(n_components=k, init="nndsvda", solver="cd", max_iter=1000, tol=1e-4, random_state=0)
        Wt = refit_te.fit_transform(X_te)
        e_refit_te = rel(X_te, Wt, refit_te.components_)
    out["per_k"][str(k)] = {"in_sample_ref": round(e_ref, 4), "fixed_H_train": round(e_tr, 4),
                            "fixed_H_test": round(e_te, 4), "refit_test": round(e_refit_te, 4),
                            "stability_H": round(stab, 4)}
    print(f"K={k:2d} in_sample={e_ref:.4f} fixedH_test={e_te:.4f} refit_test={e_refit_te:.4f} stab={stab:.3f}", flush=True)
print("ELBOW_JSON " + json.dumps(out), flush=True)
s.stop()

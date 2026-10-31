"""Exploratory analysis (not part of the frozen protocol): are the reference-block NMF components usable as
mobility *primitives*? Measures, per K:
  1. interpretability  - temporal signature of W (weekday/weekend, AM/PM peak shares, top weekly slots) and top OD edges of H
  2. parsimony         - number of edges holding 50% / 80% of each component's H mass; overlap of top edges between components
  3. stability         - refit with init='random' for 5 seeds; Hungarian-matched cosine similarity of H rows and W columns
  4. transfer          - keep the reference H fixed, solve W on other periods (train 2025-04..12, test 2026-04..09);
                         compare relative error with an NMF refit from scratch on that period (same K, same edges)
Inputs: HDFS gold/od_hour + gold/features (slot exposure), frozen W/H/edges of nmf-jc_full-f1. Output: JSON line + artifact."""
import json
import sys
import warnings
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
from pyspark.sql import SparkSession, functions as F
from scipy.optimize import linear_sum_assignment
from sklearn.decomposition import NMF

mode = sys.argv[1] if len(sys.argv) > 1 else "jc_full"
root = f"hdfs://namenode:8020/citibike/jersey_city_only/{mode}"
cfg = json.load(open("/opt/project/configs/jc_pilot.json"))
tz = cfg["timezone"]
s = SparkSession.builder.appName("nmf_primitives").getOrCreate()
DOW = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]


def utc(d):
    return datetime.fromisoformat(d).replace(tzinfo=ZoneInfo(tz)).astimezone(ZoneInfo("UTC")).replace(tzinfo=None)


def txt(path):
    return "\n".join(r.value for r in s.read.text(path).collect())


feat = s.read.parquet(f"{root}/gold/features").select("hour_start_utc", "hour_of_week").distinct()
od = (s.read.parquet(f"{root}/gold/od_hour")
      .withColumn("hour_of_week", ((F.dayofweek(F.from_utc_timestamp("departure_hour_utc", tz)) - 1) * 24 + F.col("local_hour")).cast("int")))
names = {r["canonical_station_id"]: r["historical_name"] for r in
         s.read.parquet(f"{root}/silver/stations/crosswalk").select(F.col("historical_id").alias("canonical_station_id"), "historical_name").collect()}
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


def cos_match(A, B):  # rows = components
    An = A / (np.linalg.norm(A, axis=1, keepdims=True) + 1e-12)
    Bn = B / (np.linalg.norm(B, axis=1, keepdims=True) + 1e-12)
    S = An @ Bn.T
    r, c = linear_sum_assignment(-S)
    return S[r, c], c


m = cfg["modes"][mode]
periods = {"reference": m["reference"], "train": m["train"], "test": m["test"]}
Xs = {k: matrix(*v) for k, v in periods.items()}
out = {"mode": mode, "edges": len(edges), "label": "EXPLORATORY (not frozen-protocol evaluation)", "per_k": {}}
for k in (4, 8, 12):
    W = np.array(json.loads(txt(f"{nmf_dir}/k{k}_W.json")))
    H = np.array(json.loads(txt(f"{nmf_dir}/k{k}_H.json")))
    comps = []
    for c in range(k):
        w = W[:, c]
        tot = w.sum() + 1e-12
        wk = w.reshape(7, 24)
        weekend = (wk[0].sum() + wk[6].sum()) / tot
        am = wk[1:6, 6:10].sum() / tot
        pm = wk[1:6, 16:20].sum() / tot
        top_slots = [f"{DOW[t // 24]} {t % 24:02d}h" for t in np.argsort(-w)[:3]]
        h = np.sort(H[c])[::-1]
        cum = np.cumsum(h) / (h.sum() + 1e-12)
        top_e = np.argsort(-H[c])[:5]
        comps.append({"component": c + 1, "weekend_share": round(float(weekend), 3), "weekday_am_6_10_share": round(float(am), 3),
                      "weekday_pm_16_20_share": round(float(pm), 3), "top_slots": top_slots,
                      "edges_for_50pct": int(np.searchsorted(cum, 0.5) + 1), "edges_for_80pct": int(np.searchsorted(cum, 0.8) + 1),
                      "top_edges": [f"{names.get(edges[j][0], edges[j][0])} -> {names.get(edges[j][1], edges[j][1])} ({H[c, j]:.3f})" for j in top_e]})
    top20 = [set(np.argsort(-H[c])[:20]) for c in range(k)]
    overlap = np.mean([len(top20[a] & top20[b]) / 20 for a in range(k) for b in range(k) if a < b]) if k > 1 else 0.0
    # stability under random init
    stab_h, stab_w = [], []
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for seed in range(5):
            mdl = NMF(n_components=k, init="random", solver="cd", max_iter=1000, tol=1e-4, random_state=seed)
            W2 = mdl.fit_transform(Xs["reference"]); H2 = mdl.components_
            sh, col = cos_match(H, H2)
            sw, _ = cos_match(W.T, W2.T[col])
            stab_h.append(float(sh.mean())); stab_w.append(float(np.mean([np.dot(W[:, i], W2[:, col[i]]) / (np.linalg.norm(W[:, i]) * np.linalg.norm(W2[:, col[i]]) + 1e-12) for i in range(k)])))
    # transfer: fixed reference H vs refit per period
    transfer = {}
    for p in ("reference", "train", "test"):
        X = Xs[p]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fixed = NMF(n_components=k, init="custom", solver="mu", max_iter=1000, random_state=0)
            fixed.components_ = H; fixed.n_components_ = k; fixed.n_features_in_ = H.shape[1]
            fixed._n_components = k
            Wf = fixed.transform(X)
            own = NMF(n_components=k, init="nndsvda", solver="cd", max_iter=1000, random_state=0)
            Wo = own.fit_transform(X)
        e_fixed, e_own = rel(X, Wf, H), rel(X, Wo, own.components_)
        transfer[p] = {"rel_err_fixed_reference_H": round(e_fixed, 4), "rel_err_own_refit": round(e_own, 4),
                       "transfer_gap": round(e_fixed - e_own, 4), "X_total_mean_trips_per_slot": round(float(X.sum()) / 168, 2)}
    out["per_k"][k] = {"components": comps, "mean_top20_edge_overlap_between_components": round(float(overlap), 3),
                       "stability_random_init_H_cosine_mean": round(float(np.mean(stab_h)), 3),
                       "stability_random_init_H_cosine_min": round(float(np.min(stab_h)), 3),
                       "stability_random_init_W_cosine_mean": round(float(np.mean(stab_w)), 3),
                       "transfer": transfer}
open("/opt/project/artifacts/nmf_primitives_" + mode + ".json", "w").write(json.dumps(out, indent=1, ensure_ascii=False))
print("PRIMITIVES " + json.dumps(out, ensure_ascii=False))
s.stop()

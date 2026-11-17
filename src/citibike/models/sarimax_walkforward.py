"""ADR-019 benchmark: per-station SARIMAX under the f3 monthly walk-forward protocol.

  spark-submit .../sarimax_walkforward.py --mode jc_full [--folds 2025-10,...] [--workers 2] [--limit-stations N]

For each fold month m and target t: for every station that has test rows of gbt_f2recipe in (m, t), fit
SARIMAX(1,0,1)x(1,0,1,24) + constant on the last 8 weeks before the local start of m (unlabelled hours = NaN), exog =
standardized weather (9) + is_weekend + weekly Fourier (k=1,2), and forecast every hour of m in one multi-step run
(no updating with actuals of m). Predictions are clipped at 0. Fallback to the f1_reference_baseline prediction of the
same row when the station has < 336 labelled hours in the window, the fit fails, or the forecast is not finite.
Rows written = exactly the gbt_f2recipe test rows of (m, t), so summarize's row-count checks apply unchanged.
statsmodels is loaded from --pylibs (installed outside the image, see ADR-019)."""
from __future__ import annotations

import argparse
import os
import sys
import time
import warnings
from datetime import datetime
from multiprocessing import get_context
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from citibike.common.config import load_config, namespace
from citibike.common.spark_utils import Timer, get_spark, run_id, save_evidence
from citibike.models.walkforward import FOLD_MONTHS, HOLDOUT_MONTHS, SARIMAX_NAME, TARGETS, WX

WINDOW_H = 8 * 7 * 24
MIN_OBS = 336
ORDER, SORDER = (1, 0, 1), (1, 0, 1, 24)
TZ = "America/New_York"


def calendar(ts: np.ndarray) -> np.ndarray:
    loc = pd.to_datetime(ts, unit="s", utc=True).tz_convert(TZ)
    how = ((loc.dayofweek + 1) % 7) * 24 + loc.hour            # 0 = Sunday 00h, same convention as hour_of_week
    ang = 2 * np.pi * np.asarray(how) / 168.0
    return np.column_stack([(loc.dayofweek >= 5).astype(float), np.sin(ang), np.cos(ang), np.sin(2 * ang), np.cos(2 * ang)])


def fit_one(task):
    """task = (station, y_window[WINDOW_H], X_window, X_future, test_idx). Returns (station, preds|None, reason, secs)."""
    station, y, Xw, Xf, idx = task
    t0 = time.monotonic()
    if np.isfinite(y).sum() < MIN_OBS:
        return station, None, "few_obs", 0.0
    try:
        from statsmodels.tsa.statespace.sarimax import SARIMAX
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            res = SARIMAX(y, exog=Xw, order=ORDER, seasonal_order=SORDER, trend="c",
                          concentrate_scale=True).fit(disp=False, maxiter=50, method="lbfgs")
            fc = np.asarray(res.forecast(steps=Xf.shape[0], exog=Xf))[idx]
    except Exception as e:                                       # noqa: BLE001 - any fit failure -> recorded fallback
        return station, None, f"fit_error:{type(e).__name__}", round(time.monotonic() - t0, 2)
    if not np.all(np.isfinite(fc)):
        return station, None, "non_finite", round(time.monotonic() - t0, 2)
    return station, np.clip(fc, 0.0, None), "ok", round(time.monotonic() - t0, 2)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    ap.add_argument("--folds", default=",".join(FOLD_MONTHS + HOLDOUT_MONTHS))
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--pylibs", default="/opt/pylibs")
    ap.add_argument("--limit-stations", type=int, default=0, help="timing probe only: fit N stations, write nothing")
    args = ap.parse_args(argv)
    if os.path.isdir(args.pylibs):
        sys.path.insert(0, args.pylibs)
        os.environ["PYTHONPATH"] = args.pylibs + os.pathsep + os.environ.get("PYTHONPATH", "")   # for worker processes
    import statsmodels                                          # fail early if the dependency is missing
    cfg = load_config()
    ns = namespace(cfg, args.mode)
    rid = run_id(f"sarimax_walkforward_{args.mode}")
    spark = get_spark(f"citibike_sarimax_walkforward_{args.mode}")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    timer = Timer()
    ppath = ns.hdfs("gold/predictions_walkforward_f3")
    preds = spark.read.parquet(ppath)
    done = {(r["fold_month"], r["target"]) for r in
            preds.filter(F.col("model_name") == SARIMAX_NAME).select("fold_month", "target").distinct().collect()}
    cols = ["canonical_station_id", F.col("hour_start_utc").cast("long").alias("ts"), "departures", "arrivals", "dep_label_ok", "arr_label_ok"] + WX
    fe = spark.read.parquet(ns.hdfs("gold/features_f3")).select(*cols).toPandas()
    wx = fe.drop_duplicates("ts").set_index("ts")[WX].sort_index()
    timer.mark("load")
    log = {"run_id": rid, "statsmodels": statsmodels.__version__, "order": ORDER, "seasonal_order": SORDER,
           "window_hours": WINDOW_H, "min_obs": MIN_OBS, "folds": {}}
    ctx = get_context("spawn")
    with ctx.Pool(args.workers) as pool:
        for m in [f for f in args.folds.split(",") if f]:
            if m not in FOLD_MONTHS + HOLDOUT_MONTHS:
                raise SystemExit(f"unknown fold month {m}")
            start = int(datetime(int(m[:4]), int(m[5:7]), 1, tzinfo=ZoneInfo(TZ)).timestamp())
            for t, (p, ok) in TARGETS.items():
                if (m, t) in done and not args.limit_stations:
                    print(f"[sarimax] {m} {t}: already present (resume)", flush=True)
                    continue
                ref = (preds.filter((F.col("fold_month") == m) & (F.col("target") == t)
                                    & F.col("model_name").isin("gbt_f2recipe", "f1_reference_baseline"))
                       .select("canonical_station_id", F.col("hour_start_utc").cast("long").alias("ts"), "model_name",
                               "prediction").toPandas())
                rows = ref[ref["model_name"] == "gbt_f2recipe"][["canonical_station_id", "ts"]]
                fb = ref[ref["model_name"] == "f1_reference_baseline"].set_index(["canonical_station_id", "ts"])["prediction"]
                if rows.empty or len(fb) != len(rows):
                    raise SystemExit(f"{m} {t}: need gbt_f2recipe and f1_reference_baseline rows first ({len(rows)} vs {len(fb)})")
                win_ts = start - 3600 * np.arange(WINDOW_H, 0, -1)
                fut_ts = np.arange(start, int(rows["ts"].max()) + 3600, 3600)
                Ww = wx.reindex(win_ts).ffill().bfill().to_numpy()
                Wf = wx.reindex(fut_ts).ffill().bfill().to_numpy()
                mu, sd = Ww.mean(0), Ww.std(0)
                keep = sd > 1e-9                                  # drop weather columns constant in the window (e.g. snow in summer)
                Xw = np.column_stack([(Ww[:, keep] - mu[keep]) / sd[keep], calendar(win_ts)])
                Xf = np.column_stack([(Wf[:, keep] - mu[keep]) / sd[keep], calendar(fut_ts)])
                hist = fe[(fe["ts"] >= win_ts[0]) & (fe["ts"] < start) & fe[ok].fillna(False).astype(bool)]
                tasks = []
                stations = sorted(rows["canonical_station_id"].unique())
                if args.limit_stations:
                    stations = stations[:args.limit_stations]
                for s in stations:
                    hs = hist[hist["canonical_station_id"] == s].set_index("ts")[t]
                    y = hs.reindex(win_ts).to_numpy(dtype=float)
                    test_ts = np.sort(rows[rows["canonical_station_id"] == s]["ts"].to_numpy())
                    tasks.append((s, y, Xw, Xf, ((test_ts - start) // 3600).astype(int)))
                t0 = time.monotonic()
                out = pool.map(fit_one, tasks, chunksize=1)
                wall = round(time.monotonic() - t0, 1)
                reasons = pd.Series([r for _, _, r, _ in out]).value_counts().to_dict()
                secs = [s_ for _, _, _, s_ in out if s_ > 0]
                print(f"[sarimax] {m} {t}: {len(out)} stations wall={wall}s mean_fit={np.mean(secs) if secs else 0:.1f}s "
                      f"reasons={reasons}", flush=True)
                if args.limit_stations:
                    continue
                parts = []
                for (s, pr, reason, _), (_, _, _, _, idx) in zip(out, tasks):
                    test_ts = start + 3600 * idx
                    if pr is None:
                        pr = fb.loc[[(s, x) for x in test_ts]].to_numpy()
                    parts.append(pd.DataFrame({"canonical_station_id": s, "ts": test_ts, "sx_pred": pr.astype(float),
                                               "sx_fallback": reason != "ok"}))
                pdf = pd.concat(parts, ignore_index=True)
                if len(pdf) != len(rows):
                    raise SystemExit(f"{m} {t}: produced {len(pdf)} rows, expected {len(rows)}")
                sx = spark.createDataFrame(pdf[["canonical_station_id", "ts", "sx_pred"]])
                base = preds.filter((F.col("fold_month") == m) & (F.col("target") == t) & (F.col("model_name") == "gbt_f2recipe"))
                res = (base.withColumn("ts", F.col("hour_start_utc").cast("long")).join(sx, ["canonical_station_id", "ts"], "inner")
                       .withColumn("prediction", F.col("sx_pred")).withColumn("model_name", F.lit(SARIMAX_NAME))
                       .select(*[c for c in base.columns]))
                n_join = res.count()
                if n_join != len(rows):
                    raise SystemExit(f"{m} {t}: join kept {n_join} of {len(rows)} rows")
                res.write.mode("append").partitionBy("fold_month").parquet(ppath)
                log["folds"][f"{m}|{t}"] = {"stations": len(out), "reasons": reasons, "rows": len(pdf),
                                            "rows_fallback": int(pdf["sx_fallback"].sum()), "wall_s": wall,
                                            "mean_fit_s": float(np.mean(secs)) if secs else 0.0}
    timer.mark("folds")
    log["timing_s"] = timer.marks
    if not args.limit_stations:
        save_evidence(spark, log, None, f"evidence/runs/{rid}/sarimax_walkforward_log.json")
    spark.stop()


if __name__ == "__main__":
    main()

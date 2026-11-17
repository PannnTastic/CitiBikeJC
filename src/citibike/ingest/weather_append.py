"""ADR-016 follow-up: append the holdout-month weather chunk to the Open-Meteo weather manifest.

The frozen weather manifest covers 2024-12-31 .. 2026-10-01 (configs/external_features.json). The holdout month
2026-10 (UTC 2026-10-01 .. 2026-11-01, covering the local month) is not in it, so its f2/f3 weather features are null.
This script fetches ONLY the missing range from the same historical endpoint and appends it to the manifest. Existing
chunks are not re-fetched and their SHA-256 entries are carried over unchanged.

  python -m citibike.ingest.weather_append --mode jc_full
"""
from __future__ import annotations

import argparse
import json
import os
import urllib.parse
from datetime import date

import pandas as pd

from citibike.common import webhdfs
from citibike.common.config import PROJECT_ROOT, load_config, namespace
from citibike.common.io_utils import http_get, iso, sha256_bytes, utc_now, write_json_atomic
from citibike.features.external import load_external_config, merge_hourly, open_meteo_params


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    # the frozen manifest already holds 2026-10-01 (end date inclusive), so the appended chunk starts 2026-10-02
    ap.add_argument("--start", default="2026-10-02")
    ap.add_argument("--end", default="2026-11-01")
    args = ap.parse_args(argv)
    cfg = load_config()
    ext = load_external_config()
    ns = namespace(cfg, args.mode)
    w = ext["weather"]
    rid = os.environ.get("CITIBIKE_RUN_ID") or utc_now().strftime(f"%Y%m%dT%H%M%SZ_weather_append_{args.mode}")
    mpath = ns.hdfs("manifests/weather")
    cur = json.loads(webhdfs.read_bytes(f"{mpath}/CURRENT.json"))
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    base = ns.hdfs("bronze/weather", "source=open_meteo_historical_forecast", f"fetch={rid}")
    webhdfs.mkdirs(base)
    params = open_meteo_params(ext, start.isoformat(), end.isoformat())
    url = w["historical_endpoint"] + "?" + urllib.parse.urlencode(params)
    body, info = http_get(url, timeout=120)
    doc = json.loads(body)
    if "hourly" not in doc:
        raise SystemExit(f"unexpected response for {start}..{end}: {body[:300]!r}")
    path = f"{base}/chunk_{start.isoformat()}_{end.isoformat()}.json"
    st = webhdfs.write_bytes(path, body)
    sha = sha256_bytes(body)
    if sha256_bytes(webhdfs.read_bytes(path)) != sha:
        raise SystemExit(f"read-back SHA-256 mismatch for {path}")
    nulls = {v: sum(x is None for x in doc["hourly"][v]) for v in doc["hourly"] if v != "time"}
    new_file = {"hdfs_path": path, "bytes": st["length"], "sha256": sha, "readback_verified": True,
                "url": url, "fetched_at_utc": info["fetched_at_utc"], "attempts": info["attempts"],
                "chunk_utc_dates": [start.isoformat(), end.isoformat()], "hours": len(doc["hourly"]["time"]),
                "null_counts": nulls, "grid_point": [doc.get("latitude"), doc.get("longitude")],
                "elevation_m": doc.get("elevation"), "hourly_units": doc.get("hourly_units")}
    new_series = merge_hourly([doc])
    new_stamps = sorted(new_series)
    old_last = cur["series"]["last_utc"]
    # boundary check: first new hour must follow the old last hour by exactly 1 h
    gap_at_boundary = (pd.Timestamp(iso(new_stamps[0])) - pd.Timestamp(old_last)).total_seconds() != 3600
    inner = [iso(t) for p, t in zip(new_stamps, new_stamps[1:]) if (t - p).total_seconds() != 3600]
    gaps = list(cur["series"].get("gaps", [])) + inner + (["boundary:" + old_last] if gap_at_boundary else [])
    rec = dict(cur)
    rec["run_id"] = rid
    rec["files"] = list(cur["files"]) + [new_file]
    rec["series"] = {"first_utc": cur["series"]["first_utc"], "last_utc": iso(new_stamps[-1]),
                     "hours": cur["series"]["hours"] + len(new_stamps), "gaps": gaps[:20], "n_gaps": len(gaps)}
    rec["appended_from_run_id"] = cur["run_id"]
    rec["appended_chunk"] = {"utc_dates": [start.isoformat(), end.isoformat()],
                             "reason": "ADR-016 holdout month 2026-10: range missing from the frozen manifest"}
    rec["created_at_utc"] = iso(utc_now())
    webhdfs.write_bytes(f"{mpath}/weather_manifest_{rid}.json", json.dumps(rec, indent=2).encode())
    webhdfs.write_bytes(f"{mpath}/CURRENT.json", json.dumps(rec, indent=2).encode())
    write_json_atomic(PROJECT_ROOT / "evidence" / "runs" / rid / "weather_manifest.json", rec)
    print(json.dumps({"appended_hours": len(new_stamps), "first_new": iso(new_stamps[0]), "last_new": iso(new_stamps[-1]),
                      "boundary_gap": gap_at_boundary, "inner_gaps": len(inner), "nulls": nulls}), flush=True)
    if gaps:
        raise SystemExit(5)


if __name__ == "__main__":
    main()

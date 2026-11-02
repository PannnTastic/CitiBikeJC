"""f2: archive hourly weather for Jersey City from Open-Meteo (historical-forecast API) to HDFS Bronze.

  python -m citibike.ingest.weather --mode jc_full

Raw responses are stored unchanged (one JSON per chunk) with SHA-256 + byte length read back from HDFS;
manifests/weather/CURRENT.json points to the files that build_features_f2 reads and re-verifies."""
from __future__ import annotations

import argparse
import json
import os
import urllib.parse
from datetime import date

from citibike.common import webhdfs
from citibike.common.config import PROJECT_ROOT, load_config, namespace
from citibike.common.io_utils import http_get, iso, sha256_bytes, utc_now, write_json_atomic
from citibike.features.external import load_external_config, merge_hourly, open_meteo_params


def chunks(start: date, end: date, months: int):
    a = start
    while a <= end:
        m = a.month - 1 + months
        b = date(a.year + m // 12, m % 12 + 1, 1)
        last = min(end, date.fromordinal(b.toordinal() - 1))
        yield a, last
        a = b


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    args = ap.parse_args(argv)
    cfg = load_config()
    ext = load_external_config()
    ns = namespace(cfg, args.mode)
    rid = os.environ.get("CITIBIKE_RUN_ID") or utc_now().strftime(f"%Y%m%dT%H%M%SZ_weather_{args.mode}")
    w = ext["weather"]
    start, end = date.fromisoformat(w["fetch_start_utc_date"]), date.fromisoformat(w["fetch_end_utc_date"])
    base = ns.hdfs("bronze/weather", "source=open_meteo_historical_forecast", f"fetch={rid}")
    webhdfs.mkdirs(base)
    files, docs = [], []
    for a, b in chunks(start, end, int(w["chunk_months"])):
        params = open_meteo_params(ext, a.isoformat(), b.isoformat())
        url = w["historical_endpoint"] + "?" + urllib.parse.urlencode(params)
        body, info = http_get(url, timeout=120)
        doc = json.loads(body)
        if "hourly" not in doc:
            raise SystemExit(f"unexpected response for {a}..{b}: {body[:300]!r}")
        path = f"{base}/chunk_{a.isoformat()}_{b.isoformat()}.json"
        st = webhdfs.write_bytes(path, body)
        sha = sha256_bytes(body)
        if sha256_bytes(webhdfs.read_bytes(path)) != sha:
            raise SystemExit(f"read-back SHA-256 mismatch for {path}")
        nulls = {v: sum(x is None for x in doc["hourly"][v]) for v in doc["hourly"] if v != "time"}
        files.append({"hdfs_path": path, "bytes": st["length"], "sha256": sha, "readback_verified": True,
                      "url": url, "fetched_at_utc": info["fetched_at_utc"], "attempts": info["attempts"],
                      "chunk_utc_dates": [a.isoformat(), b.isoformat()], "hours": len(doc["hourly"]["time"]),
                      "null_counts": nulls, "grid_point": [doc.get("latitude"), doc.get("longitude")],
                      "elevation_m": doc.get("elevation"), "hourly_units": doc.get("hourly_units")})
        docs.append(doc)
        print(f"[weather] {a}..{b}: {len(doc['hourly']['time'])} h, {st['length']} B, nulls={sum(nulls.values())}", flush=True)
    series = merge_hourly(docs)
    stamps = sorted(series)
    gaps = [iso(t) for p, t in zip(stamps, stamps[1:]) if (t - p).total_seconds() != 3600]
    rec = {"run_id": rid, "mode": args.mode, "step": "f2_weather_ingest", "provider": w["provider"],
           "endpoint": w["historical_endpoint"], "license": w["license"], "requested_point": [w["latitude"], w["longitude"]],
           "hourly_variables": w["hourly_variables"], "files": files,
           "series": {"first_utc": iso(stamps[0]), "last_utc": iso(stamps[-1]), "hours": len(stamps), "gaps": gaps[:20],
                      "n_gaps": len(gaps)},
           "created_at_utc": iso(utc_now())}
    mpath = ns.hdfs("manifests/weather")
    webhdfs.mkdirs(mpath)
    webhdfs.write_bytes(f"{mpath}/weather_manifest_{rid}.json", json.dumps(rec, indent=2).encode())
    webhdfs.write_bytes(f"{mpath}/CURRENT.json", json.dumps(rec, indent=2).encode())
    write_json_atomic(PROJECT_ROOT / "evidence" / "runs" / rid / "weather_manifest.json", rec)
    print(json.dumps({"files": len(files), "series": rec["series"], "bytes": sum(f["bytes"] for f in files)}))
    if gaps:
        raise SystemExit(5)


if __name__ == "__main__":
    main()

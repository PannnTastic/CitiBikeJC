"""Archive a versioned GBFS metadata snapshot (discovery, system_regions, station_information,
station_status) to HDFS Bronze and record the JC allowlist derived from the resolved region.

  python -m citibike.ingest.gbfs_snapshot --mode jc_smoke

The snapshot is evidence of *current* station location/region (observed_at), not historical validity."""
from __future__ import annotations

import argparse
import hashlib
import json
import os

from citibike.common import webhdfs
from citibike.common.config import load_config, namespace
from citibike.common.io_utils import iso, utc_now, write_json_atomic
from citibike.common.config import PROJECT_ROOT
from citibike.ingest import gbfs


def allowlist_version(region_id: str, station_ids: list[str], info_last_updated) -> str:
    h = hashlib.sha256(("|".join([region_id, *sorted(station_ids)])).encode()).hexdigest()[:10]
    return f"jc-r{region_id}-{info_last_updated}-{h}"


def snapshot(cfg: dict, mode: str) -> dict:
    ns = namespace(cfg, mode)
    disc = gbfs.discover(cfg["gbfs"]["discovery_url"])
    feeds = disc["feeds"]
    got = {"gbfs": disc}
    for name in ("system_regions", "station_information", "station_status"):
        got[name] = gbfs.fetch_json(feeds[name])
    reg = gbfs.resolve_region(got["system_regions"]["doc"], cfg["gbfs"]["target_region_name"])
    scoped = gbfs.scope_stations(got["station_information"]["doc"], reg["region_id"])
    joined = gbfs.join_status(got["station_status"]["doc"], scoped["in_scope"])
    version = allowlist_version(reg["region_id"], list(scoped["in_scope"]), got["station_information"]["last_updated"])
    observed = iso(utc_now())
    date = observed[:10]
    files = {}
    for name, f in got.items():
        stamp = f["fetched_at_utc"].replace(":", "").replace("-", "")
        path = ns.hdfs("bronze/gbfs", f"feed={name}", f"date={date}", f"{name}_{stamp}.json")
        webhdfs.mkdirs(path.rsplit("/", 1)[0])
        webhdfs.write_bytes(path, f["raw"])
        files[name] = {"hdfs_path": path, "bytes": f["bytes"], "sha256": f["sha256"],
                       "fetched_at_utc": f["fetched_at_utc"], "last_updated": f["last_updated"], "ttl": f["ttl"],
                       "url": f["url"]}
    allow = sorted(
        ({"station_id": sid, "short_name": s.get("short_name"), "name": s.get("name"), "lat": s.get("lat"),
          "lon": s.get("lon"), "capacity": s.get("capacity"), "region_id": str(s.get("region_id"))}
         for sid, s in scoped["in_scope"].items()), key=lambda r: str(r["short_name"]))
    rec = {
        "allowlist_version": version, "observed_at_utc": observed, "mode": mode, "scope_id": ns.scope_id,
        "region": {"name": reg["name"], "region_id": reg["region_id"],
                   "matches_config_hint": reg["region_id"] == cfg["gbfs"]["observed_region_id_hint"]},
        "all_regions": reg["all_regions"],
        "counts": {"station_information_total": scoped["n_total"], "jc_metadata": scoped["n_in_scope"],
                   "no_region": scoped["n_no_region"], "other_region": scoped["n_other_region"],
                   "station_status_total": joined["n_status_total"], "jc_with_status": joined["n_matched"],
                   "jc_metadata_without_status": len(joined["scoped_without_status"])},
        "no_region_stations": [{"station_id": s["station_id"], "short_name": s.get("short_name"), "name": s.get("name"),
                                "lat": s.get("lat"), "lon": s.get("lon")} for s in scoped["no_region"]],
        "files": files,
        "allowlist": allow,
        "interpretation": "Current-region evidence only; not proof of historical opening/closing dates or capacity.",
    }
    webhdfs.mkdirs(ns.hdfs("manifests/gbfs_metadata"))
    webhdfs.write_bytes(ns.hdfs("manifests/gbfs_metadata", f"{version}.json"), json.dumps(rec, indent=2).encode())
    webhdfs.write_bytes(ns.hdfs("manifests/gbfs_metadata", "CURRENT.json"), json.dumps(rec, indent=2).encode())
    write_json_atomic(PROJECT_ROOT / "manifests" / mode / "gbfs_metadata_current.json", rec)
    return rec


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    args = ap.parse_args(argv)
    cfg = load_config()
    rec = snapshot(cfg, args.mode)
    rid = os.environ.get("CITIBIKE_RUN_ID")
    if rid:
        write_json_atomic(PROJECT_ROOT / "evidence" / "runs" / rid / "gbfs_metadata_snapshot.json",
                          {k: v for k, v in rec.items() if k != "allowlist"} | {"allowlist_size": len(rec["allowlist"])})
    print(json.dumps({"allowlist_version": rec["allowlist_version"], "region": rec["region"], "counts": rec["counts"]}))


if __name__ == "__main__":
    main()

"""GBFS 2.3 helpers: discovery, feed fetch with provenance, JC District resolution, scope join.

station_status has no city label: scope is decided by joining station_id to station_information
filtered on the region resolved from system_regions. Bike-count changes are NOT trips."""
from __future__ import annotations

import json

from citibike.common.io_utils import http_get, sha256_bytes


def fetch_json(url: str, **kw) -> dict:
    body, info = http_get(url, **kw)
    doc = json.loads(body)
    return {
        "url": url,
        "doc": doc,
        "raw": body,
        "bytes": len(body),
        "sha256": sha256_bytes(body),
        "fetched_at_utc": info["fetched_at_utc"],
        "http_status": info["status"],
        "attempts": info["attempts"],
        "elapsed_s": info["elapsed_s"],
        "last_updated": doc.get("last_updated"),
        "ttl": doc.get("ttl"),
        "version": doc.get("version"),
    }


def discover(discovery_url: str, lang: str = "en") -> dict:
    d = fetch_json(discovery_url)
    data = d["doc"]["data"]
    feeds = (data.get(lang) or next(iter(data.values())))["feeds"]
    d["feeds"] = {f["name"]: f["url"] for f in feeds}
    return d


def resolve_region(regions_doc: dict, target_name: str) -> dict:
    regions = regions_doc["data"]["regions"]
    hits = [r for r in regions if str(r.get("name", "")).strip().casefold() == target_name.strip().casefold()]
    if len(hits) != 1:
        raise ValueError(f"region {target_name!r}: expected exactly 1 match, got {len(hits)}: {hits}")
    return {"region_id": str(hits[0]["region_id"]), "name": hits[0]["name"],
            "all_regions": {str(r["region_id"]): r.get("name") for r in regions}}


def scope_stations(info_doc: dict, region_id: str) -> dict:
    stations = info_doc["data"]["stations"]
    in_scope, no_region, other = {}, [], 0
    for s in stations:
        rid = s.get("region_id")
        if rid is None or rid == "":
            no_region.append(s)
        elif str(rid) == str(region_id):
            in_scope[str(s["station_id"])] = s
        else:
            other += 1
    return {"in_scope": in_scope, "no_region": no_region, "n_total": len(stations),
            "n_in_scope": len(in_scope), "n_no_region": len(no_region), "n_other_region": other}


def join_status(status_doc: dict, in_scope: dict) -> dict:
    status = status_doc["data"]["stations"]
    matched = [s for s in status if str(s["station_id"]) in in_scope]
    seen = {str(s["station_id"]) for s in matched}
    return {"matched": matched, "n_status_total": len(status), "n_matched": len(matched),
            "scoped_without_status": sorted(set(in_scope) - seen),
            "n_status_out_of_scope": len(status) - len(matched)}

"""Phase 2 bounded real-data source pilot (stdlib only).

1. Freeze the JC- archive manifest from the S3 listing (21 months, no auto-expansion).
2. Download + validate JC-202501 (smoke month) and JC-202609 (latest, schema check).
3. Inspect ZIP members/headers/row counts; profile the CSVs.
4. GBFS: discovery -> system_regions -> JC District -> station_information -> station_status;
   N real polls respecting TTL; raw payloads archived gzip with hashes.
5. Candidate crosswalk audit: historical station ID -> GBFS short_name (candidate only).

Outputs: manifests/, data/pilot/raw/ (gitignored), data/sample/, evidence/runs/<run_id>/.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from citibike.common.config import load_config  # noqa: E402
from citibike.common.io_utils import iso, utc_now, write_json_atomic  # noqa: E402
from citibike.ingest import archive, gbfs, s3_listing  # noqa: E402
from citibike.ingest.profile_csv import haversine_m, id_class, profile_member  # noqa: E402


def log(msg):
    print(f"[{iso(utc_now())}] {msg}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--months", default="2025-01,2026-09")
    ap.add_argument("--polls", type=int, default=5)
    ap.add_argument("--sample-rows", type=int, default=500)
    args = ap.parse_args()

    cfg = load_config(ROOT / "configs" / "jc_pilot.json")
    run_id = os.environ.get("CITIBIKE_RUN_ID") or utc_now().strftime("%Y%m%dT%H%M%SZ_source_pilot")
    ev = ROOT / "evidence" / "runs" / run_id
    raw_dir = ROOT / "data" / "pilot" / "raw"
    summary = {"run_id": run_id, "started_at_utc": iso(utc_now()), "config_sha256": cfg["_config_sha256"],
               "python": sys.version.split()[0], "label": "SOURCE_PILOT (bounded; not a processed dataset)"}

    # 1. frozen archive manifest
    log("listing S3 JC- archives")
    man = s3_listing.frozen_manifest(cfg)
    write_json_atomic(ROOT / "manifests" / "jc_archives_frozen.json", man)
    log(f"archives found {man['n_found']}/{man['n_expected']} missing={man['missing_months']} "
        f"total_zip_bytes={man['total_zip_bytes']} not_selected={man['listed_not_selected']}")
    summary["archive_manifest"] = {k: v for k, v in man.items() if k != "archives"}

    # 4a. GBFS metadata first (needed for crosswalk audit)
    log("GBFS discovery")
    disc = gbfs.discover(cfg["gbfs"]["discovery_url"])
    feeds = disc["feeds"]
    missing_feeds = [f for f in cfg["gbfs"]["required_feeds"] if f not in feeds]
    if missing_feeds:
        raise SystemExit(f"required GBFS feeds missing from discovery: {missing_feeds}")
    gdir = raw_dir / "gbfs"
    gdir.mkdir(parents=True, exist_ok=True)

    def archive_feed(name, f):
        stamp = f["fetched_at_utc"].replace(":", "").replace("-", "")
        p = gdir / f"{name}_{stamp}.json.gz"
        with gzip.open(p, "wb") as fh:
            fh.write(f["raw"])
        return {"feed": name, "url": f["url"], "path": str(p.relative_to(ROOT)), "raw_bytes": f["bytes"],
                "gzip_bytes": p.stat().st_size, "sha256": f["sha256"], "fetched_at_utc": f["fetched_at_utc"],
                "last_updated": f["last_updated"], "ttl": f["ttl"], "version": f["version"],
                "http_status": f["http_status"], "attempts": f["attempts"]}

    gbfs_log = [archive_feed("gbfs", disc)]
    regions = gbfs.fetch_json(feeds["system_regions"]); gbfs_log.append(archive_feed("system_regions", regions))
    info = gbfs.fetch_json(feeds["station_information"]); gbfs_log.append(archive_feed("station_information", info))
    reg = gbfs.resolve_region(regions["doc"], cfg["gbfs"]["target_region_name"])
    scoped = gbfs.scope_stations(info["doc"], reg["region_id"])
    log(f"region {reg['name']!r} -> id {reg['region_id']} (hint {cfg['gbfs']['observed_region_id_hint']}); "
        f"info total={scoped['n_total']} in_scope={scoped['n_in_scope']} no_region={scoped['n_no_region']}")
    short_to_station = {}
    for s in info["doc"]["data"]["stations"]:
        short_to_station.setdefault(str(s.get("short_name")), []).append(s)
    region_names = reg["all_regions"]

    # 2-3. archives: download, validate, profile
    months = [m.strip() for m in args.months.split(",") if m.strip()]
    by_month = {a["month"]: a for a in man["archives"]}
    trips = {}
    for m in months:
        a = by_month.get(m)
        if not a:
            log(f"month {m} not in frozen manifest; skipped")
            continue
        dest = raw_dir / "trips" / a["key"]
        log(f"download {a['key']} ({a['size_bytes']} bytes)")
        dl = archive.download(a["url"], dest, a["size_bytes"], a["etag"])
        insp = archive.inspect_zip(dest)
        profiles = []
        for mem in insp["members"]:
            if mem["is_data_member"]:
                p = profile_member(dest, mem["name"], sample_rows=args.sample_rows if m == months[0] else 0)
                profiles.append(p)
        trips[m] = {"archive": a, "download": dl, "zip": insp, "profiles": profiles}
        log(f"{a['key']}: members={insp['n_members']} data_members={insp['n_data_members']} "
            f"rows={insp['data_rows_total']} uncompressed={insp['uncompressed_data_bytes']} "
            f"headers_identical={insp['headers_identical']}")

    # 5. crosswalk candidate audit for each profiled month
    xw_summary = {}
    for m, t in trips.items():
        rows = []
        ids = {}
        for p in t["profiles"]:
            for sid, rec in p["_station_ids"].items():
                cur = ids.setdefault(sid, {"start_trips": 0, "end_trips": 0, "names": Counter(),
                                           "lat": rec["mean_lat"], "lng": rec["mean_lng"]})
                cur["start_trips"] += rec["start_trips"]; cur["end_trips"] += rec["end_trips"]
                cur["names"].update(rec["names"])
        for sid, rec in sorted(ids.items()):
            hits = short_to_station.get(sid, [])
            top_name = rec["names"].most_common(1)[0][0] if rec["names"] else ""
            if len(hits) == 1:
                g = hits[0]
                dist = (haversine_m(rec["lat"], rec["lng"], g["lat"], g["lon"])
                        if rec["lat"] is not None else None)
                rid = str(g.get("region_id")) if g.get("region_id") not in (None, "") else None
                rows.append({"historical_id": sid, "id_class": id_class(sid), "historical_name": top_name,
                             "n_names": len(rec["names"]), "start_trips": rec["start_trips"],
                             "end_trips": rec["end_trips"], "match": "short_name_unique",
                             "gbfs_station_id": g["station_id"], "gbfs_name": g.get("name"),
                             "name_equal": top_name.strip().casefold() == str(g.get("name", "")).strip().casefold(),
                             "distance_m": round(dist, 1) if dist is not None else None,
                             "gbfs_region_id": rid, "gbfs_region_name": region_names.get(rid) if rid else None,
                             "capacity_now": g.get("capacity")})
            else:
                rows.append({"historical_id": sid, "id_class": id_class(sid), "historical_name": top_name,
                             "n_names": len(rec["names"]), "start_trips": rec["start_trips"],
                             "end_trips": rec["end_trips"],
                             "match": "unmatched" if not hits else f"ambiguous_{len(hits)}",
                             "gbfs_station_id": None, "gbfs_name": None, "name_equal": None, "distance_m": None,
                             "gbfs_region_id": None, "gbfs_region_name": None, "capacity_now": None})
        xpath = ev / f"crosswalk_candidates_{m}.csv"
        xpath.parent.mkdir(parents=True, exist_ok=True)
        with open(xpath, "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
            w.writeheader(); w.writerows(rows)
        matched = [r for r in rows if r["match"] == "short_name_unique"]
        far = [r for r in matched if r["distance_m"] is not None and r["distance_m"] > 150]
        xw_summary[m] = {
            "distinct_historical_ids": len(rows),
            "match_counts": dict(Counter(r["match"] for r in rows)),
            "id_class_counts": dict(Counter(r["id_class"] for r in rows)),
            "matched_by_current_region": dict(Counter(r["gbfs_region_name"] or "NO_REGION" for r in matched)),
            "id_class_x_region": dict(Counter(f"{r['id_class']}|{r['gbfs_region_name'] or 'NO_REGION'}" for r in matched)),
            "matched_name_equal": sum(1 for r in matched if r["name_equal"]),
            "matched_distance_gt_150m": len(far),
            "distance_m_max": max((r["distance_m"] for r in matched if r["distance_m"] is not None), default=None),
            "csv": str(xpath.relative_to(ROOT)),
            "interpretation": "CANDIDATE ONLY: current GBFS metadata/region is evidence of present location, "
                              "not historical validity. Final crosswalk is built and reviewed in Phase 5.",
        }
        log(f"crosswalk {m}: {xw_summary[m]['match_counts']} by_region={xw_summary[m]['matched_by_current_region']}")

    # 4b. GBFS status polls respecting TTL (>= configured poll seconds)
    polls = []
    min_gap = cfg["gbfs"]["poll_seconds_initial"]
    for i in range(args.polls):
        st = gbfs.fetch_json(feeds["station_status"])
        rec = archive_feed("station_status", st)
        j = gbfs.join_status(st["doc"], scoped["in_scope"])
        now = time.time()
        ages = sorted(now - s["last_reported"] for s in j["matched"] if s.get("last_reported"))
        fields = Counter(k for s in j["matched"] for k in s.keys())
        rec.update({"poll_index": i, "n_status_total": j["n_status_total"], "n_jc_matched": j["n_matched"],
                    "n_status_out_of_scope": j["n_status_out_of_scope"],
                    "jc_metadata_without_status": len(j["scoped_without_status"]),
                    "jc_is_installed_true": sum(1 for s in j["matched"] if s.get("is_installed") in (1, True)),
                    "jc_is_renting_true": sum(1 for s in j["matched"] if s.get("is_renting") in (1, True)),
                    "jc_bikes_available_sum": sum(s.get("num_bikes_available", 0) or 0 for s in j["matched"]),
                    "jc_ebikes_field_present": fields.get("num_ebikes_available", 0),
                    "jc_vehicle_types_field_present": fields.get("vehicle_types_available", 0),
                    "jc_last_reported_age_s_p50": round(ages[len(ages) // 2], 1) if ages else None,
                    "jc_last_reported_age_s_max": round(ages[-1], 1) if ages else None,
                    "jc_scoped_payload_bytes_est": len(json.dumps(j["matched"]).encode())})
        polls.append(rec)
        log(f"poll {i}: total={j['n_status_total']} jc={j['n_matched']} ttl={st['ttl']} "
            f"last_updated={st['last_updated']} raw={st['bytes']}B gz={rec['gzip_bytes']}B")
        if i < args.polls - 1:
            time.sleep(max(min_gap, int(st["ttl"] or 0)))
    status_fields = sorted({k for s in gbfs.join_status(st["doc"], scoped["in_scope"])["matched"] for k in s})
    info_fields = sorted({k for s in scoped["in_scope"].values() for k in s})

    # sample (real rows, first N of smoke month)
    first = months[0]
    if first in trips and trips[first]["profiles"] and trips[first]["profiles"][0]["_sample"]:
        sp = ROOT / "data" / "sample" / f"real_sample_{trips[first]['archive']['key'].replace('.zip', '')}"
        sp.parent.mkdir(parents=True, exist_ok=True)
        sample = trips[first]["profiles"][0]["_sample"]
        with open(str(sp) + ".csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(sample[0].keys())); w.writeheader(); w.writerows(sample)
        write_json_atomic(str(sp) + ".manifest.json", {
            "label": "REAL_SAMPLE (first rows of source member, unmodified; not a statistical sample)",
            "source_key": trips[first]["archive"]["key"], "source_sha256": trips[first]["download"]["sha256"],
            "member": trips[first]["profiles"][0]["member"], "rows": len(sample), "created_run_id": run_id})

    # summaries
    n_polls = len(polls)
    summary.update({
        "finished_at_utc": iso(utc_now()),
        "gbfs": {
            "discovery_url": cfg["gbfs"]["discovery_url"], "version": disc["version"],
            "resolved_feeds": {k: feeds[k] for k in cfg["gbfs"]["required_feeds"]},
            "region": {"name": reg["name"], "region_id": reg["region_id"],
                       "hint_matches": reg["region_id"] == cfg["gbfs"]["observed_region_id_hint"],
                       "all_regions": reg["all_regions"]},
            "station_information": {k: scoped[k] for k in ("n_total", "n_in_scope", "n_no_region", "n_other_region")},
            "no_region_short_names": sorted(str(s.get("short_name")) for s in scoped["no_region"]),
            "station_information_fields_jc": info_fields,
            "station_status_fields_jc": status_fields,
            "polls": polls,
            "station_status_raw_bytes_mean": round(sum(p["raw_bytes"] for p in polls) / n_polls),
            "station_status_gzip_bytes_mean": round(sum(p["gzip_bytes"] for p in polls) / n_polls),
            "capacity_estimate_per_day_at_60s": {
                "polls": 1440,
                "raw_feed_bytes": 1440 * round(sum(p["raw_bytes"] for p in polls) / n_polls),
                "raw_feed_gzip_bytes": 1440 * round(sum(p["gzip_bytes"] for p in polls) / n_polls),
                "jc_events": 1440 * polls[-1]["n_jc_matched"],
                "note": "ESTIMATE from pilot polls, not collected volume"},
            "raw_archive": gbfs_log,
        },
        "trips": {m: {"archive": t["archive"], "download": t["download"],
                      "zip": {k: v for k, v in t["zip"].items()},
                      "profiles": [{k: v for k, v in p.items() if not k.startswith("_")} for p in t["profiles"]]}
                  for m, t in trips.items()},
        "crosswalk_candidates": xw_summary,
    })
    write_json_atomic(ROOT / "manifests" / "pilot.json", summary)
    write_json_atomic(ev / "pilot_summary.json", summary)
    log(f"pilot done -> manifests/pilot.json, {ev.relative_to(ROOT)}")


if __name__ == "__main__":
    main()

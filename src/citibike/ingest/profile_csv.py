"""Streaming (stdlib) profile of one trip CSV member for the bounded source pilot.
Full-scale profiling/cleaning is done in Spark (Phase 4); this only tests schema assumptions."""
from __future__ import annotations

import csv
import io
import math
import re
import statistics
import zipfile
from collections import Counter, defaultdict
from datetime import datetime

TS_FORMATS = ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S")
ID_CLASSES = [("JC", re.compile(r"^JC\d+$")), ("HB", re.compile(r"^HB\d+$")),
              ("numeric_decimal", re.compile(r"^\d+\.\d+$")), ("numeric_int", re.compile(r"^\d+$"))]


def id_class(v: str) -> str:
    if v == "":
        return "empty"
    for name, rx in ID_CLASSES:
        if rx.match(v):
            return name
    return "other"


def parse_ts(v: str):
    for f in TS_FORMATS:
        try:
            return datetime.strptime(v, f), f
        except ValueError:
            pass
    return None, None


def profile_member(zip_path, member: str, sample_rows: int = 0):
    nulls, ts_formats, ts_fail = Counter(), Counter(), Counter()
    rideable, member_casual = Counter(), Counter()
    ride_ids, dup_ride_ids = set(), 0
    start_ids, end_ids = Counter(), Counter()
    id_names = defaultdict(Counter)
    id_coords = defaultdict(lambda: [0.0, 0.0, 0])
    durations, nonpositive, min_ts, max_ts = [], 0, None, None
    coord_missing = 0
    sample, n = [], 0
    with zipfile.ZipFile(zip_path) as zf, zf.open(member) as raw:
        reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8", newline=""))
        header = reader.fieldnames
        for row in reader:
            n += 1
            if sample_rows and len(sample) < sample_rows:
                sample.append(row)
            for k, v in row.items():
                if v is None or v == "":
                    nulls[k] += 1
            rid = row.get("ride_id", "")
            if rid in ride_ids:
                dup_ride_ids += 1
            else:
                ride_ids.add(rid)
            rideable[row.get("rideable_type", "")] += 1
            member_casual[row.get("member_casual", "")] += 1
            s, sf = parse_ts(row.get("started_at", ""))
            e, ef = parse_ts(row.get("ended_at", ""))
            for col, f in (("started_at", sf), ("ended_at", ef)):
                if f:
                    ts_formats[f"{col}:{f}"] += 1
                else:
                    ts_fail[col] += 1
            if s and e:
                d = (e - s).total_seconds()
                durations.append(d)
                if d <= 0:
                    nonpositive += 1
                min_ts = s if min_ts is None or s < min_ts else min_ts
                max_ts = s if max_ts is None or s > max_ts else max_ts
            for side in ("start", "end"):
                sid = row.get(f"{side}_station_id", "")
                (start_ids if side == "start" else end_ids)[sid] += 1
                if sid:
                    id_names[sid][row.get(f"{side}_station_name", "")] += 1
                    try:
                        lat, lng = float(row[f"{side}_lat"]), float(row[f"{side}_lng"])
                        c = id_coords[sid]
                        c[0] += lat; c[1] += lng; c[2] += 1
                    except (TypeError, ValueError, KeyError):
                        coord_missing += 1
    durations.sort()
    q = (lambda p: durations[min(len(durations) - 1, int(p * (len(durations) - 1)))] if durations else None)
    all_ids = set(start_ids) | set(end_ids)
    all_ids.discard("")
    return {
        "member": member,
        "data_rows": n,
        "header": header,
        "null_or_empty_counts": dict(nulls),
        "distinct_ride_id": len(ride_ids),
        "duplicate_ride_id_rows": dup_ride_ids,
        "timestamp_formats": dict(ts_formats),
        "timestamp_parse_failures": dict(ts_fail),
        "started_at_min": str(min_ts), "started_at_max": str(max_ts),
        "duration_seconds_quantiles": {"p00": q(0), "p01": q(0.01), "p50": q(0.5), "p99": q(0.99), "p100": q(1)},
        "nonpositive_duration_rows": nonpositive,
        "endpoint_coordinate_unparseable": coord_missing,
        "rideable_type_counts": dict(rideable),
        "member_casual_counts": dict(member_casual),
        "start_id_class_counts": dict(Counter(id_class(k) for k in start_ids.elements())),
        "end_id_class_counts": dict(Counter(id_class(k) for k in end_ids.elements())),
        "distinct_station_ids": len(all_ids),
        "distinct_station_id_classes": dict(Counter(id_class(k) for k in all_ids)),
        "_station_ids": {sid: {"start_trips": start_ids.get(sid, 0), "end_trips": end_ids.get(sid, 0),
                               "names": dict(id_names[sid]),
                               "mean_lat": id_coords[sid][0] / id_coords[sid][2] if id_coords[sid][2] else None,
                               "mean_lng": id_coords[sid][1] / id_coords[sid][2] if id_coords[sid][2] else None}
                         for sid in sorted(all_ids)},
        "_sample": sample,
    }


def haversine_m(lat1, lon1, lat2, lon2) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))

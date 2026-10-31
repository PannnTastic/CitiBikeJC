"""Historical station -> GBFS crosswalk and Jersey City scope classification (pure Python, small).

Rules (scope_rules_version s1, ADR-006):
1. Match historical station ID to GBFS station_information.short_name exactly (string). Never to the
   UUID station_id and never by nearest point alone. Validation evidence: name equality, distance.
2. Scope from the matched station's *current* region (system_regions): JC District -> jersey_city,
   Hoboken District -> hoboken, any other region -> nyc_or_other. method=gbfs_region_current.
3. Unmatched or region-less historical IDs: scope is inferred ONLY when two independent pieces of
   evidence agree: (a) ID prefix class (JC*/HB*/numeric NYC style) and (b) the k=3 nearest current
   stations that have a region are all in the same region and within 1000 m of the historical mean
   coordinate. method=reviewed_inferred_prefix_neighbors. Otherwise scope=unknown (excluded, reported).
4. Explicit reviewed overrides (configs/station_scope_overrides.json) win and must carry evidence.
Current metadata is evidence of present location only; no historical validity dates are invented."""
from __future__ import annotations

import math

SCOPE_RULES_VERSION = "s1"
REGION_TO_SCOPE = {"JC District": "jersey_city", "Hoboken District": "hoboken"}
PREFIX_TO_SCOPE = {"JC": "jersey_city", "HB": "hoboken", "numeric_decimal": "nyc_or_other",
                   "numeric_int": "nyc_or_other"}
K_NEIGHBORS = 3
NEIGHBOR_MAX_M = 1000.0
MATCH_DISTANCE_REVIEW_M = 150.0


def haversine_m(lat1, lon1, lat2, lon2) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def region_scope(region_name):
    if region_name is None:
        return None
    return REGION_TO_SCOPE.get(region_name, "nyc_or_other")


def classify(hist: list[dict], gbfs_stations: list[dict], region_names: dict, overrides: dict,
             metadata_version: str, id_class) -> list[dict]:
    by_short = {}
    for s in gbfs_stations:
        by_short.setdefault(str(s.get("short_name")), []).append(s)
    with_region = [s for s in gbfs_stations if s.get("region_id") not in (None, "") and s.get("lat") is not None]
    out = []
    for h in hist:
        hid = h["historical_id"]
        cls = id_class(hid)
        rec = {**h, "id_class": cls, "gbfs_station_id": None, "gbfs_short_name": None, "gbfs_name": None,
               "gbfs_region_id": None, "gbfs_region_name": None, "gbfs_capacity_now": None,
               "name_equal": None, "distance_m": None, "match_method": "unmatched", "match_confidence": None,
               "scope": "unknown", "scope_method": None, "scope_evidence": None,
               "metadata_version": metadata_version, "scope_rules_version": SCOPE_RULES_VERSION}
        hits = by_short.get(hid, [])
        if len(hits) == 1:
            g = hits[0]
            dist = (haversine_m(h["hist_lat"], h["hist_lng"], g["lat"], g["lon"])
                    if h.get("hist_lat") is not None and g.get("lat") is not None else None)
            name_eq = (h.get("historical_name") or "").strip().casefold() == str(g.get("name", "")).strip().casefold()
            rid = None if g.get("region_id") in (None, "") else str(g.get("region_id"))
            rec.update({"gbfs_station_id": g["station_id"], "gbfs_short_name": g.get("short_name"),
                        "gbfs_name": g.get("name"), "gbfs_region_id": rid,
                        "gbfs_region_name": region_names.get(rid) if rid else None,
                        "gbfs_capacity_now": g.get("capacity"), "name_equal": name_eq,
                        "distance_m": round(dist, 1) if dist is not None else None,
                        "match_method": "short_name_exact",
                        "match_confidence": "high" if (name_eq or (dist is not None and dist <= MATCH_DISTANCE_REVIEW_M)) else "review"})
            if rid and rec["match_confidence"] == "high":
                rec.update({"scope": region_scope(rec["gbfs_region_name"]), "scope_method": "gbfs_region_current",
                            "scope_evidence": f"region={rec['gbfs_region_name']}({rid}); name_equal={name_eq}; distance_m={rec['distance_m']}"})
        elif len(hits) > 1:
            rec["match_method"] = f"ambiguous_{len(hits)}"

        if rec["scope"] == "unknown" and h.get("hist_lat") is not None:
            nn = sorted(((haversine_m(h["hist_lat"], h["hist_lng"], s["lat"], s["lon"]), s) for s in with_region),
                        key=lambda t: t[0])[:K_NEIGHBORS]
            n_scopes = {region_scope(region_names.get(str(s["region_id"]))) for _, s in nn}
            within = all(d <= NEIGHBOR_MAX_M for d, _ in nn)
            prefix_scope = PREFIX_TO_SCOPE.get(cls)
            ev = "; ".join(f"{s.get('short_name')}:{region_names.get(str(s['region_id']))}@{d:.0f}m" for d, s in nn)
            if len(nn) == K_NEIGHBORS and within and len(n_scopes) == 1 and prefix_scope in n_scopes:
                rec.update({"scope": prefix_scope, "scope_method": "reviewed_inferred_prefix_neighbors",
                            "scope_evidence": f"prefix={cls}; nearest={ev}"})
            else:
                rec["scope_evidence"] = f"inconclusive: prefix={cls}; nearest={ev}; within_{NEIGHBOR_MAX_M:.0f}m={within}"

        ov = overrides.get(hid)
        if ov:
            rec.update({"scope": ov["scope"], "scope_method": "manual_override",
                        "scope_evidence": f"override: {ov['evidence']} (reviewed_by={ov.get('reviewed_by')})"})
        out.append(rec)
    return out

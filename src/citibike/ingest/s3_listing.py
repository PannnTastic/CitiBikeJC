"""Discover and freeze the JC- trip archive list from the public Citi Bike S3 bucket listing."""
from __future__ import annotations

import re
import xml.etree.ElementTree as ET

from citibike.common.io_utils import http_get, iso, utc_now

BUCKET_URL = "https://s3.amazonaws.com/tripdata"
NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
# Only JC-prefixed monthly archives. NYC (no prefix) objects are never selected.
KEY_RE = re.compile(r"^JC-(?P<yyyymm>\d{6})-citibike-tripdata(?:\.csv)?\.zip$")


def list_prefix(prefix: str) -> list[dict]:
    objects, token = [], None
    while True:
        url = f"{BUCKET_URL}?list-type=2&prefix={prefix}"
        if token:
            from urllib.parse import quote
            url += f"&continuation-token={quote(token)}"
        body, _ = http_get(url)
        root = ET.fromstring(body)
        for c in root.findall("s3:Contents", NS):
            objects.append({
                "key": c.findtext("s3:Key", namespaces=NS),
                "last_modified": c.findtext("s3:LastModified", namespaces=NS),
                "etag": (c.findtext("s3:ETag", namespaces=NS) or "").strip('"'),
                "size_bytes": int(c.findtext("s3:Size", namespaces=NS)),
            })
        if root.findtext("s3:IsTruncated", namespaces=NS) == "true":
            token = root.findtext("s3:NextContinuationToken", namespaces=NS)
        else:
            return objects


def frozen_manifest(cfg: dict) -> dict:
    """Return the archive manifest for the configured months (frozen; no auto-expansion)."""
    hist = cfg["historical"]
    wanted = [m.replace("-", "") for m in cfg["modes"]["jc_full"]["months"]]
    listed = []
    for year in hist["years"]:
        listed += list_prefix(f"{hist['archive_prefix']}{year}")
    by_month, unexpected = {}, []
    for obj in listed:
        m = KEY_RE.match(obj["key"])
        if not m:
            unexpected.append(obj["key"])
            continue
        yyyymm = m.group("yyyymm")
        if yyyymm in wanted:
            if yyyymm in by_month:
                raise ValueError(f"two archives for month {yyyymm}: {by_month[yyyymm]['key']} / {obj['key']}")
            by_month[yyyymm] = {**obj, "month": f"{yyyymm[:4]}-{yyyymm[4:]}", "url": f"{BUCKET_URL}/{obj['key']}"}
        else:
            unexpected.append(obj["key"])
    missing = [f"{w[:4]}-{w[4:]}" for w in wanted if w not in by_month]
    archives = [by_month[w] for w in wanted if w in by_month]
    return {
        "listed_at_utc": iso(utc_now()),
        "listing_prefixes": [f"{hist['archive_prefix']}{y}" for y in hist["years"]],
        "cutoff_month_inclusive": hist["cutoff_month_inclusive"],
        "auto_expand_months": hist["auto_expand_months"],
        "n_expected": len(wanted),
        "n_found": len(archives),
        "missing_months": missing,
        "listed_not_selected": unexpected,
        "total_zip_bytes": sum(a["size_bytes"] for a in archives),
        "archives": archives,
    }

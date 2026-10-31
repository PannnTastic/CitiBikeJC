"""Phase 3: immutable ingest of JC- trip archives into HDFS Bronze for one mode.

  python -m citibike.ingest.trips_ingest --mode jc_smoke [--months 2025-01]

Per archive: download (temp -> size/MD5/zip check -> atomic promote) -> inspect members ->
upload raw ZIP + extracted CSV members to HDFS (write ._COPYING_ then rename) -> read back and
compare SHA-256 -> manifest (HDFS + local). Rerun skips verified archives (no duplication).
An existing Bronze object with different content is never overwritten (immutability)."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import zipfile
from pathlib import Path, PurePosixPath

from citibike.common import webhdfs
from citibike.common.config import PROJECT_ROOT, load_config, mode_months, namespace
from citibike.common.io_utils import iso, sha256_file, utc_now, write_json_atomic
from citibike.ingest import archive


def log(msg: str) -> None:
    print(f"[{iso(utc_now())}] {msg}", flush=True)


def hdfs_sha256(path: str) -> str:
    return hashlib.sha256(webhdfs.read_bytes(path)).hexdigest()


def ingest_month(cfg, ns, arc: dict, run_id: str) -> dict:
    yyyy, mm = arc["month"].split("-")
    part = f"year={yyyy}/month={mm}"
    zip_hdfs_dir = ns.hdfs("bronze/trips", part)
    csv_hdfs_dir = ns.hdfs("bronze/trips_csv", part)
    man_hdfs = ns.hdfs("manifests/ingest", f"{yyyy}{mm}.json")
    local_zip = PROJECT_ROOT / "data" / "raw" / "trips" / arc["key"]

    prior = None
    if webhdfs.status(man_hdfs) is not None:
        prior = json.loads(webhdfs.read_bytes(man_hdfs))

    dl = archive.download(arc["url"], local_zip, arc["size_bytes"], arc["etag"])
    log(f"{arc['key']}: {dl['status']} sha256={dl['sha256'][:16]}…")
    insp = archive.inspect_zip(local_zip)
    if not insp["headers_identical"]:
        raise RuntimeError(f"{arc['key']}: data members have different headers -> schema adapter needed")

    zip_hdfs = f"{zip_hdfs_dir}/{arc['key']}"
    st = webhdfs.status(zip_hdfs)
    if st is not None:
        if prior and prior.get("raw_zip", {}).get("sha256") == dl["sha256"] and st["length"] == dl["bytes"]:
            log(f"{arc['key']}: Bronze already holds verified identical archive -> SKIP (idempotent rerun)")
            prior["last_verified_run_id"] = run_id
            prior["last_rerun_result"] = "SKIPPED_VERIFIED_IDENTICAL"
            return prior
        if hdfs_sha256(zip_hdfs) != dl["sha256"]:
            raise RuntimeError(f"IMMUTABILITY: {zip_hdfs} exists with different content; refusing to overwrite")
        log(f"{arc['key']}: identical raw ZIP already in Bronze without manifest (interrupted run) -> resume")

    webhdfs.mkdirs(zip_hdfs_dir)
    webhdfs.mkdirs(csv_hdfs_dir)
    up = st if st is not None else webhdfs.upload(str(local_zip), zip_hdfs)
    zip_back = hdfs_sha256(zip_hdfs)
    if zip_back != dl["sha256"]:
        raise RuntimeError(f"read-back sha256 mismatch for {zip_hdfs}")

    staging = PROJECT_ROOT / "data" / "staging" / arc["key"].replace(".zip", "")
    staging.mkdir(parents=True, exist_ok=True)
    members_out = []
    with zipfile.ZipFile(local_zip) as zf:
        for m in insp["members"]:
            if not m["is_data_member"]:
                continue
            archive.check_member_name(m["name"])
            out = staging / PurePosixPath(m["name"]).name
            with zf.open(m["name"]) as src, open(out, "wb") as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
            if out.stat().st_size != m["file_size"]:
                raise RuntimeError(f"extracted size mismatch {out}")
            sha = sha256_file(out)
            dest = f"{csv_hdfs_dir}/{out.name}"
            if webhdfs.status(dest) is not None:
                if hdfs_sha256(dest) != sha:
                    raise RuntimeError(f"IMMUTABILITY: {dest} exists with different content")
                log(f"{dest}: identical member already present -> reuse")
            else:
                webhdfs.upload(str(out), dest)
            if hdfs_sha256(dest) != sha:
                raise RuntimeError(f"read-back sha256 mismatch for {dest}")
            members_out.append({"member": m["name"], "hdfs_path": dest, "bytes": m["file_size"],
                                "sha256": sha, "data_rows": m["data_rows"], "header": m["header"]})
    rec = {
        "schema_version": 1,
        "scope_id": ns.scope_id, "mode": ns.mode, "month": arc["month"],
        "source": {"url": arc["url"], "key": arc["key"], "etag": arc["etag"],
                   "s3_last_modified": arc["last_modified"], "size_bytes": arc["size_bytes"]},
        "download": dl,
        "raw_zip": {"hdfs_path": zip_hdfs, "bytes": up["length"], "sha256": zip_back,
                    "hdfs_modification_time_ms": up["modificationTime"], "replication": up["replication"]},
        "zip_members_total": insp["n_members"],
        "zip_members_ignored": [m["name"] for m in insp["members"] if not m["is_data_member"]],
        "csv_members": members_out,
        "compressed_bytes": arc["size_bytes"],
        "uncompressed_csv_bytes": insp["uncompressed_data_bytes"],
        "data_rows_parsed": insp["data_rows_total"],
        "status": "INGESTED_VERIFIED",
        "ingested_at_utc": iso(utc_now()),
        "run_id": run_id,
        "config_sha256": cfg["_config_sha256"],
    }
    webhdfs.mkdirs(ns.hdfs("manifests/ingest"))
    webhdfs.write_bytes(man_hdfs, json.dumps(rec, indent=2).encode())
    log(f"{arc['key']}: INGESTED rows={rec['data_rows_parsed']} csv_bytes={rec['uncompressed_csv_bytes']} "
        f"members={len(members_out)} -> {zip_hdfs_dir}")
    return rec


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    ap.add_argument("--months", default="", help="comma list; default = all months of the mode")
    args = ap.parse_args(argv)
    cfg = load_config()
    ns = namespace(cfg, args.mode)
    run_id = os.environ.get("CITIBIKE_RUN_ID") or utc_now().strftime("%Y%m%dT%H%M%SZ_ingest")
    frozen_path = PROJECT_ROOT / "manifests" / "jc_archives_frozen.json"
    frozen = json.loads(frozen_path.read_text())
    by_month = {a["month"]: a for a in frozen["archives"]}
    months = [m for m in args.months.split(",") if m] or mode_months(cfg, args.mode)
    bad = [m for m in months if m not in mode_months(cfg, args.mode)]
    if bad:
        raise SystemExit(f"months {bad} are not part of mode {args.mode}")
    missing = [m for m in months if m not in by_month]
    if missing:
        raise SystemExit(f"months {missing} missing from frozen manifest {frozen_path}")
    out = []
    for m in months:
        out.append(ingest_month(cfg, ns, by_month[m], run_id))
    agg = {
        "scope_id": ns.scope_id, "mode": ns.mode, "run_id": run_id, "generated_at_utc": iso(utc_now()),
        "frozen_manifest_sha256": sha256_file(frozen_path),
        "months": [r["month"] for r in out],
        "n_archives": len(out),
        "compressed_bytes_total": sum(r["compressed_bytes"] for r in out),
        "uncompressed_csv_bytes_total": sum(r["uncompressed_csv_bytes"] for r in out),
        "data_rows_parsed_total": sum(r["data_rows_parsed"] for r in out),
        "statuses": {r["month"]: r.get("last_rerun_result", r["status"]) for r in out},
        "archives": out,
        "note": "Raw rows include all endpoints in the JC- archives (JC, HB, other). JC scope is applied in Silver/Gold.",
    }
    write_json_atomic(PROJECT_ROOT / "manifests" / args.mode / "ingest_manifest.json", agg)
    ev = PROJECT_ROOT / "evidence" / "runs" / run_id
    write_json_atomic(ev / "ingest_manifest.json", agg)
    log(f"done: archives={agg['n_archives']} rows={agg['data_rows_parsed_total']} "
        f"zip_bytes={agg['compressed_bytes_total']} csv_bytes={agg['uncompressed_csv_bytes_total']} statuses={agg['statuses']}")


if __name__ == "__main__":
    sys.exit(main())

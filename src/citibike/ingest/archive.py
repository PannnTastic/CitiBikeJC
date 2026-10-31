"""Resumable-safe archive download (temp file -> verify -> atomic promote) and ZIP inspection."""
from __future__ import annotations

import csv
import hashlib
import io
import os
import time
import urllib.request
import zipfile
from pathlib import Path, PurePosixPath

from citibike.common.io_utils import USER_AGENT, iso, sha256_file, utc_now


class ArchiveError(RuntimeError):
    pass


def download(url: str, dest: Path, expected_size: int | None = None, expected_etag: str | None = None,
             timeout: float = 120.0, attempts: int = 4) -> dict:
    """Download to dest atomically. Skips if dest exists with the expected size+MD5 (idempotent)."""
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and expected_size is not None and dest.stat().st_size == expected_size:
        md5 = _md5(dest)
        if not expected_etag or "-" in expected_etag or md5 == expected_etag:
            return {"status": "SKIPPED_VERIFIED_EXISTING", "path": str(dest), "bytes": expected_size,
                    "sha256": sha256_file(dest), "md5": md5}
    tmp = dest.with_name(dest.name + ".part")
    last = None
    for i in range(1, attempts + 1):
        t0 = time.monotonic()
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=timeout) as resp, open(tmp, "wb") as out:
                while True:
                    blk = resp.read(1 << 20)
                    if not blk:
                        break
                    out.write(blk)
            size = tmp.stat().st_size
            if expected_size is not None and size != expected_size:
                raise ArchiveError(f"size mismatch {size} != {expected_size}")
            md5 = _md5(tmp)
            if expected_etag and "-" not in expected_etag and md5 != expected_etag:
                raise ArchiveError(f"md5 {md5} != ETag {expected_etag}")
            with zipfile.ZipFile(tmp) as zf:
                bad = zf.testzip()
                if bad is not None:
                    raise ArchiveError(f"corrupt member {bad}")
            os.replace(tmp, dest)
            return {"status": "DOWNLOADED", "path": str(dest), "bytes": size, "sha256": sha256_file(dest),
                    "md5": md5, "etag_check": "md5_match" if expected_etag and "-" not in expected_etag else "not_applicable",
                    "attempts": i, "elapsed_s": round(time.monotonic() - t0, 2), "fetched_at_utc": iso(utc_now())}
        except Exception as e:  # retried, then surfaced
            last = f"{type(e).__name__}: {e}"
            if tmp.exists():
                tmp.unlink()
            time.sleep(min(60, 2 ** i))
    raise ArchiveError(f"download failed after {attempts} attempts: {last}")


def _md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for blk in iter(lambda: fh.read(1 << 20), b""):
            h.update(blk)
    return h.hexdigest()


def is_data_member(name: str) -> bool:
    p = PurePosixPath(name)
    return (not name.endswith("/") and "__MACOSX" not in p.parts and not p.name.startswith("._")
            and p.suffix.lower() == ".csv")


def check_member_name(name: str) -> None:
    p = PurePosixPath(name)
    if p.is_absolute() or ".." in p.parts or "\\" in name:
        raise ArchiveError(f"unsafe member path (path traversal): {name!r}")


def inspect_zip(path: Path, count_rows: bool = True) -> dict:
    """Enumerate every member; header + parsed row count per CSV member (no single-CSV assumption)."""
    members, data_members = [], []
    with zipfile.ZipFile(path) as zf:
        for zi in zf.infolist():
            check_member_name(zi.filename)
            rec = {"name": zi.filename, "file_size": zi.file_size, "compress_size": zi.compress_size,
                   "crc32": f"{zi.CRC:08x}", "is_data_member": is_data_member(zi.filename)}
            members.append(rec)
            if rec["is_data_member"]:
                with zf.open(zi) as raw:
                    text = io.TextIOWrapper(raw, encoding="utf-8", newline="")
                    reader = csv.reader(text)
                    header = next(reader)
                    rows = sum(1 for _ in reader) if count_rows else None
                rec.update({"header": header, "n_columns": len(header), "data_rows": rows})
                data_members.append(rec)
    return {
        "n_members": len(members),
        "n_data_members": len(data_members),
        "members": members,
        "uncompressed_data_bytes": sum(m["file_size"] for m in data_members),
        "data_rows_total": sum(m["data_rows"] or 0 for m in data_members) if count_rows else None,
        "headers_identical": len({tuple(m["header"]) for m in data_members}) <= 1,
    }

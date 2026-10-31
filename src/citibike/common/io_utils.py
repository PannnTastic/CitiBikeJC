"""Small shared helpers: hashing, atomic JSON writes, UTC timestamps, bounded HTTP fetch."""
from __future__ import annotations

import email.utils
import hashlib
import json
import os
import random
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

USER_AGENT = "citibike-jc-course-project/1.1 (+ProyekAkhir_20230140021_20230140002)"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime | None) -> str | None:
    return None if dt is None else dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(path: str | Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            blk = fh.read(chunk)
            if not blk:
                break
            h.update(blk)
    return h.hexdigest()


def write_json_atomic(path: str | Path, obj, indent: int = 2) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, indent=indent, ensure_ascii=False, default=str)
        fh.write("\n")
    os.chmod(tmp, 0o644)  # mkstemp creates 0600; other project containers must be able to read
    os.replace(tmp, path)


class FetchError(RuntimeError):
    pass


def http_get(url: str, *, timeout: float = 30.0, max_attempts: int = 5, base_backoff: float = 2.0,
             max_backoff: float = 120.0, log=print) -> tuple[bytes, dict]:
    """GET with timeout, bounded exponential backoff + jitter on 429/5xx/network errors,
    honouring Retry-After. Returns (body, info) where info has status/headers/attempts/timing."""
    last_err = None
    for attempt in range(1, max_attempts + 1):
        t0 = time.monotonic()
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read()
                return body, {"status": resp.status, "headers": dict(resp.headers.items()), "attempts": attempt,
                              "elapsed_s": round(time.monotonic() - t0, 3), "fetched_at_utc": iso(utc_now())}
        except urllib.error.HTTPError as e:
            last_err = f"HTTP {e.code}"
            retryable = e.code == 429 or 500 <= e.code < 600
            retry_after = _retry_after_seconds(e.headers.get("Retry-After")) if e.headers else None
            if not retryable:
                raise FetchError(f"{url}: {last_err} (not retryable)") from e
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            last_err = f"{type(e).__name__}: {e}"
            retry_after = None
        if attempt == max_attempts:
            break
        delay = retry_after if retry_after is not None else min(max_backoff, base_backoff * 2 ** (attempt - 1))
        delay = delay + random.uniform(0, 0.25 * delay)
        log(f"[http_get] attempt {attempt} failed ({last_err}); retry in {delay:.1f}s")
        time.sleep(delay)
    raise FetchError(f"{url}: giving up after {max_attempts} attempts: {last_err}")


def _retry_after_seconds(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        try:
            dt = email.utils.parsedate_to_datetime(value)
            return max(0.0, (dt - utc_now()).total_seconds())
        except (TypeError, ValueError):
            return None

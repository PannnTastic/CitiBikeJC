"""Minimal WebHDFS client (requests-free, stdlib) for Python ingest steps.
Used for immutable Bronze uploads; Spark reads/writes HDFS natively."""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request

NAMENODE_HTTP = os.environ.get("WEBHDFS_URL", "http://namenode:9870")
USER = os.environ.get("HADOOP_USER_NAME", "citibike")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_opener = urllib.request.build_opener(_NoRedirect)


def _url(path: str, op: str, **params) -> str:
    q = {"op": op, "user.name": USER, **{k: str(v).lower() if isinstance(v, bool) else v for k, v in params.items()}}
    return f"{NAMENODE_HTTP}/webhdfs/v1{urllib.parse.quote(path)}?{urllib.parse.urlencode(q)}"


def status(path: str) -> dict | None:
    try:
        with urllib.request.urlopen(_url(path, "GETFILESTATUS"), timeout=30) as r:
            return json.load(r)["FileStatus"]
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def mkdirs(path: str) -> None:
    req = urllib.request.Request(_url(path, "MKDIRS"), method="PUT")
    with urllib.request.urlopen(req, timeout=30) as r:
        if not json.load(r).get("boolean"):
            raise RuntimeError(f"MKDIRS failed for {path}")


def upload(local_path: str, hdfs_path: str, overwrite: bool = False) -> dict:
    """Two-step WebHDFS CREATE: NameNode redirect -> DataNode write. Writes to <path>._COPYING_
    then RENAMEs into place so readers never see a partial file."""
    tmp = hdfs_path + "._COPYING_"
    req = urllib.request.Request(_url(tmp, "CREATE", overwrite=True), method="PUT")
    try:
        _opener.open(req, timeout=30)
        raise RuntimeError("expected 307 redirect from NameNode")
    except urllib.error.HTTPError as e:
        if e.code != 307:
            raise
        location = e.headers["Location"]
    with open(local_path, "rb") as fh:
        data = fh.read()
    put = urllib.request.Request(location, data=data, method="PUT",
                                 headers={"Content-Type": "application/octet-stream"})
    with urllib.request.urlopen(put, timeout=600) as r:
        if r.status != 201:
            raise RuntimeError(f"CREATE returned {r.status}")
    if overwrite and status(hdfs_path) is not None:
        delete(hdfs_path)
    ren = urllib.request.Request(_url(tmp, "RENAME", destination=hdfs_path), method="PUT")
    with urllib.request.urlopen(ren, timeout=30) as r:
        if not json.load(r).get("boolean"):
            raise RuntimeError(f"RENAME {tmp} -> {hdfs_path} failed (target exists?)")
    st = status(hdfs_path)
    if st is None or st["length"] != len(data):
        raise RuntimeError(f"post-upload size mismatch for {hdfs_path}: {st}")
    return st


def delete(path: str, recursive: bool = False) -> bool:
    req = urllib.request.Request(_url(path, "DELETE", recursive=recursive), method="DELETE")
    with urllib.request.urlopen(req, timeout=30) as r:
        return bool(json.load(r).get("boolean"))


def read_bytes(path: str) -> bytes:
    req = urllib.request.Request(_url(path, "OPEN"))
    try:
        _opener.open(req, timeout=30)
        raise RuntimeError("expected redirect")
    except urllib.error.HTTPError as e:
        if e.code != 307:
            raise
        location = e.headers["Location"]
    with urllib.request.urlopen(location, timeout=120) as r:
        return r.read()


def write_bytes(hdfs_path: str, data: bytes) -> dict:
    import tempfile
    with tempfile.NamedTemporaryFile(delete=False) as fh:
        fh.write(data)
        tmp = fh.name
    try:
        return upload(tmp, hdfs_path, overwrite=True)
    finally:
        os.unlink(tmp)


def list_dir(path: str) -> list[dict]:
    try:
        with urllib.request.urlopen(_url(path, "LISTSTATUS"), timeout=30) as r:
            return json.load(r)["FileStatuses"]["FileStatus"]
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return []
        raise

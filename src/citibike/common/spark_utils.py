"""Spark helpers shared by batch jobs: session, HDFS file helpers, JSON evidence on HDFS + local."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession

from citibike.common.config import PROJECT_ROOT
from citibike.common.io_utils import iso, utc_now, write_json_atomic


def get_spark(app: str) -> SparkSession:
    return SparkSession.builder.appName(app).getOrCreate()


def run_id(default_label: str) -> str:
    return os.environ.get("CITIBIKE_RUN_ID") or utc_now().strftime(f"%Y%m%dT%H%M%SZ_{default_label}")


def _fs(spark):
    jvm = spark._jvm
    return jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration()), jvm


def hdfs_exists(spark, path: str) -> bool:
    fs, jvm = _fs(spark)
    return fs.exists(jvm.org.apache.hadoop.fs.Path(path))


def hdfs_write_text(spark, path: str, text: str) -> None:
    fs, jvm = _fs(spark)
    p = jvm.org.apache.hadoop.fs.Path(path)
    tmp = jvm.org.apache.hadoop.fs.Path(path + "._tmp")
    out = fs.create(tmp, True)
    out.write(bytearray(text.encode("utf-8")))
    out.close()
    if fs.exists(p):
        fs.delete(p, False)
    fs.rename(tmp, p)


def hdfs_read_text(spark, path: str) -> str:
    return "\n".join(r.value for r in spark.read.text(path).collect())


def hdfs_du(spark, path: str) -> dict:
    fs, jvm = _fs(spark)
    p = jvm.org.apache.hadoop.fs.Path(path)
    if not fs.exists(p):
        return {"path": path, "exists": False}
    cs = fs.getContentSummary(p)
    return {"path": path, "exists": True, "bytes": cs.getLength(), "files": cs.getFileCount(),
            "dirs": cs.getDirectoryCount()}


def save_evidence(spark, obj: dict, hdfs_path: str | None, local_rel: str) -> None:
    """Write the same JSON to HDFS (lineage next to data) and to the local evidence folder."""
    text = json.dumps(obj, indent=2, default=str)
    if hdfs_path:
        hdfs_write_text(spark, hdfs_path, text)
    write_json_atomic(PROJECT_ROOT / local_rel, obj)


class Timer:
    def __init__(self):
        self.t0 = time.monotonic()
        self.marks = {}

    def mark(self, name: str) -> float:
        self.marks[name] = round(time.monotonic() - self.t0, 2)
        return self.marks[name]


def spark_env(spark) -> dict:
    sc = spark.sparkContext
    return {"spark_version": spark.version, "master": sc.master, "app_id": sc.applicationId,
            "default_parallelism": sc.defaultParallelism,
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "executor_memory": spark.conf.get("spark.executor.memory", None),
            "captured_at_utc": iso(utc_now())}

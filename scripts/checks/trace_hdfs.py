"""J06 helper: find one Kafka record (partition, offset, event_id) in HDFS raw archive and silver snapshots."""
import sys

from pyspark.sql import SparkSession, functions as F

root, part, off, event = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
s = SparkSession.builder.appName("j06_trace_hdfs").getOrCreate()
raw = s.read.parquet(f"hdfs://namenode:8020{root}/bronze/gbfs_events").filter((F.col("partition") == part) & (F.col("offset") == off))
r = raw.select("offset", "kafka_ts", "date", "hour", F.get_json_object("value", "$.event_id").alias("event_id")).collect()
print("raw_archive", [x.asDict() for x in r], "match", bool(r) and r[0]["event_id"] == event)
sv = s.read.parquet(f"hdfs://namenode:8020{root}/silver/gbfs/snapshots").filter(F.col("event_id") == event)
print("silver_snapshot rows", sv.count(),
      [x.asDict() for x in sv.select("batch_id", "quality_status", "canonical_station_id", "num_bikes_available", "is_installed").collect()])
s.stop()

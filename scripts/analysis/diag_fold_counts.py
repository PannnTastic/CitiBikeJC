"""Diagnostic (read-only): row counts per year_month of gold/features_f3 under the walk-forward filters, to explain
a fold-size change after the Oct 2026 holdout rebuild. Not part of the protocol."""
import sys
from pyspark.sql import SparkSession, functions as F
mode = sys.argv[1] if len(sys.argv) > 1 else "jc_full"
root = f"hdfs://namenode:8020/citibike/jersey_city_only/{mode}"
s = SparkSession.builder.appName("diag_fold_counts").getOrCreate()
f = s.read.parquet(f"{root}/gold/features_f3")
g = (f.filter("lag_available").groupBy("year_month")
       .agg(F.count(F.lit(1)).alias("rows_lag"),
            F.sum(F.col("dep_label_ok").cast("int")).alias("dep_ok"),
            F.sum(F.col("arr_label_ok").cast("int")).alias("arr_ok"),
            F.countDistinct("canonical_station_id").alias("stations"))
       .orderBy("year_month"))
for r in g.collect():
    print("DIAG", r["year_month"], r["rows_lag"], r["dep_ok"], r["arr_ok"], r["stations"], flush=True)
s.stop()

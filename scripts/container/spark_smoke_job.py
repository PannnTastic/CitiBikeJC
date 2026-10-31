"""Minimal real integration check (F05): Spark executors on the worker write Parquet to HDFS,
read it back, and the Kafka source class is loadable. Uses a tiny generated range -> this is an
infrastructure TEST_FIXTURE only, never analysis data."""
import time
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("citibike_health_spark_hdfs").getOrCreate()
path = f"hdfs://namenode:8020/tmp/spark_health_{int(time.time())}"
df = spark.range(0, 1000, numPartitions=4).withColumn("sq", F.col("id") * F.col("id"))
df.write.mode("overwrite").parquet(path)
back = spark.read.parquet(path)
n, s = back.count(), back.agg(F.sum("sq")).first()[0]
executors = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
# Kafka source provider must be on the classpath for Structured Streaming.
spark._jvm.java.lang.Class.forName("org.apache.spark.sql.kafka010.KafkaSourceProvider")
hadoop_fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
hadoop_fs.delete(spark._jvm.org.apache.hadoop.fs.Path(path), True)
assert n == 1000 and s == sum(i * i for i in range(1000)), (n, s)
print(f"spark_ok version={spark.version} executors={executors} rows={n} kafka_provider=loaded hdfs_roundtrip=ok")
spark.stop()

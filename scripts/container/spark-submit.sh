#!/usr/bin/env bash
# Driver wrapper used inside the spark-client container (client mode on the standalone cluster).
# Executors must reach the driver, so advertise this container's IP explicitly.
set -euo pipefail
DRIVER_IP="$(hostname -i | awk '{print $1}')"
exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --conf "spark.driver.host=${DRIVER_IP}" \
  --conf "spark.driver.bindAddress=0.0.0.0" \
  --conf "spark.driver.memory=${SPARK_DRIVER_MEMORY:-1g}" \
  --conf "spark.executor.memory=${SPARK_EXECUTOR_MEMORY:-2g}" \
  --conf "spark.executor.cores=${SPARK_EXECUTOR_CORES:-3}" \
  --conf "spark.cores.max=${SPARK_CORES_MAX:-3}" \
  --conf "spark.executorEnv.PYTHONPATH=/opt/project/src" \
  --conf "spark.executorEnv.HADOOP_USER_NAME=citibike" \
  "$@"

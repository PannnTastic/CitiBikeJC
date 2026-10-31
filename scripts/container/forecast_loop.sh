#!/usr/bin/env bash
# Hourly scheduler (inside the spark image): at start and then every hour at HH:05 UTC issue the
# forecast for the NEXT full hour (generated_at HH:05 < target_start HH+1:00). Failures are logged and
# retried next cycle; the web shows forecasts as expired when no valid one exists for the coming hour.
set -uo pipefail
MODE="${CITIBIKE_MODE:?}"
while true; do
  echo "[forecast_loop] $(date -u +%FT%TZ) issuing next-hour forecast for $MODE"
  /opt/project/scripts/container/spark-submit.sh /opt/project/src/citibike/serving/forecast_job.py --mode "$MODE" \
    2>&1 | grep -v -E "WARN (NativeCodeLoader|SparkStringUtils|DAGScheduler)" || echo "[forecast_loop] job failed (exit ${PIPESTATUS[0]})"
  now=$(date -u +%s); next=$(( (now / 3600 + 1) * 3600 + 300 ))
  echo "[forecast_loop] sleeping $(( next - now ))s until $(date -u -d @$next +%FT%TZ)"
  sleep $(( next - now ))
done

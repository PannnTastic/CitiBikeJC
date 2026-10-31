#!/usr/bin/env bash
# Create the HDFS namespace for one scope/mode (idempotent; never deletes anything).
set -euo pipefail
SCOPE="${1:?scope}"; MODE="${2:?mode}"
source "$HOME/citibike/env.sh"
cd "$(dirname "$0")/.."
ROOT="/citibike/${SCOPE}/${MODE}"
docker compose -f infra/compose.infra.yaml --env-file infra/.env exec -T namenode bash -c "
set -e
hdfs dfs -mkdir -p /citibike /tmp
hdfs dfs -chmod 1777 /tmp
hdfs dfs -chown citibike:supergroup /citibike
for d in bronze/trips bronze/gbfs silver/trips silver/stations silver/gbfs gold/station_hour gold/od_hour gold/windows models checkpoints quarantine manifests; do
  HADOOP_USER_NAME=citibike hdfs dfs -mkdir -p ${ROOT}/\$d
done
HADOOP_USER_NAME=citibike hdfs dfs -ls -R ${ROOT} | awk '{print \$1, \$3, \$8}'
"

#!/usr/bin/env bash
# J11 persistence: restart the shared infra containers WITHOUT removing volumes and verify that
# HDFS raw data, Kafka topic data/offsets, PostgreSQL rows and streaming checkpoints survive;
# the streaming app must resume from its checkpoint afterwards. Never uses `down -v`.
set -uo pipefail
MODE="${1:-jc_smoke}"
cd "$(dirname "$0")/../.."
source "$HOME/citibike/env.sh"
DC="docker compose -f infra/compose.infra.yaml --env-file infra/.env"
ROOT="/citibike/jersey_city_only/${MODE}"
TOPIC="citibike.jersey_city_only.${MODE}.station_status.v1"
SCHEMA="citibike_${MODE}"
PROJ="citibike-${MODE//_/-}"
snap() {
  echo "hdfs_bronze_trips=$($DC exec -T namenode hdfs dfs -count $ROOT/bronze/trips 2>/dev/null | awk '{print $2"files/"$3"B"}')"
  echo "hdfs_gold_station_hour=$($DC exec -T namenode hdfs dfs -count $ROOT/gold/station_hour 2>/dev/null | awk '{print $3"B"}')"
  echo "kafka_earliest=$($DC exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $TOPIC --time -2 2>/dev/null | awk -F: '{print $3}')"
  echo "pg_station_hour_heatmap=$($DC exec -T postgres psql -U citibike_admin -d citibike -Atc "select count(*) from $SCHEMA.hist_station_heatmap")"
  echo "pg_windows_before_restart_cutoff=$($DC exec -T postgres psql -U citibike_admin -d citibike -Atc "select count(*) from $SCHEMA.station_window where processed_at_utc < '$CUT'")"
}
CUT=$(date -u +%FT%TZ)
echo "== before"; before=$(snap); echo "$before"
end0=$($DC exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $TOPIC 2>/dev/null | awk -F: '{print $3}')
b0=$($DC exec -T postgres psql -U citibike_admin -d citibike -Atc "select max(batch_id) from $SCHEMA.stream_batches where query_name='latest'")
echo "== restarting infra containers (volumes kept)"
$DC restart namenode datanode kafka postgres spark-master spark-worker 2>&1 | tail -1
$DC up -d --wait namenode datanode kafka postgres spark-master spark-worker 2>&1 | tail -1
for c in streaming forecaster collector; do docker restart "${PROJ}-${c}-1" >/dev/null; done
sleep 180
echo "== after"; after=$(snap); echo "$after"
echo "checkpoints (grow while streaming; must still exist): $($DC exec -T namenode hdfs dfs -ls $ROOT/checkpoints 2>/dev/null | awk 'NR>1{print $8}' | tr '\n' ' ')"
b1=$($DC exec -T postgres psql -U citibike_admin -d citibike -Atc "select max(batch_id) from $SCHEMA.stream_batches where query_name='latest'")
end1=$($DC exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $TOPIC 2>/dev/null | awk -F: '{print $3}')
echo "kafka end offset before=$end0 after=$end1 ; latest batch_id before=$b0 after=$b1"
fail=0
[ "$before" = "$after" ] && echo "PASS HDFS/Kafka/PG state identical across restart" || { echo "FAIL state changed across restart"; fail=1; }
[ "$end1" -gt "$end0" ] && [ "$b1" -gt "$b0" ] && echo "PASS pipeline resumed (new Kafka records, batch ids continue from checkpoint)" || { echo "FAIL resume"; fail=1; }
exit $fail

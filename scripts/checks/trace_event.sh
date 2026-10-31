#!/usr/bin/env bash
# J06 evidence: trace one live event end-to-end by poll_id / event_id / Kafka offset.
#   collector outbox (sent) -> Kafka record at offset -> HDFS bronze/gbfs_events (raw archive)
#   -> HDFS silver/gbfs/snapshots -> PostgreSQL station_latest, with timestamps and latency.
set -euo pipefail
MODE="${1:-jc_smoke}"
cd "$(dirname "$0")/../.."
source "$HOME/citibike/env.sh"
DC="docker compose -f infra/compose.infra.yaml --env-file infra/.env"
SCHEMA="citibike_${MODE}"
TOPIC="citibike.jersey_city_only.${MODE}.station_status.v1"
ROOT="/citibike/jersey_city_only/${MODE}"
PROJ="citibike-${MODE//_/-}"

row=$($DC exec -T postgres psql -U citibike_admin -d citibike -AtF '|' -c \
  "SELECT station_id, station_name, poll_id, event_id, kafka_partition, kafka_offset, observed_at_utc, source_last_reported_utc, processed_at_utc,
          round(extract(epoch from processed_at_utc - observed_at_utc)::numeric,1)
   FROM ${SCHEMA}.station_latest WHERE canonical_station_id IS NOT NULL ORDER BY processed_at_utc DESC, station_id LIMIT 1")
IFS='|' read -r SID SNAME POLL EVENT PART OFF OBS REP PROC LAT <<< "$row"
echo "PG station_latest : station=$SID ($SNAME) poll_id=$POLL event_id=$EVENT partition=$PART offset=$OFF"
echo "                    observed_at=$OBS source_last_reported=$REP processed_at=$PROC  (observe->PG latency ${LAT}s)"

echo "-- collector outbox (sent) for poll_id"
docker exec "${PROJ}-collector-1" python -c "
import json,sys; p='/var/lib/collector/${MODE}/outbox/sent/${POLL}.json'; r=json.load(open(p))
ev=[e for e in r['events'] if e['event_id']=='${EVENT}']
print('outbox', p, 'observed_at', r['observed_at_utc'], 'payload_sha256', r['payload_sha256'][:16], 'stats', r['stats']); print('event_in_outbox', len(ev)==1)"

echo "-- Kafka record at partition ${PART} offset ${OFF}"
$DC exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "$TOPIC" \
  --partition "$PART" --offset "$OFF" --max-messages 1 --property print.key=true --property print.timestamp=true 2>/dev/null \
  | python3 -c "import sys,json; l=sys.stdin.read().strip(); ts,key,val=l.split('\t',2); v=json.loads(val); print(ts,'key',key,'event_id',v['event_id'],'poll_id',v['poll_id'],'match',v['event_id']=='${EVENT}')"

echo "-- HDFS raw archive + silver snapshot (Spark)"
$DC --profile tools run --rm -T --entrypoint /opt/spark/bin/spark-submit spark-client --master local[1] /dev/stdin <<PY 2>/dev/null | grep -E "^(raw|silver)"
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.getOrCreate()
raw = s.read.parquet("hdfs://namenode:8020${ROOT}/bronze/gbfs_events").filter((F.col("partition")==${PART}) & (F.col("offset")==${OFF}))
r = raw.select("offset","kafka_ts","date","hour", F.get_json_object("value","$.event_id").alias("event_id")).collect()
print("raw_archive", [x.asDict() for x in r], "match", bool(r) and r[0]["event_id"]=="${EVENT}")
sv = s.read.parquet("hdfs://namenode:8020${ROOT}/silver/gbfs/snapshots").filter(F.col("event_id")=="${EVENT}")
print("silver_snapshot rows", sv.count(), [x.asDict() for x in sv.select("batch_id","quality_status","canonical_station_id","num_bikes_available").collect()])
PY

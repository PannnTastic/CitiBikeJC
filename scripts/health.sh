#!/usr/bin/env bash
# Real health requests to every infra service (J01). Exit code = number of failed checks.
set -uo pipefail
MODE="${1:-jc_smoke}"
source "$HOME/citibike/env.sh"
cd "$(dirname "$0")/.."
DC="docker compose -f infra/compose.infra.yaml --env-file infra/.env"
fail=0
check() { local name="$1"; shift; local out; if out="$("$@" 2>&1)"; then echo "PASS $name :: $(echo "$out" | tail -1 | cut -c1-200)"; else echo "FAIL $name :: $(echo "$out" | tail -3 | tr '\n' ' ' | cut -c1-300)"; fail=$((fail+1)); fi; }

check namenode_active  $DC exec -T namenode bash -c "curl -fsS 'http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus' | grep -o '\"State\" : \"[a-z]*\"'"
check hdfs_safemode_off $DC exec -T namenode bash -c "hdfs dfsadmin -safemode get | grep -q 'OFF' && hdfs dfsadmin -safemode get"
check hdfs_live_datanodes $DC exec -T namenode bash -c "n=\$(hdfs dfsadmin -report 2>/dev/null | grep -c '^Name:'); echo live_datanodes=\$n; [ \$n -ge 1 ]"
check hdfs_write_read  $DC exec -T namenode bash -c "set -e; f=/tmp/healthcheck_\$\$; echo ok-\$(date -u +%s) > /tmp/h.txt; HADOOP_USER_NAME=citibike hdfs dfs -put -f /tmp/h.txt \$f; HADOOP_USER_NAME=citibike hdfs dfs -cat \$f; HADOOP_USER_NAME=citibike hdfs dfs -rm -skipTrash -f \$f >/dev/null"
check kafka_api        $DC exec -T kafka bash -c "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | head -1"
check kafka_topics     $DC exec -T kafka bash -c "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | tr '\n' ' '; echo listed"
check postgres_query   $DC exec -T postgres psql -U citibike_admin -d citibike -Atc "select 'pg '||version()"
check spark_master     $DC exec -T spark-master bash -c "curl -fsS http://localhost:8080/json/ | python3 -c 'import sys,json; d=json.load(sys.stdin); print(\"status=\",d[\"status\"],\"workers=\",len(d[\"workers\"]),\"cores=\",d[\"cores\"],\"memory_mb=\",d[\"memory\"]); assert d[\"status\"]==\"ALIVE\" and len(d[\"workers\"])>=1'"
check spark_job_hdfs   $DC --profile tools run --rm -T spark-client /opt/project/scripts/container/spark_smoke_job.py
echo "health: mode=$MODE failed_checks=$fail"
exit "$fail"

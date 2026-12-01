#!/usr/bin/env bash
# Start the Colima VM (profile citibike) and bring the full live stack back:
# infra (HDFS, Kafka, PostgreSQL, Spark) -> wait for HDFS safe mode OFF -> jc_full apps
# (collector, streaming) -> f3 forecaster + dashboard -> health.
# Optional: VM_MEMORY=8 make vm-up   (GiB; otherwise the profile's saved setting is reused)
set -uo pipefail
source "$HOME/citibike/env.sh"
cd "$(dirname "$0")/.."
log=evidence/vm_downtime.tsv
[ -f "$log" ] || printf 'event\tutc\tnote\n' > "$log"

if colima status -p citibike >/dev/null 2>&1; then
  echo "VM citibike already running."
else
  echo "Starting VM citibike..."
  colima start -p citibike ${VM_MEMORY:+--memory "$VM_MEMORY"} || { echo "colima start failed"; exit 1; }
  printf 'up\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${NOTE:-vm-up}" >> "$log"
fi

echo "Waiting for Docker..."
for i in $(seq 1 60); do docker info >/dev/null 2>&1 && break; sleep 2; done
docker info >/dev/null 2>&1 || { echo "Docker did not come up"; exit 1; }

echo "Disk inside VM:"; colima ssh -p citibike -- df -h /var/lib/docker | tail -1

make infra-up || { echo "infra-up failed"; exit 1; }

echo "Waiting for HDFS to leave safe mode (normal for <1-2 min after start)..."
DC="docker compose -f infra/compose.infra.yaml --env-file infra/.env"
for i in $(seq 1 60); do
  $DC exec -T namenode hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF && break; sleep 5
done
if ! $DC exec -T namenode hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF; then
  echo "HDFS still in safe mode after 5 min. Check disk (df above); if the disk is full, free space"
  echo "(docker image prune -f) before running: hdfs dfsadmin -safemode leave. Stopping here."; exit 1
fi

# Only what was live before the stop: collector + streaming (jc_full) and the f3 forecaster/dashboard.
# The pre-f3 jc_full forecaster/web stay stopped (not part of the live set since f3).
make apps-up MODE=jc_full SERVICES="collector streaming" && make apps-up-f3 MODE=jc_full || { echo "apps-up failed"; exit 1; }
make health MODE=jc_full
echo "Live stack is up. Dashboard f3 on 127.0.0.1:18504 (via SSH tunnel). The live map fills in ~5-10 min."

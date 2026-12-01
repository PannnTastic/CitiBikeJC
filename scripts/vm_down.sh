#!/usr/bin/env bash
# Stop the Colima VM (profile citibike) gracefully to free RAM on the shared host.
# The VM disk is kept: HDFS, PostgreSQL, Kafka, checkpoints and images all survive.
# NEVER use `colima delete` (wipes the VM disk) or `docker compose down -v` (wipes volumes).
# While the VM is down there is NO live GBFS collection: that gap is permanent (GBFS keeps no
# history), so the stop/start times are appended to evidence/vm_downtime.tsv for the report.
set -uo pipefail
source "$HOME/citibike/env.sh"
cd "$(dirname "$0")/.."
log=evidence/vm_downtime.tsv
[ -f "$log" ] || printf 'event\tutc\tnote\n' > "$log"

if ! colima status -p citibike >/dev/null 2>&1; then
  echo "VM citibike is already stopped."; exit 0
fi
printf 'down\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${NOTE:-manual stop (free RAM)}" >> "$log"
echo "Stopping VM citibike (containers get SIGTERM, volumes kept)..."
colima stop -p citibike
colima list
echo "Done. Start again with: make vm-up"

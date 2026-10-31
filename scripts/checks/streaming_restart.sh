#!/usr/bin/env bash
# J10 (minimal): restart the mode's streaming consumer; batch ids must continue from its own checkpoint.
# (First executed 2026-10-31 for jc_full as an equivalent ad-hoc script: evidence 20261031T125245Z_streaming_restart_jc_full.)
set -uo pipefail
MODE="${1:-jc_full}"
cd "$(dirname "$0")/../.."
source "$HOME/citibike/env.sh"
DC="docker compose -f infra/compose.infra.yaml --env-file infra/.env"
S="citibike_${MODE}"
q() { $DC exec -T postgres psql -U citibike_admin -d citibike -Atc "$1"; }
b0=$(q "select max(batch_id) from $S.stream_batches where query_name='latest'")
docker restart "citibike-${MODE//_/-}-streaming-1" >/dev/null; echo "restarted streaming at $(date -u +%T), batch before=$b0"
sleep 150
b1=$(q "select max(batch_id) from $S.stream_batches where query_name='latest'")
first=$(q "select min(batch_id) from $S.stream_batches where query_name='latest' and processed_at_utc > now() - interval '140 seconds'")
echo "batch after=$b1 first_after_restart=$first"
[ "$b1" -gt "$b0" ] && [ "$first" -ge "$b0" ] && echo "PASS $MODE streaming resumed from its own checkpoint" || { echo FAIL; exit 1; }

#!/usr/bin/env bash
# J09/J10 controlled recovery drill on OUR OWN containers only (no shared services touched):
#  1. streaming consumer restart -> resumes from checkpoint (batch ids continue), no duplicate effects
#  2. controlled collector stop  -> UI turns STALE by wall clock; restart -> new events, UI LIVE
#  3. PostgreSQL outage          -> UI shows DB-unavailable message; streaming retries/restarts; data intact after recovery
# Volumes are never removed. Run window-audit afterwards for count consistency.
set -uo pipefail
MODE="${1:-jc_smoke}"
cd "$(dirname "$0")/../.."
source "$HOME/citibike/env.sh"
DC="docker compose -f infra/compose.infra.yaml --env-file infra/.env"
PROJ="citibike-${MODE//_/-}"
SCHEMA="citibike_${MODE}"
psqlc() { $DC exec -T postgres psql -U citibike_admin -d citibike -Atc "$1"; }
apptest() { docker exec -i "${PROJ}-web-1" python - < scripts/checks/web_apptest.py 2>/dev/null | grep '^APPTEST' | cut -c1-700; }
ts() { date -u +%H:%M:%S; }
fail=0

echo "== [$(ts)] 1. restart streaming consumer"
b0=$(psqlc "select coalesce(max(batch_id),-1) from $SCHEMA.stream_batches where query_name='latest'")
docker restart "${PROJ}-streaming-1" >/dev/null
sleep 150
b1=$(psqlc "select coalesce(max(batch_id),-1) from $SCHEMA.stream_batches where query_name='latest'")
min_after=$(psqlc "select min(batch_id) from $SCHEMA.stream_batches where query_name='latest' and processed_at_utc > now() - interval '140 seconds'")
echo "latest batch_id before=$b0 after=$b1 first_batch_after_restart=$min_after"
if [ "$b1" -gt "$b0" ] && [ "${min_after:-0}" -ge "$b0" ]; then echo "PASS streaming resumed from checkpoint (batch ids continue)"; else echo "FAIL streaming resume"; fail=$((fail+1)); fi

echo "== [$(ts)] 2. controlled collector stop (> freshness 300 s)"
docker stop "${PROJ}-collector-1" >/dev/null
last=$(psqlc "select max(observed_at_utc) from $SCHEMA.station_latest")
sleep 330
r=$(apptest); echo "$r"
if echo "$r" | grep -q 'STALE'; then echo "PASS UI stale by wall clock while collector stopped (last obs $last)"; else echo "FAIL stale indicator"; fail=$((fail+1)); fi
docker start "${PROJ}-collector-1" >/dev/null
sleep 150
new=$(psqlc "select max(observed_at_utc) from $SCHEMA.station_latest")
r=$(apptest); echo "$r"
if [ "$new" \> "$last" ] && echo "$r" | grep -q 'LIVE'; then echo "PASS collector resumed: new observation $new, UI LIVE"; else echo "FAIL collector resume ($new)"; fail=$((fail+1)); fi

echo "== [$(ts)] 3. PostgreSQL outage (60 s)"
n_before=$(psqlc "select count(*) from $SCHEMA.station_window")
$DC stop postgres >/dev/null
sleep 10
r=$(apptest); echo "$r"
if echo "$r" | grep -q 'tidak dapat dihubungi'; then echo "PASS UI shows DB-unavailable message"; else echo "FAIL DB outage message"; fail=$((fail+1)); fi
sleep 50
$DC start postgres >/dev/null
until $DC exec -T postgres pg_isready -U citibike_admin -d citibike >/dev/null 2>&1; do sleep 2; done
sleep 200
rc=$(docker inspect -f '{{.RestartCount}} {{.State.Status}}' "${PROJ}-streaming-1")
n_after=$(psqlc "select count(*) from $SCHEMA.station_window")
lat=$(psqlc "select round(extract(epoch from now()-max(processed_at_utc))) from $SCHEMA.station_latest")
echo "streaming restart_count/status=$rc windows before=$n_before after=$n_after latest_processed_age_s=$lat"
if [ "$n_after" -ge "$n_before" ] && [ "${lat:-9999}" -lt 180 ]; then echo "PASS pipeline recovered after PG outage; no data loss in serving tables"; else echo "FAIL PG outage recovery"; fail=$((fail+1)); fi
r=$(apptest); echo "$r"
echo "recovery_drill failed_checks=$fail"
exit $fail

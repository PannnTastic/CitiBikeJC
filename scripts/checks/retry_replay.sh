#!/usr/bin/env bash
# J07/J10 evidence: simulate a collector crash after the poll was durably written but before the
# publish was confirmed -> on restart the SAME poll (same poll_id / event_ids) is re-published.
# Afterwards run scripts/checks/window_audit.sh to prove windows/latest did not double count.
set -euo pipefail
MODE="${1:-jc_smoke}"
cd "$(dirname "$0")/../.."
source "$HOME/citibike/env.sh"
DC="docker compose -f infra/compose.infra.yaml --env-file infra/.env"
PROJ="citibike-${MODE//_/-}"
TOPIC="citibike.jersey_city_only.${MODE}.station_status.v1"
C="${PROJ}-collector-1"
end_offset() { $DC exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$TOPIC" 2>/dev/null | awk -F: '{print $3}'; }
POLL=$(docker exec "$C" sh -c "ls -1 /var/lib/collector/${MODE}/outbox/sent | sort | tail -1" | sed 's/\.json$//')
echo "replaying poll_id=$POLL (already published once)"
before=$(end_offset)
docker exec "$C" sh -c "cp /var/lib/collector/${MODE}/outbox/sent/${POLL}.json /var/lib/collector/${MODE}/outbox/pending/${POLL}.json"
docker restart "$C" >/dev/null
sleep 20
docker logs --since 30s "$C" 2>&1 | grep -E "recovered pending|collector start" | cut -c1-200
after=$(end_offset)
echo "kafka end offset before=$before after_restart=$after (expect +78 replayed records, plus a new poll if one ran)"
echo "$POLL" > "evidence/runs/${CITIBIKE_RUN_ID:-manual}/replayed_poll_id.txt" 2>/dev/null || true

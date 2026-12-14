#!/usr/bin/env bash
# Run from the repository root under the Docker group.
set -euo pipefail
duration="${1:-1860}"
schema=citibike_jc_full
query="SELECT extract(epoch from now())::bigint, extract(epoch from max(observed_at_utc))::bigint,
              count(*) FILTER (WHERE is_installed AND observed_at_utc > now() - interval '5 minutes'),
              (SELECT extract(epoch from max(window_end_utc))::bigint FROM $schema.station_window),
              (SELECT max(batch_id) FROM $schema.stream_batches WHERE query_name = 'latest')
         FROM $schema.station_latest"
printf 'checked_epoch|observed_epoch|installed_fresh|window_end_epoch|latest_batch_id\n'
start=0 previous=0 initial_window=0 changes=0
deadline=$((SECONDS + 1800))
while :; do
    row=$(docker exec citibike-infra-postgres-1 psql -U citibike_admin -d citibike -Atc "$query")
    IFS='|' read -r now observation fresh window batch <<< "$row"
    if (( start == 0 )); then
        (( SECONDS < deadline )) || { echo "FAIL: no fresh observations within 30 minutes"; exit 1; }
        if (( now - ${observation:-0} > 300 || fresh < 70 )); then
            sleep 20
            continue
        fi
        start=$SECONDS
        initial_window=${window:-0}
    fi
    printf '%s\n' "$row"
    if (( now - observation > 300 || observation - now > 5 || fresh < 70 || observation < previous )); then
        echo "FAIL: stale or regressing observations"
        exit 1
    fi
    if (( previous > 0 && observation > previous )); then changes=$((changes + 1)); fi
    previous=$observation
    if (( SECONDS - start >= duration )); then
        (( changes >= duration / 180 && ${window:-0} > initial_window )) ||
            { echo "FAIL: insufficient observation changes or no finalized window advance"; exit 1; }
        printf 'PASS elapsed_seconds=%s observation_advances=%s\n' "$((SECONDS - start))" "$changes"
        break
    fi
    sleep 30
done

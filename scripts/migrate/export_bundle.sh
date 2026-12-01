#!/usr/bin/env bash
# Export the jc_full state for moving to another host (annarbor -> bda, 2026-12).
# Runs on the SOURCE host with the infra up. Read-only on HDFS/PostgreSQL.
#   HDFS  /citibike/jersey_city_only/jc_full  -> one tar per unit (bronze/*, silver/*, gold/*, models, manifests, quarantine)
#         skipped: checkpoints (streaming restarts fresh on the new Kafka), *_bak_* / *.bak-* backups
#   PostgreSQL schema citibike_jc_full -> pg_dump custom format (no owner/privileges; no role passwords)
# Each unit is staged in the namenode container's /tmp one at a time (the VM disk is small), streamed to the
# host, then removed. Files > 1900 MiB are split (GitHub release asset limit 2 GiB). SHA256SUMS covers all parts.
# Usage: bash scripts/migrate/export_bundle.sh [OUT_DIR]     (default ~/citibike/export/bda_<UTCdate>)
set -euo pipefail
source "$HOME/citibike/env.sh"
cd "$(dirname "$0")/../.."
ROOT=/citibike/jersey_city_only/jc_full
OUT="${1:-$HOME/citibike/export/bda_$(date -u +%Y%m%d)}"
mkdir -p "$OUT"
DC="docker compose -f infra/compose.infra.yaml --env-file infra/.env"
nn() { $DC exec -T namenode bash -c "$1" </dev/null; }

units=$(nn "for top in bronze silver gold; do hdfs dfs -ls -C $ROOT/\$top; done; for d in models manifests quarantine; do echo $ROOT/\$d; done" \
        | grep -vE '_bak_|\.bak-' | sed "s#^$ROOT/##")
echo "units:"; echo "$units" | sed 's/^/  /'

for u in $units; do
  name="hdfs__${u//\//__}.tar"
  if [ -f "$OUT/.done_$name" ]; then echo "skip $u (already exported)"; continue; fi
  echo "== $u"
  nn "rm -rf /tmp/exp && mkdir -p /tmp/exp/$(dirname "$u") && HADOOP_USER_NAME=citibike hdfs dfs -get $ROOT/$u /tmp/exp/$(dirname "$u")/"
  if [[ "$u" == models ]]; then nn "rm -rf /tmp/exp/models/*.bak-*"; fi
  $DC exec -T namenode tar -C /tmp/exp -cf - "$u" </dev/null > "$OUT/$name"
  nn "rm -rf /tmp/exp"
  sz=$(stat -f%z "$OUT/$name" 2>/dev/null || stat -c%s "$OUT/$name")
  if [ "$sz" -gt $((1900*1024*1024)) ]; then
    split -b 1900m -a 2 "$OUT/$name" "$OUT/$name.part_" && rm "$OUT/$name"
  fi
  touch "$OUT/.done_$name"
done

echo "== postgres citibike_jc_full"
$DC exec -T postgres pg_dump -U citibike_admin -d citibike -n citibike_jc_full -Fc --no-owner --no-privileges </dev/null \
  > "$OUT/pg_citibike_jc_full.dump"

{ echo "source_host=$(hostname -s)"; echo "exported_utc=$(date -u +%FT%TZ)"; echo "git_commit=$(git rev-parse HEAD 2>/dev/null)";
  echo "hdfs_root=$ROOT"; echo "units:"; echo "$units"; echo "hdfs_du:"; nn "hdfs dfs -du $ROOT"; } > "$OUT/MANIFEST.txt"
( cd "$OUT" && shasum -a 256 hdfs__* pg_citibike_jc_full.dump MANIFEST.txt > SHA256SUMS )
du -sh "$OUT"; ls -l "$OUT"

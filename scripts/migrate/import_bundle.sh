#!/usr/bin/env bash
# Import a bundle made by export_bundle.sh into a FRESH host (bda). Run from the repo root after:
#   make init-env, make build, make infra-up  (HDFS must be out of safe mode)
# Refuses to overwrite: aborts if an HDFS unit path or the PostgreSQL schema already exists.
# Usage: bash scripts/migrate/import_bundle.sh BUNDLE_DIR
set -euo pipefail
source "$HOME/citibike/env.sh"
B="$(cd "${1:?bundle dir}" && pwd)"
cd "$(dirname "$0")/../.."
ROOT=/citibike/jersey_city_only/jc_full
DC="docker compose -f infra/compose.infra.yaml --env-file infra/.env"
nn() { $DC exec -T namenode bash -c "$1" </dev/null; }

echo "== verify checksums"; ( cd "$B" && sha256sum -c SHA256SUMS )

nn "hdfs dfs -mkdir -p /citibike /tmp && hdfs dfs -chmod 1777 /tmp && hdfs dfs -chown citibike:supergroup /citibike && HADOOP_USER_NAME=citibike hdfs dfs -mkdir -p $ROOT/bronze $ROOT/silver $ROOT/gold"

# Streaming sinks are imported under *_annarbor: a fresh streaming query on bda restarts batch_id at 0 and would
#  - overwrite silver/gbfs/snapshots/batch_id=N and gold/windows/batch_id=N (mode overwrite per batch), and
#  - silently skip writes to bronze/gbfs_events (its _spark_metadata log already holds batch 0..N).
# Keeping the annarbor history under its own name avoids both; the live paths start empty on bda.
dest_of() { case "$1" in bronze/gbfs_events|silver/gbfs|gold/windows) echo "${1}_annarbor" ;; *) echo "$1" ;; esac; }

for f in $(ls "$B" | grep -E '^hdfs__.*\.tar(\.part_aa)?$'); do
  base="${f%.part_aa}"; u="${base#hdfs__}"; u="${u%.tar}"; u="${u//__//}"; d="$(dest_of "$u")"
  if nn "hdfs dfs -test -e $ROOT/$d"; then echo "ABORT: $ROOT/$d already exists (refusing to overwrite)"; exit 1; fi
  echo "== $u -> $d"
  nn "rm -rf /tmp/imp && mkdir -p /tmp/imp"
  if [[ "$f" == *.part_aa ]]; then cat "$B/$base".part_*; else cat "$B/$f"; fi \
    | $DC exec -T namenode tar -C /tmp/imp -xf -
  nn "HADOOP_USER_NAME=citibike hdfs dfs -put /tmp/imp/$u $ROOT/$d && rm -rf /tmp/imp"
done
nn "HADOOP_USER_NAME=citibike hdfs dfs -mkdir -p $ROOT/checkpoints && hdfs dfs -du -h $ROOT"

echo "== postgres"
if $DC exec -T postgres psql -U citibike_admin -d citibike -Atc "select 1 from pg_namespace where nspname='citibike_jc_full'" </dev/null | grep -q 1; then
  echo "ABORT: schema citibike_jc_full already exists"; exit 1; fi
$DC exec -T postgres pg_restore -U citibike_admin -d citibike --no-owner --no-privileges --exit-on-error < "$B/pg_citibike_jc_full.dump"
$DC exec -T postgres psql -U citibike_admin -d citibike -Atc \
  "analyze; select relname, n_live_tup from pg_stat_user_tables where schemaname='citibike_jc_full' order by 1" </dev/null
echo "import done. Next: make migrate MODE=jc_full (web role + grants), make kafka-topic MODE=jc_full, apps."

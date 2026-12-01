#!/usr/bin/env bash
# Unattended annarbor -> bda migration (run ON bda from the repo root, as kelompok01, without sudo).
# Resumable: each phase writes a marker in ~/citibike/migration_state; re-running skips finished phases.
# Prerequisites (done by the user before starting): docker usable without sudo, make installed,
# GH_TOKEN exported (fine-grained, repo CitiBikeJC, Contents read), repo cloned to
#   ~/citibike/ProyekAkhir_20230140021_20230140002.
# Env: ALLOW_CAMPUS_DASHBOARD=1  -> WEB_BIND=0.0.0.0 (dashboard reachable from the campus LAN; ufw rule by the user)
#      TAG (default bda-migration-20261201), RELEASE_WAIT_MIN (default 240)
# Exit codes: 0 ok, 2 preflight, 3 build, 4 infra, 5 release wait/download, 6 import, 7 apps, 8 verification.
set -uo pipefail
cd "$(dirname "$0")/../.."
REPO_DIR="$(pwd)"; TAG="${TAG:-bda-migration-20261201}"; ST="$HOME/citibike/migration_state"
BUNDLE="$HOME/citibike/import/bda_${TAG#bda-migration-}"
LOG="$HOME/citibike/logs/bda_autorun.log"; RES="$REPO_DIR/docs/migration/BDA_RESULT.md"
mkdir -p "$ST" "$HOME/citibike/logs" "$HOME/citibike/import"
exec > >(tee -a "$LOG") 2>&1
ts() { date -u +%FT%TZ; }
say() { echo "[$(ts)] $*"; }
done_() { [ -f "$ST/$1" ]; }
mark() { date -u +%FT%TZ > "$ST/$1"; }
fail() { local code="$1"; shift; say "FAIL($code): $*"; echo "- $(ts) **FAIL ($code)**: $*" >> "$RES"; exit "$code"; }
note() { echo "- $(ts) $*" >> "$RES"; }
DCI="docker compose -f infra/compose.infra.yaml --env-file infra/.env"
psqlq() { $DCI exec -T postgres psql -U citibike_admin -d citibike -Atc "$1" </dev/null; }

[ -f "$RES" ] || { echo "# Hasil migrasi bda (otomatis, scripts/migrate/bda_autorun.sh)"; echo; echo "Host: $(hostname) / $(uname -m). Commit: $(git rev-parse --short HEAD)."; echo; } > "$RES"
say "== bda_autorun start (tag=$TAG)"

# ---- 0 preflight (always) -----------------------------------------------------------------------
[ -f "$HOME/citibike/env.sh" ] || printf '%s\n' '# CitiBike JC env (bda: Linux, docker native, no Colima)' 'export PATH="$HOME/.local/bin:$PATH"' > "$HOME/citibike/env.sh"
docker info >/dev/null 2>&1 || fail 2 "docker not usable without sudo (install docker, usermod -aG docker, re-login)"
docker compose version >/dev/null 2>&1 || fail 2 "docker compose plugin missing"
command -v make >/dev/null || fail 2 "make missing (sudo apt-get install -y make)"
: "${GH_TOKEN:?GH_TOKEN not exported}"
code=$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $GH_TOKEN" https://api.github.com/repos/PannnTastic/CitiBikeJC)
[ "$code" = 200 ] || fail 2 "GH_TOKEN cannot read PannnTastic/CitiBikeJC (HTTP $code)"
for u in https://repo1.maven.org/maven2/ https://archive.apache.org/dist/ https://registry-1.docker.io/v2/ https://gbfs.citibikenyc.com/gbfs/gbfs.json https://api.open-meteo.com/v1/forecast; do
  c=$(curl -s -o /dev/null -m 15 -w '%{http_code}' "$u"); [ "$c" != 000 ] || fail 2 "no network to $u"
done
free_gb=$(df -BG --output=avail "$HOME" | tail -1 | tr -dc 0-9)
done_ import && need=12 || need=30
[ "$free_gb" -ge "$need" ] || fail 2 "only ${free_gb}G free on \$HOME (need >= ${need}G)"
say "preflight ok (free ${free_gb}G)"

# ---- 1 secrets ------------------------------------------------------------------------------------
if ! done_ env; then
  [ -f infra/.env ] || make init-env || fail 2 "make init-env failed"
  if [ "${ALLOW_CAMPUS_DASHBOARD:-0}" = 1 ] && ! grep -q '^WEB_BIND=' infra/.env; then echo 'WEB_BIND=0.0.0.0' >> infra/.env; fi
  chmod 600 infra/.env; mark env; note "infra/.env dibuat (password baru, tidak dicetak); WEB_BIND=$(grep -q '^WEB_BIND=0.0.0.0' infra/.env && echo 0.0.0.0 || echo 127.0.0.1)"
fi

# ---- 2 build ----------------------------------------------------------------------------------------
if ! done_ build; then
  say "== build images (x86_64)"; t0=$(date +%s)
  for i in 1 2; do make build && make build-app MODE=jc_full && ok=1 && break; ok=0; say "build attempt $i failed; retry in 60s"; sleep 60; done
  [ "${ok:-0}" = 1 ] || fail 3 "make build / build-app failed twice (see $LOG)"
  mark build; note "build image selesai dalam $(( ($(date +%s)-t0)/60 )) menit: $(docker images --format '{{.Repository}}:{{.Tag}}' | grep citibike | tr '\n' ' ')"
fi

# ---- 3 infra -------------------------------------------------------------------------------------
say "== infra up"
make infra-up || { sleep 30; make infra-up; } || fail 4 "make infra-up failed"
for i in $(seq 1 60); do $DCI exec -T namenode hdfs dfsadmin -safemode get </dev/null 2>/dev/null | grep -q OFF && break; sleep 10; done
$DCI exec -T namenode hdfs dfsadmin -safemode get </dev/null | grep -q OFF || fail 4 "HDFS still in safe mode after 10 min (check disk: df -h)"
done_ infra || { mark infra; note "infra up, HDFS safe mode OFF"; }

# ---- 4 wait for the release to be complete, then download -------------------------------------
if ! done_ download; then
  say "== wait for release $TAG to be complete"
  API="https://api.github.com/repos/PannnTastic/CitiBikeJC"
  H=(-H "Authorization: Bearer $GH_TOKEN" -H "X-GitHub-Api-Version: 2022-11-28")
  deadline=$(( $(date +%s) + ${RELEASE_WAIT_MIN:-240}*60 ))
  while :; do
    rel=$(curl -s "${H[@]}" -H "Accept: application/vnd.github+json" "$API/releases/tags/$TAG")
    sid=$(printf '%s' "$rel" | python3 -c 'import sys,json; d=json.load(sys.stdin); print(next((a["id"] for a in d.get("assets",[]) if a["name"]=="SHA256SUMS" and a["state"]=="uploaded"),""))' 2>/dev/null)
    if [ -n "$sid" ]; then
      need=$(curl -fsSL "${H[@]}" -H "Accept: application/octet-stream" "$API/releases/assets/$sid" | awk '{print $2}' | sort)
      have=$(printf '%s' "$rel" | python3 -c 'import sys,json; [print(a["name"]) for a in json.load(sys.stdin)["assets"] if a["state"]=="uploaded"]' | sort)
      missing=$(comm -23 <(echo "$need") <(echo "$have") | wc -l)
      [ "$missing" -eq 0 ] && break
      say "release not complete yet: $missing file(s) missing"
    else say "release $TAG / SHA256SUMS not available yet"; fi
    [ "$(date +%s)" -lt "$deadline" ] || fail 5 "release $TAG still incomplete after ${RELEASE_WAIT_MIN:-240} min"
    sleep 300
  done
  for i in 1 2 3; do bash scripts/migrate/download_release.sh "$TAG" "$BUNDLE" && ok=1 && break; ok=0; say "download attempt $i failed; retry in 120s"; sleep 120; done
  [ "${ok:-0}" = 1 ] || fail 5 "download/checksum failed 3x"
  mark download; note "release $TAG diunduh ke $BUNDLE, SHA256 cocok ($(du -sh "$BUNDLE" | cut -f1))"
fi

# ---- 5 import ------------------------------------------------------------------------------------
if ! done_ import; then
  say "== import"
  bash scripts/migrate/import_bundle.sh "$BUNDLE" || fail 6 "import_bundle.sh failed (it refuses to overwrite; inspect before retrying)"
  mark import; note "impor HDFS + pg_restore selesai: $(psqlq "select count(*) from citibike_jc_full.station_window") baris station_window, $(psqlq "select count(*) from citibike_jc_full.forecast_runs") forecast_runs"
fi

# ---- 6 serving + apps ------------------------------------------------------------------------------
if ! done_ apps; then
  say "== serving + apps"
  make migrate MODE=jc_full && make hdfs-init MODE=jc_full && make kafka-topic MODE=jc_full || fail 7 "migrate/hdfs-init/kafka-topic failed"
  if [ -z "$(psqlq "select 1 from pg_tables where schemaname='citibike_jc_full' and tablename='stream_batches_annarbor'")" ]; then
    psqlq "create table citibike_jc_full.stream_batches_annarbor as table citibike_jc_full.stream_batches; truncate citibike_jc_full.stream_batches;" \
      || fail 7 "archiving stream_batches failed"
  fi
  date -u +%FT%TZ > "$ST/apps_start"
  make apps-up MODE=jc_full SERVICES="collector streaming" && make apps-up-f3 MODE=jc_full || fail 7 "apps-up failed"
  printf 'up\t%s\t%s\n' "$(cat "$ST/apps_start")" "bda collector start (migration from annarbor)" >> evidence/vm_downtime.tsv
  mark apps; note "apps jalan sejak $(cat "$ST/apps_start"): collector, streaming, forecaster-f3, web-f3"
fi

# ---- 7 verification ------------------------------------------------------------------------------
say "== verify"; vfail=0
make health MODE=jc_full > "$ST/health.txt" 2>&1; grep -q 'failed_checks=0' "$ST/health.txt" && note "make health: failed_checks=0" || { note "make health GAGAL: $(grep -E '^FAIL' "$ST/health.txt" | tr '\n' ' ')"; vfail=1; }
c=$(curl -s -o /dev/null -m 15 -w '%{http_code}' http://127.0.0.1:18504/); note "dashboard 127.0.0.1:18504 -> HTTP $c"; [ "$c" = 200 ] || vfail=1
start=$(cat "$ST/apps_start"); fresh=0
for i in $(seq 1 20); do
  fresh=$(psqlq "select count(*) from citibike_jc_full.station_latest where is_installed and observed_at_utc > now()-interval '10 min' and observed_at_utc > '$start'")
  [ "${fresh:-0}" -ge 70 ] && break; sleep 60
done
note "stasiun segar (data bda, <10 menit): ${fresh:-0} (harapan ±76/78)"; [ "${fresh:-0}" -ge 70 ] || vfail=1
fc=""
for i in $(seq 1 30); do
  fc=$(psqlq "select generated_at_utc||' target '||target_start_utc||' rows '||n_rows||' '||status from citibike_jc_full.forecast_runs where generated_at_utc > '$start' order by generated_at_utc desc limit 1")
  [ -n "$fc" ] && break; sleep 60
done
note "forecast f3 pertama di bda: ${fc:-TIDAK ADA dalam 30 menit}"; [ -n "$fc" ] || vfail=1
note "container: $(docker ps --format '{{.Names}}={{.Status}}' | grep citibike | tr '\n' ' ')"
[ "$vfail" = 0 ] || fail 8 "verification incomplete (see above and $LOG)"
mark verified; note "**SELESAI: semua verifikasi lolos.**"
say "== done"

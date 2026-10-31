#!/usr/bin/env bash
# Developer helper: start `make <target> [VARS]` on annarbor detached (nohup), independent of the SSH session.
#   scripts/remote_bg.sh start pilot            -> logs/bg_pilot.log on annarbor
#   scripts/remote_bg.sh wait  pilot            -> blocks until the run_logged exit line appears, prints tail
#   scripts/remote_bg.sh tail  pilot
set -euo pipefail
HOST="${ANNARBOR_HOST:-annarbor.ai-vnv.net}"
SSH=(ssh -o BatchMode=yes -o IdentityFile="$HOME/.ssh/id_ed25519" -o CertificateFile=none -o ConnectTimeout=30 "$HOST")
DIR="citibike/ProyekAkhir_20230140021_20230140002"
action="${1:?start|wait|tail}"; target="${2:?make target}"; shift 2
name="bg_${target}${BG_SUFFIX:-}"
case "$action" in
  start)
    # always run the committed code: fast-forward from origin/main first (ADR-006)
    "${SSH[@]}" "cd ~/$DIR && git pull -q --ff-only </dev/null && mkdir -p logs && nohup make $target $* > logs/$name.log 2>&1 < /dev/null & echo started $name pid \$!"
    ;;
  wait)
    for _ in $(seq 1 ${WAIT_MAX_POLLS:-240}); do
      if "${SSH[@]}" "grep -q '\[run_logged\] exit_code=' ~/$DIR/logs/$name.log 2>/dev/null"; then break; fi
      sleep "${WAIT_POLL_S:-20}"
    done
    "${SSH[@]}" "tail -${TAIL_N:-40} ~/$DIR/logs/$name.log"
    ;;
  tail)
    "${SSH[@]}" "tail -${TAIL_N:-40} ~/$DIR/logs/$name.log"
    ;;
esac

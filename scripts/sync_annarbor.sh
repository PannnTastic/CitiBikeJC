#!/usr/bin/env bash
# Developer helper (run from the workstation). Plain tar over SSH -- this is NOT git, no commit/push.
# upload:   code + docs + configs only (never evidence/artifacts/data, which are produced remotely).
# download: evidence/, artifacts/, manifests/, models/*.json from annarbor into the local copy.
# A temporary tar FILE is used instead of a `tar | ssh` pipe: the pipe intermittently hung through the
# msys + cloudflared ProxyCommand on Windows (BLK-005); stdin redirection from a file is reliable.
set -euo pipefail
HOST="${ANNARBOR_HOST:-annarbor.ai-vnv.net}"
SSH=(ssh -o BatchMode=yes -o IdentityFile="$HOME/.ssh/id_ed25519" -o CertificateFile=none -o ConnectTimeout=30 "$HOST")
REMOTE_DIR="${REMOTE_DIR:-citibike/ProyekAkhir_20230140021_20230140002}"
cd "$(dirname "$0")/.."
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

case "${1:-upload}" in
  upload)
    paths=()
    for p in Makefile README.md CLAUDE.md AGENTS.md ULTRA_PLAN.txt SCOPE_JERSEY_CITY.txt START_HERE.txt \
             configs infra src scripts tests docs templates diagrams references .env.example .gitignore; do
      [ -e "$p" ] && paths+=("$p")
    done
    tar --exclude='__pycache__' --exclude='*.pyc' --exclude='infra/.env' --exclude='*.pdf' --exclude='*.png' \
        -cf "$TMP/up.tar" "${paths[@]}"
    want="$(sha256sum "$TMP/up.tar" | cut -c1-64)"
    for attempt in 1 2 3 4; do
      # stage to a temp file, verify sha256 remotely, then extract (transfer occasionally stalls: BLK-005)
      got="$(timeout 60 "${SSH[@]}" "bash -c 'mkdir -p ~/$REMOTE_DIR/evidence/runs ~/$REMOTE_DIR/artifacts ~/citibike/.upload && cat > ~/citibike/.upload/up.tar && shasum -a 256 ~/citibike/.upload/up.tar | cut -c1-64'" < "$TMP/up.tar" || true)"
      if [ "$got" = "$want" ]; then
        timeout 60 "${SSH[@]}" "bash -c 'tar -xf ~/citibike/.upload/up.tar -C ~/$REMOTE_DIR && rm -f ~/citibike/.upload/up.tar && echo extracted'"
        echo "uploaded $(wc -c < "$TMP/up.tar") bytes sha256=${want:0:12} to $HOST:~/$REMOTE_DIR (attempt $attempt)"
        exit 0
      fi
      echo "upload attempt $attempt failed/stalled (remote sha='${got:0:12}'); retrying" >&2
    done
    echo "upload failed after 4 attempts" >&2; exit 1
    ;;
  download)
    "${SSH[@]}" "cd ~/$REMOTE_DIR && tar -cf - evidence artifacts manifests models 2>/dev/null" > "$TMP/down.tar" || true
    tar -xf "$TMP/down.tar" -C . 2>/dev/null || true
    echo "downloaded $(wc -c < "$TMP/down.tar") bytes (evidence/ artifacts/ manifests/ models/) from $HOST"
    ;;
  *) echo "usage: $0 upload|download" >&2; exit 2 ;;
esac

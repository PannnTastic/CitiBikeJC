#!/usr/bin/env bash
# Runs ON the runtime host (annarbor). Git is the code/evidence transport (ADR-006):
#   scripts/server_git.sh pull                -> fast-forward code from origin/main
#   scripts/server_git.sh publish "<message>" -> commit evidence/manifests/artifacts/models/reports and push
# Uses the repo-scoped deploy key (Host github-citibike) and repo-local identity only.
# Never stages secrets or raw data: infra/.env, data/raw, data/staging, logs are .gitignored; a scan aborts otherwise.
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:?pull|publish}" in
  pull)
    git pull -q --ff-only </dev/null
    git log --oneline -1
    ;;
  publish)
    msg="${2:-evidence update from annarbor}"
    git add evidence manifests artifacts models reports 2>/dev/null || true
    if git diff --cached --quiet; then echo "nothing to publish"; exit 0; fi
    if git diff --cached -U0 | grep -E -q '(PASSWORD|password)=[0-9a-f]{16,}|BEGIN (OPENSSH|RSA) PRIVATE KEY|gh[opsu]_[A-Za-z0-9]{20,}'; then
      echo "ABORT: possible secret in staged changes" >&2; git reset -q; exit 3
    fi
    git commit -q -m "$msg

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
    git pull -q --rebase </dev/null
    git push -q origin main </dev/null
    git log --oneline -1
    ;;
esac

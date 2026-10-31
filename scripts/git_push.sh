#!/usr/bin/env bash
# Workstation helper: commit all non-ignored changes with the given message, rebase on origin, push.
# Git for Windows needs its own sh on PATH for the gh credential helper in this shell.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="/d/KULIAH/SMT2/Git/bin:$PATH"
git add -A
if ! git diff --cached --quiet; then
  git commit -q -m "${1:?commit message}"
fi
git pull -q --rebase
git push -q origin main
git log --oneline -1

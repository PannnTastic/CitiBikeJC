#!/usr/bin/env bash
# Download every asset of a GitHub release of the private repo into OUT_DIR, then verify SHA256SUMS.
# The token is read from $GH_TOKEN (never printed, never written to disk or git config).
# Usage: GH_TOKEN=... bash scripts/migrate/download_release.sh TAG OUT_DIR
set -euo pipefail
TAG="${1:?release tag}"; OUT="${2:?out dir}"; REPO="${REPO:-PannnTastic/CitiBikeJC}"
: "${GH_TOKEN:?export GH_TOKEN first (read -rs GH_TOKEN; export GH_TOKEN)}"
mkdir -p "$OUT"
api() { curl -fsSL -H "Authorization: Bearer $GH_TOKEN" -H "X-GitHub-Api-Version: 2022-11-28" "$@"; }
api -H "Accept: application/vnd.github+json" "https://api.github.com/repos/$REPO/releases/tags/$TAG" \
  | python3 -c 'import sys,json; [print(a["id"], a["size"], a["name"]) for a in json.load(sys.stdin)["assets"]]' \
  > "$OUT/.assets"
echo "assets: $(wc -l < "$OUT/.assets")"
while read -r id size name; do
  if [ -f "$OUT/$name" ] && [ "$(stat -c%s "$OUT/$name")" = "$size" ]; then echo "have $name"; continue; fi
  echo "get  $name ($((size/1048576)) MiB)"
  api -H "Accept: application/octet-stream" --retry 5 --retry-delay 10 -o "$OUT/$name" \
    "https://api.github.com/repos/$REPO/releases/assets/$id"
done < "$OUT/.assets"
( cd "$OUT" && sha256sum -c SHA256SUMS )
du -sh "$OUT"

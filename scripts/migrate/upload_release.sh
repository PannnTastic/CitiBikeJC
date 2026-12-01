#!/usr/bin/env bash
# Upload every file of an export bundle as assets of a GitHub release (private repo), creating the release if needed.
# Token from $GH_TOKEN only (fine-grained, this repo, Contents: read+write, short expiry). Never printed or stored.
# Streams each file with -T (curl --data-binary @file buffers it in RAM and fails at ~2 GB).
# Skips assets that already exist with the same size, so it can be re-run after an interruption.
# Usage: GH_TOKEN=... bash scripts/migrate/upload_release.sh TAG BUNDLE_DIR
set -euo pipefail
TAG="${1:?release tag}"; B="${2:?bundle dir}"; REPO="${REPO:-PannnTastic/CitiBikeJC}"
: "${GH_TOKEN:?set GH_TOKEN}"
H=(-H "Authorization: Bearer $GH_TOKEN" -H "X-GitHub-Api-Version: 2022-11-28" -H "Accept: application/vnd.github+json")
rel=$(curl -sS "${H[@]}" "https://api.github.com/repos/$REPO/releases/tags/$TAG")
id=$(printf '%s' "$rel" | python3 -c 'import sys,json; print(json.load(sys.stdin).get("id",""))')
if [ -z "$id" ]; then
  rel=$(curl -fsS "${H[@]}" -X POST "https://api.github.com/repos/$REPO/releases" \
        -d "{\"tag_name\":\"$TAG\",\"name\":\"$TAG\",\"prerelease\":true,\"body\":\"Data bundle annarbor -> bda (HDFS jc_full + pg_dump). See docs/migration/BDA_CODEX.md and MANIFEST.txt.\"}")
  id=$(printf '%s' "$rel" | python3 -c 'import sys,json; print(json.load(sys.stdin)["id"])')
  echo "created release $TAG id=$id"
fi
have=$(printf '%s' "$rel" | python3 -c 'import sys,json; [print(a["name"], a["size"]) for a in json.load(sys.stdin).get("assets",[])]')
for f in "$B"/*; do
  n=$(basename "$f"); s=$(stat -f%z "$f" 2>/dev/null || stat -c%s "$f")
  if printf '%s\n' "$have" | grep -qx "$n $s"; then echo "have $n"; continue; fi
  echo "put  $n ($((s/1048576)) MiB) $(date -u +%T)"
  curl -fsS "${H[@]}" -H "Content-Type: application/octet-stream" --retry 3 -X POST -T "$f" -o /dev/null \
    "https://uploads.github.com/repos/$REPO/releases/$id/assets?name=$n"
done
echo "done $(date -u +%T)"

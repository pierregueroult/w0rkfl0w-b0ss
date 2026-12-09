#!/usr/bin/env bash
# Compare the vendored storage with packages/world-postgres/src at an upstream ref.
# Usage: scripts/upstream-diff.sh <path to a vercel/workflow clone> <ref>
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <workflow-clone> <ref>" >&2
  exit 2
fi

clone="$1"
ref="$2"
root="$(cd "$(dirname "$0")/.." && pwd)"
vendor="$root/src/vendor/world-postgres"
extract="$(mktemp -d)"
trap 'rm -rf "$extract"' EXIT

git -C "$clone" archive "$ref" packages/world-postgres/src | tar -x -C "$extract"
upstream="$extract/packages/world-postgres/src"

status=0
while IFS= read -r file; do
  rel="${file#"$vendor"/}"
  if [ ! -e "$upstream/$rel" ]; then
    echo "only in vendor: $rel"
    status=1
    continue
  fi
  diff -u "$upstream/$rel" "$file" --label "upstream/$rel" --label "vendor/$rel" || status=1
done < <(find "$vendor" -type f ! -name LICENSE | sort)

exit "$status"

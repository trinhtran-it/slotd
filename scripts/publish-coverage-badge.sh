#!/usr/bin/env bash
# Publishes a shields.io endpoint badge for coverage (percent in $1) to the
# orphan branch "badges", as coverage.json. Run by CI on pushes to main; the
# README badge reads it through img.shields.io/endpoint. The branch is
# force-pushed with a single commit, so it never accumulates history.
set -euo pipefail
pct=${1:?usage: publish-coverage-badge.sh <percent>}
: "${GITHUB_TOKEN:?}" "${GITHUB_REPOSITORY:?}"

color=$(awk -v p="$pct" 'BEGIN { print (p >= 80 ? "brightgreen" : p >= 70 ? "green" : p >= 60 ? "yellow" : "red") }')
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
cd "$dir"
git init -q
git checkout -q --orphan badges
printf '{"schemaVersion":1,"label":"coverage","message":"%s%%","color":"%s"}\n' "$pct" "$color" >coverage.json
git add coverage.json
git -c user.name='github-actions[bot]' -c user.email='41898282+github-actions[bot]@users.noreply.github.com' \
	commit -q -m "coverage: ${pct}%"
git push -q -f "https://x-access-token:${GITHUB_TOKEN}@github.com/${GITHUB_REPOSITORY}.git" badges
echo "published coverage badge: ${pct}%"

#!/usr/bin/env bash
set -euo pipefail
BASE="${BASE_URL:-http://localhost:8089}"

echo "== health =="
curl -s "$BASE/health"
echo
echo "== club 1234 dairy planogram fixtures =="
curl -s "$BASE/api/clubs/1234/planograms/PG-DAIRY-01/fixtures" | head -c 600
echo
echo "== item 10001 placement at club 1234 =="
curl -s "$BASE/api/clubs/1234/items/10001/placement" | head -c 400
echo

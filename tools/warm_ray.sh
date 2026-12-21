#!/bin/sh
# Connect the compute service to a cold Ray cluster before the tests: it connects on the first pass, not at start.
# A pass "out" of a visitor who is not inside ends `rejected` through the same Ray task as any other, which is enough.
set -eu
base="${DPC_URL:-http://localhost:8000}"
token="${API_TOKEN:-dev-token}"
id="warm-$(date +%s)-$$"
curl -sf -X POST "$base/v1/entries" -H "Authorization: Bearer $token" -H 'content-type: application/json' \
  -d "{\"entry_id\":\"$id\",\"member_id\":\"u-visitor1\",\"club_id\":\"club-center\",\"direction\":\"out\",\"event_time\":\"$(date -u +%Y-%m-%dT%H:%M:%S.000Z)\"}" >/dev/null
n=0
while [ "$n" -lt 600 ]; do
  state=$(curl -sf "$base/v1/entries/$id" -H "Authorization: Bearer $token" | sed -n 's/.*"state":"\([a-z]*\)".*/\1/p')
  case "$state" in done | rejected | failed) echo "ray warm-up: $state after ${n}s"; exit 0 ;; esac
  n=$((n + 2)); sleep 2
done
echo "ray warm-up: no final state in 600 s" >&2
exit 1

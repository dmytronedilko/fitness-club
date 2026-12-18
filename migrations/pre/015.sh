#!/bin/sh
# Backfill before the CONTRACT step 015 (Web lab 6): enrollment.seats = 1 for the rows written without it.
# Batches of BATCH rows, every batch is its own short transaction (no long lock, the previous version keeps
# writing meanwhile); FOR UPDATE SKIP LOCKED skips rows somebody is changing, the next round takes them.
# Run by migrate.sh before 015; can be run alone: BATCH=1000 DATABASE_URL=... sh migrations/pre/015.sh
set -eu
URL="${DATABASE_URL:?set DATABASE_URL}"
BATCH="${BATCH:-1000}"
total=0
while :; do
  done_now="$(psql "$URL" -X -At -v ON_ERROR_STOP=1 -c "
    WITH batch AS (SELECT id FROM enrollment WHERE seats IS NULL LIMIT $BATCH FOR UPDATE SKIP LOCKED)
    UPDATE enrollment e SET seats = 1 FROM batch WHERE e.id = batch.id RETURNING 1" | grep -c 1 || true)"
  [ "$done_now" -gt 0 ] || break
  total=$((total + done_now))
done
left="$(psql "$URL" -X -At -c "SELECT count(*) FROM enrollment WHERE seats IS NULL")"
echo "backfill: $total rows set, $left rows still NULL"

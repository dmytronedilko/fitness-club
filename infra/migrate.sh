#!/bin/sh
set -eu
psql -v ON_ERROR_STOP=1 <<'SQL'
CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY);
SQL
for migration in /migrations/*.sql; do
  name=$(basename "$migration")
  {
    echo 'BEGIN; SELECT pg_advisory_xact_lock(62026);'
    echo "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE name='$name') AS applied \gset"
    echo '\if :applied'
    echo '\else'
    cat "$migration"
    echo "INSERT INTO schema_migrations VALUES ('$name');"
    echo '\endif'
    echo 'COMMIT;'
  } | psql -v ON_ERROR_STOP=1
done

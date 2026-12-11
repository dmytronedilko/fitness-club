#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
for model in task actor; do
  RAY_ENTRY_MODEL="$model" docker compose up -d --no-deps --force-recreate ray-driver
  for seconds in $(seq 1 30); do
    if docker compose exec -T ray-driver python -c 'import socket; socket.create_connection(("127.0.0.1",8090),1).close()' >/dev/null 2>&1; then break; fi
    sleep 1
  done
  echo "Ray model $model"
  node scripts/overload.mjs
done
RAY_ENTRY_MODEL=task docker compose up -d --no-deps --force-recreate ray-driver
for receiver in 0 350; do
  RECEIVER_DELAY_MS="$receiver" docker compose up -d --no-deps --force-recreate api
  for seconds in $(seq 1 30); do
    if curl -fsS http://localhost:8084/ready >/dev/null 2>&1; then break; fi
    sleep 1
  done
  echo "Ray receiver delay $receiver ms"
  node scripts/overload.mjs
done
RECEIVER_DELAY_MS=0 docker compose up -d --no-deps --force-recreate api

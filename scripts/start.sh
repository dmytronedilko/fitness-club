#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
mkdir -p runtime/faults
# Both node and Ray use their image's unprivileged account to claim a one-shot flag.
chmod 0777 runtime/faults
exec docker compose up -d --build "$@"

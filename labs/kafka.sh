#!/usr/bin/env bash
set -euo pipefail

tool="$1"
shift

exec docker compose exec -T kafka "/opt/kafka/bin/${tool}.sh" \
  --bootstrap-server kafka:9092 "$@"

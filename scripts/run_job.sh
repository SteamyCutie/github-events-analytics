#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose run --rm -e RUN_UID="$(id -u)" -e RUN_GID="$(id -g)" spark spark-submit \
  --master 'local[2]' pipeline.py "$@"

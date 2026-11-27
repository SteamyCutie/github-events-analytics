#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose run --rm --user "$(id -u):$(id -g)" spark spark-submit \
  --master 'local[2]' pipeline.py "$@"

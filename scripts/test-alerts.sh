#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
docker run --rm --entrypoint /bin/promtool -v "$PWD/monitoring:/rules:ro" \
  -w /rules prom/prometheus:v3.5.0 test rules alerts.test.yml

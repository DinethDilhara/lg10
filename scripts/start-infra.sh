#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in
  --simulation)
    docker compose -f compose.simulation.yaml config --quiet
    docker compose -f compose.simulation.yaml up -d --wait --wait-timeout 240 log-indexer fluent-bit-health
    ;;
  "")
    docker compose config --quiet
    if [[ ! -s models/detector/model.joblib || ! -s models/detector/metadata.json ]]; then
      bash scripts/train-detector.sh
    fi
    docker compose up -d --wait --wait-timeout 240 api anomaly-detection investigation
    ;;
  *)
    echo 'Usage: bash scripts/start-infra.sh [--simulation]' >&2
    exit 2
    ;;
esac

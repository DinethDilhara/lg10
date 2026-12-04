#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ! -s models/detector/model.joblib || ! -s models/detector/metadata.json ]]; then
  bash scripts/train-detector.sh
fi
docker compose up -d --wait --wait-timeout 180 anomaly-detection

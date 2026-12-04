#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose build anomaly-detection
docker compose run --rm --no-deps detector-train generate-normal --output /datasets/raw/training/normal-v1.jsonl
docker compose run --rm --no-deps detector-train train --dataset /datasets/raw/training/normal-v1.jsonl --output /models/detector

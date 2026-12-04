#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
compose=(docker compose -f compose.simulation.yaml --profile replay)
case "${1:-}" in
  start|live)
    if ! bash scripts/check-infra.sh --simulation >/dev/null; then
      echo 'Start the simulation with pnpm simulation:up before replaying logs.' >&2
      exit 1
    fi
    mkdir -p datasets/labels
    if [[ "$1" == live ]]; then
      export BGL_REPLAY_LOOP=true BGL_REPLAY_LABELS=bgl-live.jsonl
    fi
    "${compose[@]}" up -d --no-deps --force-recreate log-replay
    ;;
  stop) "${compose[@]}" stop log-replay ;;
  *) echo 'Usage: bash scripts/replay.sh start|live|stop' >&2; exit 2 ;;
esac

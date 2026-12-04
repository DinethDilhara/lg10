#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

check() {
  local service=$1 expected=$2 id status
  shift 2
  id=$("$@" ps -aq "$service")
  if [[ -z "$id" ]]; then
    printf '%s: missing\n' "$service" >&2
    return 1
  fi
  status=$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}:{{.State.ExitCode}}{{end}}' "$id")
  printf '%s: %s\n' "$service" "$status"
  [[ "$status" = "$expected" ]]
}

simulation() {
  local command=(docker compose -f compose.simulation.yaml)
  local result=0
  for service in kafka opensearch fluent-bit-health; do check "$service" healthy "${command[@]}" || result=1; done
  for service in simulation-kafka-init opensearch-init; do check "$service" exited:0 "${command[@]}" || result=1; done
  for service in log-indexer fluent-bit; do check "$service" running:0 "${command[@]}" || result=1; done
  return "$result"
}

framework() {
  local result=0
  for service in kafka postgres connector anomaly-detection investigation api; do check "$service" healthy docker compose || result=1; done
  for service in kafka-init postgres-migrate; do check "$service" exited:0 docker compose || result=1; done
  # The source can be offline while the framework is ready to accept configuration.
  docker compose exec -T api python -c 'import urllib.request; r=urllib.request.Request("http://localhost:8000/health"); print(urllib.request.urlopen(r, timeout=8).read().decode())' || result=1
  return "$result"
}

case "${1:-}" in
  --simulation) simulation ;;
  --all)
    result=0
    simulation || result=1
    framework || result=1
    if curl -fsS --max-time 10 http://127.0.0.1:3000/ -o /dev/null; then
      echo 'dashboard: reachable'
    else
      echo 'dashboard: unavailable' >&2
      result=1
    fi
    exit "$result"
    ;;
  "") framework ;;
  *) echo 'Usage: bash scripts/check-infra.sh [--simulation|--all]' >&2; exit 2 ;;
esac

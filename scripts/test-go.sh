#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export GOCACHE="${GOCACHE:-/tmp/lgten-go-cache}"
export GOMODCACHE="${GOMODCACHE:-/tmp/lgten-go-mod}"
for service_dir in packages/contracts services/simulation/log-replay services/simulation/log-indexer services/connector; do
  if [ -f "$service_dir/go.mod" ]; then
    (cd "$service_dir" && go test ./... && go vet ./...)
  fi
done

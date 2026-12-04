#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
pnpm simulation:up
pnpm framework:up

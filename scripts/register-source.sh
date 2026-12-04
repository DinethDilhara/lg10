#!/usr/bin/env bash
# Explicit local configuration bootstrap until the API owns this operation in Step 5.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose run --rm -T --no-deps --entrypoint sh postgres-migrate -ec \
  'psql -v ON_ERROR_STOP=1 -v source_id="$SOURCE_ID" -v endpoint="$SOURCE_OPENSEARCH_URL" -v index_pattern="$SOURCE_INDEX"' \
  < infrastructure/postgres/register-source.sql

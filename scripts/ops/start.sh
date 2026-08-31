#!/usr/bin/env bash
# Validates configuration, refreshes the owner-only credential volume, and
# recreates the Node so key additions and retirements always take effect.
set -Eeuo pipefail

repo_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_dir"

./scripts/ops/preflight.sh
docker compose run --rm --no-deps blackbear-credential-init
docker compose up -d clickhouse
docker compose up -d --build --force-recreate blackbear-node blackbear-web

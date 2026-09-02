#!/bin/sh
set -eu

repo_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)

"$repo_dir/scripts/check-dev-requirements.sh"

if [ ! -d "$repo_dir/web/node_modules" ]; then
  echo "Web dependencies are missing. Run: npm --prefix web ci" >&2
  exit 1
fi

echo "Development demo only: synthetic data, in-memory accounts."
echo "For persistent service installation, use ./scripts/ops/trial.sh (see docs/ubuntu-service.md)."

cleanup() {
  if [ -n "${api_pid:-}" ]; then
    kill "$api_pid" 2>/dev/null || true
  fi
}

trap cleanup EXIT INT TERM

(
  cd "$repo_dir"
  BLACKBEAR_DEMO=true cargo run -p blackbear-node
) &
api_pid=$!

cd "$repo_dir/web"
npm run dev

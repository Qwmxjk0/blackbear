#!/bin/sh
set -eu

repo_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)

if [ ! -d "$repo_dir/web/node_modules" ]; then
  echo "Web dependencies are missing. Run: npm --prefix web install" >&2
  exit 1
fi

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

#!/usr/bin/env bash
# Runs mocked evidence-lifecycle regressions against the production web build.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
temporary="$(mktemp -d)"
server_pid=""
cleanup() {
  if [[ -n "$server_pid" ]]; then kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true; fi
  rm -rf -- "$temporary"
}
trap cleanup EXIT INT TERM
cd "$root/web/apps/community-console"
# Vite binds an OS-assigned port; it cannot collide with an operator's service.
node ../../node_modules/vite/bin/vite.js preview --host 127.0.0.1 --port 0 > "$temporary/server.log" 2>&1 &
server_pid=$!
base_url=""
for _attempt in {1..50}; do
  base_url="$(sed -nE 's/.*(http:\/\/127\.0\.0\.1:[0-9]+\/).*/\1/p' "$temporary/server.log" | head -n 1)"
  [[ -n "$base_url" ]] && break
  kill -0 "$server_pid" 2>/dev/null || { cat "$temporary/server.log" >&2; exit 1; }
  sleep 0.1
done
[[ -n "$base_url" ]] || { echo "Production web preview did not start" >&2; exit 1; }
BLACKBEAR_E2E_BASE_URL="$base_url" npm run test:e2e -- evidence-lifecycle.spec.ts

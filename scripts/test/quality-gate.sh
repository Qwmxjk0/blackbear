#!/usr/bin/env bash
set -euo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repository_root}"

echo "[1/9] Checking release version metadata"
./scripts/release/version-preflight.sh

echo "[2/9] Checking Rust formatting"
cargo fmt --all --check

echo "[3/9] Running Rust lints"
cargo clippy --workspace --all-targets -- -D warnings

echo "[4/9] Running the Rust workspace test suite"
cargo test --workspace

echo "[5/9] Checking the web TypeScript project"
npm --prefix web run typecheck

echo "[6/9] Building the web console"
npm --prefix web run build
bash ./scripts/test/web-evidence.sh

echo "[7/9] Checking shell-script syntax"
while IFS= read -r -d '' script; do
  bash -n "${script}"
done < <(find scripts -type f -name '*.sh' -print0)
bash ./scripts/test/upgrade-contract.sh
bash ./scripts/test/promotion-contract.sh
bash ./scripts/test/access-info.sh
bash ./scripts/test/file-mode.sh

echo "[8/9] Checking extracted release-pack parity"
./scripts/test/release-pack-structure.sh

echo "[9/9] Checking the patch for whitespace errors"
git diff --check

echo "Blackbear local quality gate passed."

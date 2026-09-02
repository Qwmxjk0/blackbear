#!/bin/sh
set -eu

failed=0

report_error() {
  echo "ERROR: $*" >&2
  failed=1
}

check_rust_tool() {
  tool=$1
  if ! command -v "$tool" >/dev/null 2>&1; then
    report_error "$tool is missing. Install Rust with https://rustup.rs, then run: . \"\$HOME/.cargo/env\""
  elif ! version=$("$tool" --version 2>/dev/null); then
    report_error "$tool cannot run. Check your Rust installation with: rustup show"
  elif ! echo "$version" | awk '{ split($2, v, "."); exit !(v[1] > 1 || (v[1] == 1 && v[2] >= 85)) }'; then
    report_error "$version is too old. Rust/Cargo 1.85+ is required. Run: rustup update stable"
  fi
}

check_rust_tool rustc
check_rust_tool cargo

if ! command -v node >/dev/null 2>&1; then
  report_error "Node.js is missing. Install Node.js 24+; with nvm, run: nvm install 24 && nvm use 24"
elif ! node -e 'process.exit(Number(process.versions.node.split(".")[0]) >= 24 ? 0 : 1)' >/dev/null 2>&1; then
  report_error "Node.js 24+ is required (found: $(node --version 2>/dev/null || echo unusable)). With nvm, run: nvm install 24 && nvm use 24"
fi

if ! command -v npm >/dev/null 2>&1 || ! npm --version >/dev/null 2>&1; then
  report_error "npm is missing or cannot run. Install Node.js 24+ with npm included."
fi

if [ "$failed" -ne 0 ]; then
  echo "Development requirements are not met. See docs/ubuntu-development.md. No services were started." >&2
  exit 1
fi

echo "Development requirements met: Rust/Cargo 1.85+, Node.js 24+, and npm."

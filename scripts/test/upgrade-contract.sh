#!/usr/bin/env bash
# No Docker daemon or real deployment is touched: unsupported transitions must
# fail before the stub preflight; allowed transitions stop at that stub.
set -Eeuo pipefail
umask 077

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
temporary_root="$(mktemp -d)"
trap 'rm -rf -- "$temporary_root"' EXIT
mkdir -p "$temporary_root/scripts/ops" "$temporary_root/bin"
cp "$repository_root/scripts/ops/upgrade.sh" "$temporary_root/scripts/ops/"
printf '#!/usr/bin/env bash\ntouch preflight-reached\nexit 77\n' > "$temporary_root/scripts/ops/preflight.sh"
printf '#!/usr/bin/env bash\ntouch docker-reached\nexit 99\n' > "$temporary_root/bin/docker"
chmod +x "$temporary_root/scripts/ops/preflight.sh" "$temporary_root/bin/docker"
export PATH="$temporary_root/bin:$PATH"
# Keep machine-local overrides from changing the fixture contract.
unset BLACKBEAR_NODE_IMAGE BLACKBEAR_WEB_IMAGE BLACKBEAR_UPGRADE_NODE_IMAGE
unset BLACKBEAR_UPGRADE_WEB_IMAGE BLACKBEAR_UPGRADE_IMAGE_VERSION
unset BLACKBEAR_VERSION

check_transition() {
  local source="$1" target="$2" expected_status="$3" expected_message="$4"
  shift 4
  printf 'BLACKBEAR_VERSION=%s\n' "$source" > "$temporary_root/.env"
  cp "$temporary_root/.env" "$temporary_root/env-before"
  rm -f "$temporary_root/preflight-reached" "$temporary_root/docker-reached"
  local status=0
  bash "$temporary_root/scripts/ops/upgrade.sh" "$target" "$temporary_root/backups" "$@" \
    > "$temporary_root/output" 2>&1 || status=$?
  [[ "$status" == "$expected_status" ]] || {
    echo "Unexpected upgrade status for $source -> $target: $status" >&2
    exit 1
  }
  if [[ -n "$expected_message" ]]; then
    grep -Fq "$expected_message" "$temporary_root/output"
  fi
  cmp "$temporary_root/.env" "$temporary_root/env-before"
  [[ ! -e "$temporary_root/docker-reached" && ! -e "$temporary_root/backups" ]]
  if [[ "$expected_status" == 77 ]]; then
    [[ -f "$temporary_root/preflight-reached" ]]
  else
    [[ ! -e "$temporary_root/preflight-reached" ]]
  fi
}

check_transition 0.1.0 0.2.0 1 'fresh-install baseline'
check_transition 0.1.9 0.3.0 1 'fresh-install baseline'
check_transition 0.0.0 0.2.0 1 'fresh-install baseline'
check_transition 0.1.0 0.1.0 1 'fresh-install baseline'
check_transition 0.1.0 0.2.0 64 'Usage:' --allow-telemetry-reset-from=0.1.0
check_transition 0.2.0 0.2.0 0 'Already configured'
check_transition 0.2.1 0.2.0 1 'Refusing backward upgrade'
check_transition 0.2.0 0.2.1-rc.1 64 'Usage:'
check_transition 0.2.0-rc.1 0.2.0 1 'stable numeric SemVer'
check_transition 0.2.0 0.2.1 64 'Usage:' --unknown
check_transition 0.2.0 0.2.1 77 ''
check_transition 0.2.9 0.3.0 77 ''
check_transition 1.0.0 1.0.1 77 ''
BLACKBEAR_VERSION=0.1.0 check_transition 0.2.0 0.2.1 1 'differs from .env'
BLACKBEAR_VERSION=0.3.0 check_transition 0.2.0 0.2.1 1 'differs from .env'
BLACKBEAR_VERSION=rc-candidate check_transition 0.2.0 0.2.1 1 'differs from .env'
BLACKBEAR_VERSION=0.2.0 check_transition 0.2.0 0.2.1 77 ''
echo 'Upgrade baseline contract passed (17 cases; no Docker or data changes).'

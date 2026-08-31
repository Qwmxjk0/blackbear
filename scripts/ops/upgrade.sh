#!/usr/bin/env bash
# Backup-first release-pack upgrade. The target version is persisted only after
# the new Node and Web pass smoke and doctor checks.
set -Eeuo pipefail
umask 077

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repository_root"

target_version="${1:-}"
backup_root="${2:-}"
stable_semver='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
[[ $# == 2 && "$target_version" =~ $stable_semver ]] || {
  echo "Usage: $0 <stable-target-semver-without-v> /absolute/backup/directory" >&2
  exit 64
}
[[ "$backup_root" = /* ]] || { echo "Upgrade backup directory must be absolute." >&2; exit 64; }
[[ -f .env && ! -L .env ]] || { echo "A regular release-pack .env file is required." >&2; exit 1; }

current_version="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_VERSION[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
[[ -n "$current_version" ]] || { echo "BLACKBEAR_VERSION is missing from .env." >&2; exit 1; }
[[ -z "${BLACKBEAR_VERSION:-}" || "$BLACKBEAR_VERSION" == "$current_version" ]] || {
  echo "Exported BLACKBEAR_VERSION differs from .env; unset the override before upgrading so backup and Compose use the recorded source version." >&2
  exit 1
}
[[ "$current_version" =~ $stable_semver ]] || {
  echo "Current BLACKBEAR_VERSION must be stable numeric SemVer before using the upgrade command." >&2
  exit 1
}
IFS=. read -r current_major current_minor current_patch <<< "$current_version"
IFS=. read -r target_major target_minor target_patch <<< "$target_version"
if (( current_major == 0 && current_minor < 2 )); then
  echo "Unsupported source version $current_version: v0.2.0 is the fresh-install baseline. Keep existing data separate; no legacy telemetry reset or migration is provided." >&2
  exit 1
fi
[[ "$current_version" != "$target_version" ]] || { echo "Already configured for Blackbear $target_version." >&2; exit 0; }
if (( target_major < current_major \
  || (target_major == current_major && target_minor < current_minor) \
  || (target_major == current_major && target_minor == current_minor && target_patch < current_patch) )); then
  echo "Refusing backward upgrade from Blackbear $current_version to $target_version." >&2
  exit 1
fi
runtime_version="${BLACKBEAR_UPGRADE_IMAGE_VERSION:-$target_version}"
[[ "$runtime_version" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ ]] || {
  echo "BLACKBEAR_UPGRADE_IMAGE_VERSION is not a safe container tag." >&2
  exit 1
}
current_node_repository="${BLACKBEAR_NODE_IMAGE:-}"
current_web_repository="${BLACKBEAR_WEB_IMAGE:-}"
if [[ -z "$current_node_repository" ]]; then
  current_node_repository="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_NODE_IMAGE[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
if [[ -z "$current_web_repository" ]]; then
  current_web_repository="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_WEB_IMAGE[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
current_node_repository="${current_node_repository:-ghcr.io/qwmxjk0/blackbear-node}"
current_web_repository="${current_web_repository:-ghcr.io/qwmxjk0/blackbear-web}"
target_node_repository="${BLACKBEAR_UPGRADE_NODE_IMAGE:-$current_node_repository}"
target_web_repository="${BLACKBEAR_UPGRADE_WEB_IMAGE:-$current_web_repository}"
[[ "$target_node_repository" =~ ^[A-Za-z0-9._/-]+$ && "$target_web_repository" =~ ^[A-Za-z0-9._/-]+$ ]] || {
  echo "Upgrade image repositories contain unsafe characters." >&2
  exit 1
}

upgrade_succeeded=false
target_started=false
maintenance_started=false
upgrade_failure_notice() {
  if [[ "$upgrade_succeeded" != true ]]; then
    rm -f .env.upgrade-next
    if [[ "$target_started" == true ]]; then
      BLACKBEAR_NODE_IMAGE="$target_node_repository" BLACKBEAR_WEB_IMAGE="$target_web_repository" \
        BLACKBEAR_VERSION="$runtime_version" docker compose stop blackbear-web blackbear-node clickhouse >/dev/null 2>&1 || true
      echo "Upgrade did not complete. Target services were stopped and .env remains pinned to $current_version. Restore the pre-upgrade backup before starting either version." >&2
    elif [[ "$maintenance_started" == true ]]; then
      echo "Upgrade did not start target services. The deployment remains pinned to $current_version and is intentionally stopped; inspect the pre-upgrade backup before recovery." >&2
    fi
  fi
}
trap upgrade_failure_notice EXIT

./scripts/ops/preflight.sh
echo "Creating mandatory pre-upgrade backup for Blackbear $current_version."
maintenance_started=true
./scripts/ops/backup.sh --leave-stopped "$backup_root"

if [[ "${BLACKBEAR_UPGRADE_SKIP_PULL:-false}" != true ]]; then
  BLACKBEAR_NODE_IMAGE="$target_node_repository" BLACKBEAR_WEB_IMAGE="$target_web_repository" \
    BLACKBEAR_VERSION="$runtime_version" docker compose pull blackbear-node blackbear-web
fi
target_started=true
BLACKBEAR_NODE_IMAGE="$target_node_repository" BLACKBEAR_WEB_IMAGE="$target_web_repository" \
  BLACKBEAR_VERSION="$runtime_version" ./scripts/ops/start.sh
BLACKBEAR_NODE_IMAGE="$target_node_repository" BLACKBEAR_WEB_IMAGE="$target_web_repository" \
  BLACKBEAR_VERSION="$runtime_version" docker compose up -d --wait --wait-timeout 180 \
  clickhouse blackbear-node blackbear-web
BLACKBEAR_NODE_IMAGE="$target_node_repository" BLACKBEAR_WEB_IMAGE="$target_web_repository" \
  BLACKBEAR_VERSION="$runtime_version" ./scripts/ops/smoke-test.sh
BLACKBEAR_NODE_IMAGE="$target_node_repository" BLACKBEAR_WEB_IMAGE="$target_web_repository" \
  BLACKBEAR_VERSION="$runtime_version" ./scripts/ops/doctor.sh

awk -v target="$target_version" -v node="$target_node_repository" -v web="$target_web_repository" '
  BEGIN { replaced=0; node_replaced=0; web_replaced=0 }
  /^BLACKBEAR_VERSION=/ { print "BLACKBEAR_VERSION=" target; replaced=1; next }
  /^BLACKBEAR_NODE_IMAGE=/ { print "BLACKBEAR_NODE_IMAGE=" node; node_replaced=1; next }
  /^BLACKBEAR_WEB_IMAGE=/ { print "BLACKBEAR_WEB_IMAGE=" web; web_replaced=1; next }
  { print }
  END {
    if (!node_replaced) print "BLACKBEAR_NODE_IMAGE=" node
    if (!web_replaced) print "BLACKBEAR_WEB_IMAGE=" web
    if (!replaced) exit 2
  }
' .env > .env.upgrade-next
chmod 0600 .env.upgrade-next
mv .env.upgrade-next .env
chmod 0600 .env

upgrade_succeeded=true
echo "Upgrade completed: Blackbear $current_version -> $target_version."

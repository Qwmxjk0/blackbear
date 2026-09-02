#!/usr/bin/env bash
# Safe, idempotent local bootstrap for a fresh source checkout or release pack.
# It creates only missing Blackbear-local secrets and never changes a monitored DB.
set -Eeuo pipefail
umask 077

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repository_root"

for required_tool in docker openssl curl; do
  command -v "$required_tool" >/dev/null || {
    echo "Missing requirement: $required_tool. See docs/ubuntu-service.md before installing." >&2
    exit 1
  }
done
docker compose version >/dev/null || {
  echo "Docker Compose plugin is required. See docs/ubuntu-service.md." >&2
  exit 1
}

# This directory contains public CA material, not private keys. Creating it
# here prevents Docker from creating a root-owned bind-mount source on first use.
if [[ ! -e secrets/ca-certificates ]]; then
  install -d -m 0755 secrets/ca-certificates
fi

project_name="${COMPOSE_PROJECT_NAME:-blackbear}"
volume_exists() {
  [[ -n "$(docker volume ls \
    --filter "label=com.docker.compose.project=$project_name" \
    --filter "label=com.docker.compose.volume=$1" --quiet | head -n 1)" ]]
}

if [[ ! -f .env ]]; then
  if volume_exists blackbear_clickhouse; then
    echo "Refusing to generate a new ClickHouse password for an existing data volume. Restore the original .env." >&2
    exit 1
  fi
  [[ -f .env.example ]] || { echo "Missing .env.example" >&2; exit 1; }
  clickhouse_password="$(openssl rand -hex 32)"
  [[ "$clickhouse_password" =~ ^[0-9a-f]{64}$ ]] || { echo "Secret generation failed" >&2; exit 1; }
  awk -v password="$clickhouse_password" '
    /^BLACKBEAR_CLICKHOUSE_PASSWORD=/ { print "BLACKBEAR_CLICKHOUSE_PASSWORD=" password; next }
    { print }
  ' .env.example > .env.next
  chmod 600 .env.next
  mv .env.next .env
  unset clickhouse_password
  echo "Created owner-only .env with a generated ClickHouse password."
fi

if [[ ! -f config/blackbear.toml ]]; then
  if volume_exists blackbear_control; then
    echo "Refusing to create default config for an existing control volume. Restore and review the original config." >&2
    exit 1
  fi
  [[ -f config/blackbear.example.toml ]] || {
    echo "Missing config/blackbear.example.toml" >&2
    exit 1
  }
  install -m 0600 config/blackbear.example.toml config/blackbear.toml
  echo "Created owner-only config/blackbear.toml."
fi

credential_directory="./secrets/credentials"
if [[ ! -f "$credential_directory/primary.key" ]]; then
  if volume_exists blackbear_control; then
    echo "Refusing to generate a new credential key for an existing control volume. Restore the matching keyring." >&2
    exit 1
  fi
  if [[ -e "$credential_directory" ]] && \
    [[ -n "$(find "$credential_directory" -mindepth 1 -maxdepth 1 -print -quit 2>/dev/null)" ]]; then
    echo "Credential keyring already contains files but primary.key is missing; review it manually." >&2
    exit 1
  fi
  install -d -m 0700 secrets "$credential_directory"
  openssl rand -hex 32 > "$credential_directory/.primary.key.next"
  chmod 0400 "$credential_directory/.primary.key.next"
  mv "$credential_directory/.primary.key.next" "$credential_directory/primary.key"
  echo "Created owner-only credential keyring. Back it up with the control store."
fi

./scripts/ops/start.sh
runtime_ready="false"
for _attempt in {1..60}; do
  all_services_healthy="true"
  for service_name in clickhouse blackbear-node blackbear-web; do
    container_id="$(docker compose ps -q "$service_name" 2>/dev/null || true)"
    service_state="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$container_id" 2>/dev/null || true)"
    if [[ "$service_state" != "healthy" ]]; then
      all_services_healthy="false"
    fi
  done
  if [[ "$all_services_healthy" == "true" ]] && ./scripts/ops/smoke-test.sh >/dev/null 2>&1; then
    runtime_ready="true"
    break
  fi
  sleep 1
done
if [[ "$runtime_ready" != "true" ]]; then
  ./scripts/ops/doctor.sh || true
  echo "Blackbear did not pass readiness checks after 60 attempts. See the diagnosis above." >&2
  exit 1
fi
./scripts/ops/doctor.sh

published_endpoint="$(docker compose port blackbear-web 80 | head -n 1)"
echo "Local container health checks passed."
./scripts/ops/access-info.sh "$published_endpoint"

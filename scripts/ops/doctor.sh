#!/usr/bin/env bash
# Read-only deployment diagnostics. Never prints secrets, ciphertext, SQL, or outbox payloads.
set -Eeuo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repository_root"

output_mode="human"
case "${1:-}" in
  "") ;;
  --json) output_mode="json" ;;
  *) echo "Usage: $0 [--json]" >&2; exit 64 ;;
esac

checks=()
overall_status="ok"
record_check() {
  local check_id="$1" check_status="$2" detail="$3"
  checks+=("$check_id|$check_status|$detail")
  if [[ "$check_status" == "failed" ]]; then
    overall_status="failed"
  elif [[ "$check_status" != "ok" && "$overall_status" == "ok" ]]; then
    overall_status="degraded"
  fi
}

if command -v docker >/dev/null && docker compose version >/dev/null 2>&1; then
  record_check "runtime.docker" "ok" "Docker Compose is available"
else
  record_check "runtime.docker" "failed" "Docker Compose is unavailable"
fi

if [[ "$overall_status" != "failed" ]] && ./scripts/ops/preflight.sh >/dev/null 2>&1; then
  record_check "deployment.preflight" "ok" "Configuration size/mode and keyring preflight passed"
else
  record_check "deployment.preflight" "failed" "Run scripts/ops/preflight.sh for the specific failure"
fi

services_ready="true"
for service_name in clickhouse blackbear-node blackbear-web; do
  container_id="$(docker compose ps -q "$service_name" 2>/dev/null || true)"
  if [[ -z "$container_id" ]]; then
    record_check "service.$service_name" "failed" "Container is not created"
    services_ready="false"
    continue
  fi
  service_state="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$container_id" 2>/dev/null || true)"
  if [[ "$service_state" == "healthy" ]]; then
    record_check "service.$service_name" "ok" "Container is healthy"
  else
    record_check "service.$service_name" "failed" "Container state is ${service_state:-unknown}"
    services_ready="false"
  fi
done

if [[ "$services_ready" == "true" ]] && ./scripts/ops/smoke-test.sh >/dev/null 2>&1; then
  record_check "deployment.smoke" "ok" "Proxy, API, config/keyring, ClickHouse auth, and schema passed"
else
  record_check "deployment.smoke" "failed" "Required runtime smoke checks did not pass"
fi

unexpected_ports="false"
for service_name in blackbear-node clickhouse; do
  container_id="$(docker compose ps -q "$service_name" 2>/dev/null || true)"
  port_bindings="$(docker inspect --format '{{json .HostConfig.PortBindings}}' "$container_id" 2>/dev/null || true)"
  if [[ "$port_bindings" != "{}" && "$port_bindings" != "null" ]]; then
    unexpected_ports="true"
  fi
done
if [[ "$unexpected_ports" == "true" ]]; then
  record_check "network.internal_ports" "failed" "Node or ClickHouse has an unexpected published port"
else
  record_check "network.internal_ports" "ok" "Only the Web boundary may be published"
fi

resource_limits_ok="true"
for service_name in clickhouse blackbear-node blackbear-web; do
  container_id="$(docker compose ps -q "$service_name" 2>/dev/null || true)"
  limits="$(docker inspect --format '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.PidsLimit}}' "$container_id" 2>/dev/null || true)"
  read -r cpu_limit memory_limit pids_limit <<< "$limits"
  if [[ ! "$cpu_limit" =~ ^[1-9][0-9]*$ || ! "$memory_limit" =~ ^[1-9][0-9]*$ || ! "$pids_limit" =~ ^[1-9][0-9]*$ ]]; then
    resource_limits_ok="false"
  fi
done
if [[ "$resource_limits_ok" == true ]]; then
  record_check "runtime.resource_limits" "ok" "CPU, memory, and PID limits are active"
else
  record_check "runtime.resource_limits" "failed" "One or more runtime services has an unbounded CPU, memory, or PID setting"
fi

if [[ -n "$(docker compose ps -q blackbear-node 2>/dev/null || true)" ]]; then
  outbox_counts="$(docker compose exec -T blackbear-node sh -ec '
    pending=$(find /var/lib/blackbear/outbox -maxdepth 1 -type f -name "*.json" | wc -l | tr -d "[:space:]")
    corrupt=$(find /var/lib/blackbear/outbox/corrupt -maxdepth 1 -type f -name "*.json" 2>/dev/null | wc -l | tr -d "[:space:]")
    printf "%s %s" "$pending" "$corrupt"
  ' 2>/dev/null || true)"
  read -r pending_batches corrupt_batches <<< "$outbox_counts"
  if [[ "$pending_batches" =~ ^[0-9]+$ && "$corrupt_batches" =~ ^[0-9]+$ ]]; then
    if [[ "$corrupt_batches" != "0" ]]; then
      record_check "storage.outbox" "failed" "Outbox has quarantined batches"
    elif [[ "$pending_batches" != "0" ]]; then
      record_check "storage.outbox" "degraded" "Outbox has pending batches awaiting replay"
    else
      record_check "storage.outbox" "ok" "Outbox backlog is empty"
    fi
  else
    record_check "storage.outbox" "unknown" "Outbox backlog could not be counted"
  fi
else
  record_check "storage.outbox" "unknown" "Node is not running"
fi

json_escape() {
  local value="$1"
  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  printf '%s' "$value"
}

if [[ "$output_mode" == "json" ]]; then
  printf '{"schema_version":1,"status":"%s","checks":[' "$overall_status"
  separator=""
  for check in "${checks[@]}"; do
    IFS='|' read -r check_id check_status detail <<< "$check"
    printf '%s{"id":"%s","status":"%s","detail":"%s"}' \
      "$separator" "$(json_escape "$check_id")" "$check_status" "$(json_escape "$detail")"
    separator=","
  done
  printf ']}\n'
else
  echo "Blackbear doctor: $overall_status"
  for check in "${checks[@]}"; do
    IFS='|' read -r check_id check_status detail <<< "$check"
    printf '  %-30s %-8s %s\n' "$check_id" "$check_status" "$detail"
  done
fi

[[ "$overall_status" == "ok" ]]

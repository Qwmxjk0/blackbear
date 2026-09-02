#!/usr/bin/env bash
# Read-only post-deploy checks. It never creates users or changes data.
set -Eeuo pipefail

repo_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_dir"
docker compose ps --format json | grep -q '"running"' || {
  echo "No running Compose services found." >&2
  exit 1
}
published_endpoint="$(docker compose port blackbear-web 80 | head -n 1)"
web_port="${published_endpoint##*:}"
[[ "$web_port" =~ ^[0-9]+$ ]] || {
  echo "Could not resolve the published Blackbear Web port." >&2
  exit 1
}
curl --connect-timeout 3 --max-time 5 --fail --silent --show-error "http://127.0.0.1:${web_port}/health/live" >/dev/null
curl --connect-timeout 3 --max-time 5 --fail --silent --show-error "http://127.0.0.1:${web_port}/health/ready" >/dev/null
curl --connect-timeout 3 --max-time 5 --fail --silent --show-error "http://127.0.0.1:${web_port}/api/v1/auth/status" >/dev/null
docker compose exec -T blackbear-node sh -ec '
  key_directory=/run/secrets/blackbear-credentials
  active_key="$key_directory/$BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID.key"
  test "$(stat -c %a "$key_directory")" = 700
  test "$(stat -c %u "$key_directory")" = 10001
  test "$(stat -c %a "$active_key")" = 400
  test "$(stat -c %u "$active_key")" = 10001
  config_directory=/run/blackbear-config
  config_file="$config_directory/blackbear.toml"
  test "$(stat -c %a "$config_directory")" = 700
  test "$(stat -c %u "$config_directory")" = 10001
  test "$(stat -c %a "$config_file")" = 400
  test "$(stat -c %u "$config_file")" = 10001
'
docker compose exec -T clickhouse sh -ec \
  'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT count() FROM blackbear.blackbear_schema_migrations WHERE version = 3"' \
  | grep -qx "1"
docker compose exec -T clickhouse sh -ec \
  'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT count() FROM system.tables WHERE database = '\''blackbear'\'' AND ((name = '\''query_observations'\'' AND partition_key = '\''toYYYYMM(observed_at)'\'') OR (name = '\''query_collection_evidence'\'' AND partition_key = '\''toYYYYMM(collected_at)'\'') OR (name = '\''monitoring_samples'\'' AND partition_key = '\''toYYYYMM(captured_at)'\'') OR (name = '\''custom_monitor_runs'\'' AND partition_key = '\''toYYYYMM(scheduled_at)'\'' AND sorting_key = '\''project_id, connection_id, monitor_id, run_id'\''))"' \
  | grep -qx "4"
echo "Smoke test passed: proxy, API, config/keyring ownership, ClickHouse authentication, and ClickHouse M2 tables are ready."

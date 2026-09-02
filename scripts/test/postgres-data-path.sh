#!/usr/bin/env bash
# Real acceptance path: PostgreSQL pg_stat_statements -> collector -> durable
# outbox -> ClickHouse -> authenticated API -> rendered Query Analytics UI.
set -Eeuo pipefail
umask 077

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$repository_root/scripts/test/release-archive.sh"
temporary_root="$(mktemp -d)"
release_tag="${BLACKBEAR_E2E_RELEASE_TAG:-v0.0.0-pg-e2e}"
project_name="blackbear-postgres-e2e-$$"
postgres_container="blackbear-postgres-e2e-$$"
node_image="${BLACKBEAR_E2E_NODE_IMAGE:-blackbear-blackbear-node}"
web_image="${BLACKBEAR_E2E_WEB_IMAGE:-blackbear-blackbear-web}"
image_version="${BLACKBEAR_E2E_IMAGE_VERSION:-latest}"
postgres_image="${BLACKBEAR_E2E_POSTGRES_IMAGE:-postgres:17.11@sha256:e38411452a464af89e5adadb8d223bf53b898d47d6ef918b2d58c08707350449}"
admin_username="blackbear_pg_e2e_admin"
admin_password="Blackbear-PG-E2E-Admin!7294"
postgres_password="Blackbear-PG-E2E-DBA!9264"
monitor_password="Blackbear-PG-E2E-Monitor!4817"
extracted_pack=""

fail() { echo "PostgreSQL data-path test failed: $*" >&2; exit 1; }
require_command() { command -v "$1" >/dev/null 2>&1 || fail "$1 is required"; }
compose() {
  (
    cd "$extracted_pack"
    COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" \
    BLACKBEAR_WEB_IMAGE="$web_image" BLACKBEAR_VERSION="$image_version" \
    BLACKBEAR_WEB_PORT=0 BLACKBEAR_COLLECTOR_INTERVAL_SECONDS=5 docker compose "$@"
  )
}
cleanup() {
  docker rm --force --volumes "$postgres_container" >/dev/null 2>&1 || true
  if [[ -n "$extracted_pack" && -f "$extracted_pack/compose.yaml" && "$project_name" == blackbear-postgres-e2e-* ]]; then
    compose down --volumes --remove-orphans >/dev/null 2>&1 || true
  fi
  rm -rf -- "$temporary_root"
}
trap cleanup EXIT INT TERM

for command_name in curl docker jq npm openssl tar; do require_command "$command_name"; done
if [[ "${BLACKBEAR_E2E_SKIP_BROWSER_INSTALL:-false}" != true ]]; then
  (
    cd "$repository_root/web"
    npm ci
    if [[ "$(uname -s)" == Linux ]]; then npm exec -- playwright install --with-deps chromium; else npm exec -- playwright install chromium; fi
  ) >/dev/null
fi
if [[ "${BLACKBEAR_E2E_SKIP_BUILD:-false}" != true ]]; then
  (cd "$repository_root" && docker compose build blackbear-node blackbear-web)
else
  docker image inspect "${node_image}:${image_version}" >/dev/null 2>&1 || docker pull "${node_image}:${image_version}" >/dev/null
  docker image inspect "${web_image}:${image_version}" >/dev/null 2>&1 || docker pull "${web_image}:${image_version}" >/dev/null
fi
docker image inspect "${node_image}:${image_version}" >/dev/null 2>&1 || fail "Node image was not found"
docker image inspect "${web_image}:${image_version}" >/dev/null 2>&1 || fail "Web image was not found"

extracted_pack="$(prepare_release_archive "$repository_root" "$release_tag" "$temporary_root" "${BLACKBEAR_E2E_RELEASE_ARCHIVE:-}")"
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" \
  BLACKBEAR_WEB_IMAGE="$web_image" BLACKBEAR_VERSION="$image_version" \
  BLACKBEAR_WEB_PORT=0 BLACKBEAR_COLLECTOR_INTERVAL_SECONDS=5 ./scripts/ops/trial.sh >/dev/null
)
node_container="$(compose ps --quiet blackbear-node)"
web_container="$(compose ps --quiet blackbear-web)"
[[ -n "$node_container" && -n "$web_container" ]] || fail "isolated Blackbear services did not start"
web_port="$(docker inspect "$web_container" | jq -r '.[0].NetworkSettings.Ports["80/tcp"][0].HostPort // empty')"
[[ "$web_port" =~ ^[0-9]+$ ]] || fail "could not resolve isolated Web port"
base_url="http://127.0.0.1:$web_port"

docker pull "$postgres_image" >/dev/null
docker run --detach --name "$postgres_container" --network "container:$node_container" \
  --env POSTGRES_PASSWORD="$postgres_password" --env POSTGRES_DB=blackbear_test \
  "$postgres_image" -c shared_preload_libraries=pg_stat_statements -c compute_query_id=on >/dev/null
postgres_ready=false
for _attempt in {1..90}; do
  if docker logs "$postgres_container" 2>&1 | grep --fixed-strings "PostgreSQL init process complete" >/dev/null && docker exec "$postgres_container" psql --username postgres --dbname blackbear_test --no-password --command "SELECT 1" >/dev/null 2>&1; then postgres_ready=true; break; fi
  sleep 1
done
[[ "$postgres_ready" == true ]] || fail "PostgreSQL did not become ready"

psql_admin() {
  docker exec "$postgres_container" psql --username postgres --dbname blackbear_test --set ON_ERROR_STOP=1 "$@"
}
psql_admin \
  --command "CREATE EXTENSION pg_stat_statements" \
  --command "REVOKE TEMP ON DATABASE blackbear_test FROM PUBLIC" \
  --command "REVOKE CREATE ON SCHEMA public FROM PUBLIC" \
  --command "CREATE ROLE blackbear_monitor LOGIN PASSWORD '$monitor_password' CONNECTION LIMIT 2" \
  --command "GRANT pg_read_all_stats TO blackbear_monitor" \
  --command "GRANT CONNECT ON DATABASE blackbear_test TO blackbear_monitor" \
  --command "ALTER ROLE blackbear_monitor SET default_transaction_read_only=on" \
  --command "ALTER ROLE blackbear_monitor SET statement_timeout='5s'" \
  --command "ALTER ROLE blackbear_monitor SET lock_timeout='1s'" \
  --command "ALTER ROLE blackbear_monitor SET idle_in_transaction_session_timeout='5s'" \
  --command "CREATE TABLE blackbear_e2e_marker (marker_id bigint PRIMARY KEY, payload text NOT NULL)" \
  --command "INSERT INTO blackbear_e2e_marker SELECT value, repeat('x', 64) FROM generate_series(1, 500) AS value" >/dev/null

run_workload() {
  for _run in {1..15}; do
    psql_admin --command "SELECT count(*) AS blackbear_pg_e2e_marker_count FROM blackbear_e2e_marker WHERE marker_id > 10" >/dev/null
  done
}
run_workload

cookie_jar="$temporary_root/cookies"
response_body="$temporary_root/response.json"
status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie-jar "$cookie_jar" --header 'Content-Type: application/json' \
  --data "$(jq -cn --arg username "$admin_username" --arg password "$admin_password" '{username:$username,password:$password}')" \
  "$base_url/api/v1/auth/setup")"
[[ "$status" == 201 ]] || fail "admin setup returned HTTP $status"
connection_input="$(jq -cn --arg password "$monitor_password" '{project_id:"e2e",name:"PostgreSQL end-to-end",instance_id:"e2e-postgres",environment:"test",engine:"postgresql",host:"127.0.0.1",port:5432,bootstrap_database:"blackbear_test",username:"blackbear_monitor",tls_mode:"disable",password:$password}')"
status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' --cookie "$cookie_jar" \
  --header 'Content-Type: application/json' --data "$connection_input" "$base_url/api/v1/connections")"
[[ "$status" == 201 ]] || fail "connection creation returned HTTP $status"
jq -e 'has("password") | not' "$response_body" >/dev/null || fail "connection response disclosed a password"
connection_id="$(jq -r '.id // empty' "$response_body")"
[[ -n "$connection_id" ]] || fail "connection creation did not return an ID"
status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' --cookie "$cookie_jar" \
  --request POST "$base_url/api/v1/connections/$connection_id/test")"
[[ "$status" == 200 ]] || fail "connection test returned HTTP $status"
jq -e '.eligible_for_enable == true and .connection.status == "tested" and (.report.capabilities | map(select(.capability == "qan.statement_statistics" and .state == "available")) | length) == 1' "$response_body" >/dev/null || fail "connection was not qualified for Query Analytics"
status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' --cookie "$cookie_jar" \
  --request PUT --header 'Content-Type: application/json' --data '{"enabled":true}' "$base_url/api/v1/connections/$connection_id/enabled")"
[[ "$status" == 200 ]] || fail "connection enable returned HTTP $status"

query_url="$base_url/api/v1/queries/top?project=e2e&engine=postgresql&database=blackbear_test&limit=20"
baseline_seen=false
for _attempt in {1..30}; do
  if curl --silent --show-error --fail --cookie "$cookie_jar" "$query_url" --output "$response_body" && \
    jq -e '.meta.result_state == "baseline_pending" and .meta.count == 0 and (.data | length) == 0' "$response_body" >/dev/null; then baseline_seen=true; break; fi
  sleep 1
done
if [[ "$baseline_seen" != true ]]; then
  jq '{result_state:.meta.result_state, reason_code:.meta.reason_code, count:.meta.count, scope_states:.meta.scope_states}' "$response_body" >&2 || true
  compose logs --tail=120 blackbear-node >&2 || true
  fail "first cumulative collection was not exposed as baseline_pending"
fi
baseline_collection_id="$(jq -r '.meta.scope_states[0].collection_id // empty' "$response_body")"
run_workload

available=false
for _attempt in {1..60}; do
  if curl --silent --show-error --fail --cookie "$cookie_jar" "$query_url" --output "$response_body" && \
    jq -e --arg baseline "$baseline_collection_id" '.meta.result_state == "available" and .meta.overall_availability == "available" and .meta.overall_coverage == "complete" and .meta.count > 0 and (.data | length) > 0 and .meta.scope_states[0].collection_id != $baseline and .meta.scope_states[0].window_start < .meta.scope_states[0].window_end' "$response_body" >/dev/null; then available=true; break; fi
  sleep 2
done
[[ "$available" == true ]] || fail "PostgreSQL cumulative delta never became available"
pre_outage_collection_id="$(jq -r '.meta.scope_states[0].collection_id' "$response_body")"
pre_outage_data_as_of="$(jq -r '.meta.data_as_of' "$response_body")"

BLACKBEAR_E2E_BASE_URL="$base_url" BLACKBEAR_E2E_ADMIN_USERNAME="$admin_username" \
BLACKBEAR_E2E_ADMIN_PASSWORD="$admin_password" BLACKBEAR_E2E_ENGINE=postgresql \
  npm --prefix "$repository_root/web/apps/community-console" run test:e2e -- --project=chromium tests/postgres-query-analytics.spec.ts >/dev/null

compose stop clickhouse >/dev/null
outbox_count_at_stop="$(docker exec "$node_container" /bin/sh -c 'set -- /var/lib/blackbear/outbox/*.json; if [ -e "$1" ]; then echo "$#"; else echo 0; fi')"
run_workload
outbox_queued=false
for _attempt in {1..40}; do
  outbox_count="$(docker exec "$node_container" /bin/sh -c 'set -- /var/lib/blackbear/outbox/*.json; if [ -e "$1" ]; then echo "$#"; else echo 0; fi')"
  corrupt_count="$(docker exec "$node_container" /bin/sh -c 'set -- /var/lib/blackbear/outbox/corrupt/*.json; if [ -e "$1" ]; then echo "$#"; else echo 0; fi')"
  [[ "$corrupt_count" == 0 ]] || fail "outbox quarantined a PostgreSQL batch"
  if [[ "$outbox_count" =~ ^[0-9]+$ ]] && (( outbox_count > outbox_count_at_stop )); then outbox_queued=true; break; fi
  sleep 2
done
[[ "$outbox_queued" == true ]] || fail "ClickHouse outage did not create a durable PostgreSQL outbox batch"
compose start clickhouse >/dev/null
outbox_drained=false
for _attempt in {1..100}; do
  outbox_count="$(docker exec "$node_container" /bin/sh -c 'set -- /var/lib/blackbear/outbox/*.json; if [ -e "$1" ]; then echo "$#"; else echo 0; fi')"
  if [[ "$outbox_count" == 0 ]]; then outbox_drained=true; break; fi
  sleep 2
done
[[ "$outbox_drained" == true ]] || fail "PostgreSQL outbox did not drain after ClickHouse recovery"
replayed=false
for _attempt in {1..50}; do
  if curl --silent --show-error --fail --cookie "$cookie_jar" "$query_url" --output "$response_body" && \
    jq -e --arg previous_collection "$pre_outage_collection_id" --arg previous_data "$pre_outage_data_as_of" '.meta.result_state == "available" and (.data | length) > 0 and .meta.scope_states[0].collection_id != $previous_collection and .meta.data_as_of > $previous_data' "$response_body" >/dev/null; then replayed=true; break; fi
  sleep 2
done
[[ "$replayed" == true ]] || fail "PostgreSQL evidence was not available after outbox replay"
echo "PostgreSQL full data-path and rendered UI acceptance passed."

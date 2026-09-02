#!/usr/bin/env bash
# Real acceptance path: SQL Server Query Store -> collector -> durable outbox ->
# ClickHouse -> authenticated API -> rendered Query Analytics UI.
set -Eeuo pipefail
umask 077

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$repository_root/scripts/test/release-archive.sh"
temporary_root="$(mktemp -d)"
release_tag="${BLACKBEAR_E2E_RELEASE_TAG:-v0.0.0-e2e}"
project_name="blackbear-mssql-e2e-$$"
mssql_container="blackbear-mssql-e2e-$$"
node_image="${BLACKBEAR_E2E_NODE_IMAGE:-blackbear-blackbear-node}"
web_image="${BLACKBEAR_E2E_WEB_IMAGE:-blackbear-blackbear-web}"
image_version="${BLACKBEAR_E2E_IMAGE_VERSION:-latest}"
mssql_image="${BLACKBEAR_E2E_MSSQL_IMAGE:-mcr.microsoft.com/mssql/server:2022-latest@sha256:ba4c8329f48fb8f02e1416be6a930ebfd71268caee78aa985f3af4315e457c89}"
admin_username="blackbear_e2e_admin"
admin_password="Blackbear-E2E-Admin-Only!7294"
sa_password="Blackbear-E2E-SA-Only!9264"
monitor_password="Blackbear-E2E-Monitor-Only!4817"
extracted_pack=""

fail() {
  echo "MSSQL data-path test failed: $*" >&2
  exit 1
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || fail "$1 is required"
}

compose() {
  (
    cd "$extracted_pack"
    COMPOSE_PROJECT_NAME="$project_name" \
    BLACKBEAR_NODE_IMAGE="$node_image" \
    BLACKBEAR_WEB_IMAGE="$web_image" \
    BLACKBEAR_VERSION="$image_version" \
    BLACKBEAR_WEB_PORT=0 \
    BLACKBEAR_COLLECTOR_INTERVAL_SECONDS=5 \
      docker compose "$@"
  )
}

cleanup() {
  docker rm --force --volumes "$mssql_container" >/dev/null 2>&1 || true
  if [[ -n "$extracted_pack" && -f "$extracted_pack/compose.yaml" && "$project_name" == blackbear-mssql-e2e-* ]]; then
    compose down --volumes --remove-orphans >/dev/null 2>&1 || true
  fi
  rm -rf -- "$temporary_root"
}
trap cleanup EXIT INT TERM

for command_name in curl docker jq npm openssl tar; do
  require_command "$command_name"
done

if [[ "${BLACKBEAR_E2E_SKIP_BROWSER_INSTALL:-false}" != true ]]; then
  (
    cd "$repository_root/web"
    npm ci
    if [[ "$(uname -s)" == Linux ]]; then
      npm exec -- playwright install --with-deps chromium
    else
      npm exec -- playwright install chromium
    fi
  ) >/dev/null
fi

if [[ "${BLACKBEAR_E2E_SKIP_BUILD:-false}" != "true" ]]; then
  (
    cd "$repository_root"
    docker compose build blackbear-node blackbear-web
  )
else
  docker image inspect "${node_image}:${image_version}" >/dev/null 2>&1 || docker pull "${node_image}:${image_version}" >/dev/null
  docker image inspect "${web_image}:${image_version}" >/dev/null 2>&1 || docker pull "${web_image}:${image_version}" >/dev/null
fi
docker image inspect "${node_image}:${image_version}" >/dev/null 2>&1 || fail "Node image ${node_image}:${image_version} was not found"
docker image inspect "${web_image}:${image_version}" >/dev/null 2>&1 || fail "Web image ${web_image}:${image_version} was not found"

extracted_pack="$(prepare_release_archive "$repository_root" "$release_tag" "$temporary_root" "${BLACKBEAR_E2E_RELEASE_ARCHIVE:-}")"

(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" \
  BLACKBEAR_NODE_IMAGE="$node_image" \
  BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" \
  BLACKBEAR_WEB_PORT=0 \
  BLACKBEAR_COLLECTOR_INTERVAL_SECONDS=5 \
    ./scripts/ops/trial.sh >/dev/null
)

node_container="$(compose ps --quiet blackbear-node)"
web_container="$(compose ps --quiet blackbear-web)"
[[ -n "$node_container" && -n "$web_container" ]] || fail "isolated Blackbear services did not start"
web_port="$(docker inspect "$web_container" | jq -r '.[0].NetworkSettings.Ports["80/tcp"][0].HostPort // empty')"
[[ "$web_port" =~ ^[0-9]+$ ]] || fail "could not resolve isolated Web port"
base_url="http://127.0.0.1:$web_port"

docker pull --platform linux/amd64 "$mssql_image" >/dev/null
docker run --detach --platform linux/amd64 --name "$mssql_container" \
  --network "container:$node_container" \
  --env ACCEPT_EULA=Y \
  --env MSSQL_PID=Developer \
  --env MSSQL_SA_PASSWORD="$sa_password" \
  "$mssql_image" >/dev/null

sqlcmd() {
  if docker exec "$mssql_container" test -x /opt/mssql-tools18/bin/sqlcmd; then
    docker exec "$mssql_container" /opt/mssql-tools18/bin/sqlcmd -C "$@"
  else
    docker exec "$mssql_container" /opt/mssql-tools/bin/sqlcmd "$@"
  fi
}

mssql_ready=false
for _attempt in {1..120}; do
  if sqlcmd -S localhost -U sa -P "$sa_password" -Q "SELECT 1" >/dev/null 2>&1; then
    mssql_ready=true
    break
  fi
  sleep 1
done
[[ "$mssql_ready" == true ]] || fail "SQL Server did not become ready"

sqlcmd -S localhost -U sa -P "$sa_password" -b -Q \
  "CREATE DATABASE blackbear_test; ALTER DATABASE blackbear_test SET QUERY_STORE = ON (OPERATION_MODE = READ_WRITE, QUERY_CAPTURE_MODE = ALL, INTERVAL_LENGTH_MINUTES = 1); CREATE LOGIN blackbear_monitor WITH PASSWORD = '$monitor_password', CHECK_POLICY = OFF;" >/dev/null
sqlcmd -S localhost -U sa -P "$sa_password" -d blackbear_test -b -Q \
  "CREATE USER blackbear_monitor FOR LOGIN blackbear_monitor; GRANT CONNECT TO blackbear_monitor; GRANT VIEW DATABASE PERFORMANCE STATE TO blackbear_monitor; CREATE TABLE dbo.blackbear_e2e_marker (marker_id int NOT NULL PRIMARY KEY, payload nvarchar(100) NOT NULL); INSERT dbo.blackbear_e2e_marker VALUES (1, N'one'), (2, N'two'), (3, N'three');" >/dev/null
for _attempt in {1..12}; do
  sqlcmd -S localhost -U sa -P "$sa_password" -d blackbear_test -b -Q \
    "SELECT COUNT_BIG(*) AS blackbear_e2e_marker_count FROM dbo.blackbear_e2e_marker WHERE marker_id > 0 OPTION (MAXDOP 1);" >/dev/null
done
sqlcmd -S localhost -U sa -P "$sa_password" -d blackbear_test -b -Q "EXEC sys.sp_query_store_flush_db;" >/dev/null

closed_interval=false
for _attempt in {1..100}; do
  closed_count="$(sqlcmd -S localhost -U sa -P "$sa_password" -d blackbear_test -h -1 -W -Q "SET NOCOUNT ON; SELECT COUNT_BIG(*) FROM sys.query_store_runtime_stats AS rs INNER JOIN sys.query_store_runtime_stats_interval AS rsi ON rsi.runtime_stats_interval_id = rs.runtime_stats_interval_id WHERE rsi.end_time <= SYSUTCDATETIME();" | tr -d '\r[:space:]')"
  if [[ "$closed_count" =~ ^[1-9][0-9]*$ ]]; then
    closed_interval=true
    break
  fi
  sleep 1
done
[[ "$closed_interval" == true ]] || fail "Query Store did not produce a closed interval"

cookie_jar="$temporary_root/cookies"
response_body="$temporary_root/response.json"
http_status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie-jar "$cookie_jar" --header 'Content-Type: application/json' \
  --data "$(jq -cn --arg username "$admin_username" --arg password "$admin_password" '{username:$username,password:$password}')" \
  "$base_url/api/v1/auth/setup")"
[[ "$http_status" == 201 ]] || fail "admin setup returned HTTP $http_status"

connection_input="$(jq -cn --arg password "$monitor_password" '{project_id:"e2e",name:"MSSQL end-to-end",instance_id:"e2e-mssql",environment:"test",engine:"mssql",host:"127.0.0.1",port:1433,bootstrap_database:"blackbear_test",username:"blackbear_monitor",tls_mode:"trust-server-certificate",password:$password}')"
http_status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie "$cookie_jar" --header 'Content-Type: application/json' --data "$connection_input" \
  "$base_url/api/v1/connections")"
[[ "$http_status" == 201 ]] || fail "connection creation returned HTTP $http_status"
connection_id="$(jq -r '.id // empty' "$response_body")"
[[ -n "$connection_id" ]] || fail "connection creation did not return an ID"

http_status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie "$cookie_jar" --request POST "$base_url/api/v1/connections/$connection_id/test")"
[[ "$http_status" == 200 ]] || fail "connection test returned HTTP $http_status"
jq -e '.eligible_for_enable == true and .connection.status == "tested"' "$response_body" >/dev/null || \
  fail "connection was not eligible to enable"

http_status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie "$cookie_jar" --request PUT --header 'Content-Type: application/json' \
  --data '{"enabled":true}' "$base_url/api/v1/connections/$connection_id/enabled")"
[[ "$http_status" == 200 ]] || fail "connection enable returned HTTP $http_status"

query_url="$base_url/api/v1/queries/top?project=e2e&engine=mssql&limit=20"
partial_available=false
for _attempt in {1..60}; do
  if curl --silent --show-error --fail --cookie "$cookie_jar" "$query_url" --output "$response_body" && \
    jq -e '.meta.data_origin == "database_connector" and .meta.result_state == "partial_available" and .meta.overall_availability == "available" and .meta.overall_coverage == "partial" and .meta.count > 0 and (.data | length) > 0 and .meta.scope.engine == "mssql"' "$response_body" >/dev/null; then
    partial_available=true
    break
  fi
  sleep 2
done
[[ "$partial_available" == true ]] || fail "API never exposed usable partial MSSQL evidence"
pre_outage_collection_id="$(jq -r '.meta.scope_states[0].collection_id // empty' "$response_body")"
pre_outage_data_as_of="$(jq -r '.meta.data_as_of // empty' "$response_body")"
[[ -n "$pre_outage_collection_id" && -n "$pre_outage_data_as_of" ]] || \
  fail "API did not expose the pre-outage collection identity and source window"
pre_outage_interval_id="$(sqlcmd -S localhost -U sa -P "$sa_password" -d blackbear_test -h -1 -W -Q "SET NOCOUNT ON; SELECT MAX(rsi.runtime_stats_interval_id) FROM sys.query_store_runtime_stats_interval AS rsi WHERE rsi.end_time <= SYSUTCDATETIME();" | tr -d '\r[:space:]')"
[[ "$pre_outage_interval_id" =~ ^[0-9]+$ ]] || fail "could not resolve the pre-outage Query Store interval"

BLACKBEAR_E2E_BASE_URL="$base_url" \
BLACKBEAR_E2E_ADMIN_USERNAME="$admin_username" \
BLACKBEAR_E2E_ADMIN_PASSWORD="$admin_password" \
BLACKBEAR_E2E_ENGINE=mssql \
  npm --prefix "$repository_root/web" run test:e2e >/dev/null

compose stop clickhouse >/dev/null
for _attempt in {1..12}; do
  sqlcmd -S localhost -U sa -P "$sa_password" -d blackbear_test -b -Q \
    "SELECT COUNT_BIG(*) AS blackbear_e2e_outage_marker FROM dbo.blackbear_e2e_marker WHERE marker_id >= 2 OPTION (MAXDOP 1);" >/dev/null
done
sqlcmd -S localhost -U sa -P "$sa_password" -d blackbear_test -b -Q "EXEC sys.sp_query_store_flush_db;" >/dev/null

new_interval_closed=false
for _attempt in {1..100}; do
  outage_interval_id="$(sqlcmd -S localhost -U sa -P "$sa_password" -d blackbear_test -h -1 -W -Q "SET NOCOUNT ON; SELECT MAX(rsi.runtime_stats_interval_id) FROM sys.query_store_runtime_stats_interval AS rsi WHERE rsi.end_time <= SYSUTCDATETIME();" | tr -d '\r[:space:]')"
  if [[ "$outage_interval_id" =~ ^[0-9]+$ ]] && (( outage_interval_id > pre_outage_interval_id )); then
    new_interval_closed=true
    break
  fi
  sleep 1
done
[[ "$new_interval_closed" == true ]] || fail "outage workload did not reach a new closed Query Store interval"

outbox_count_at_close="$(docker exec "$node_container" /bin/sh -c 'set -- /var/lib/blackbear/outbox/*.json; if [ -e "$1" ]; then echo "$#"; else echo 0; fi')"
outbox_queued=false
for _attempt in {1..40}; do
  outbox_count="$(docker exec "$node_container" /bin/sh -c 'set -- /var/lib/blackbear/outbox/*.json; if [ -e "$1" ]; then echo "$#"; else echo 0; fi')"
  corrupt_count="$(docker exec "$node_container" /bin/sh -c 'set -- /var/lib/blackbear/outbox/corrupt/*.json; if [ -e "$1" ]; then echo "$#"; else echo 0; fi')"
  [[ "$corrupt_count" == 0 ]] || fail "outbox quarantined a batch during the outage"
  if [[ "$outbox_count" =~ ^[1-9][0-9]*$ ]] && (( outbox_count > outbox_count_at_close )); then
    outbox_queued=true
    break
  fi
  sleep 2
done
[[ "$outbox_queued" == true ]] || fail "ClickHouse outage did not create a durable outbox batch"

compose start clickhouse >/dev/null
clickhouse_ready=false
for _attempt in {1..60}; do
  health="$(docker inspect "$(compose ps --quiet clickhouse)" --format '{{if .State.Health}}{{.State.Health.Status}}{{end}}')"
  if [[ "$health" == healthy ]]; then
    clickhouse_ready=true
    break
  fi
  sleep 2
done
[[ "$clickhouse_ready" == true ]] || fail "ClickHouse did not recover"

outbox_drained=false
for _attempt in {1..100}; do
  outbox_count="$(docker exec "$node_container" /bin/sh -c 'set -- /var/lib/blackbear/outbox/*.json; if [ -e "$1" ]; then echo "$#"; else echo 0; fi')"
  if [[ "$outbox_count" == 0 ]]; then
    outbox_drained=true
    break
  fi
  sleep 2
done
[[ "$outbox_drained" == true ]] || fail "durable outbox did not drain after ClickHouse recovery"

curl --silent --show-error --fail --cookie "$cookie_jar" "$query_url" --output "$response_body"
jq -e --arg previous_collection "$pre_outage_collection_id" --arg previous_data "$pre_outage_data_as_of" \
  '.meta.data_origin == "database_connector" and .meta.result_state == "partial_available" and (.data | length) > 0 and .meta.scope_states[0].collection_id != $previous_collection and .meta.data_as_of > $previous_data' \
  "$response_body" >/dev/null || \
  fail "API evidence was not available after outbox replay"
corrupt_count="$(docker exec "$node_container" /bin/sh -c 'set -- /var/lib/blackbear/outbox/corrupt/*.json; if [ -e "$1" ]; then echo "$#"; else echo 0; fi')"
[[ "$corrupt_count" == 0 ]] || fail "outbox recovery quarantined a batch"

echo "MSSQL -> collector -> outbox -> ClickHouse -> API -> UI acceptance passed."

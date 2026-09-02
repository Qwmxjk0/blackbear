#!/usr/bin/env bash
set -euo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
mssql_matrix=(
  "15|mcr.microsoft.com/mssql/server:2019-latest@sha256:46f719fd3457d4e7e8e5845fe00c35c20e7bae7ff1e8b9fe595f2a81029f5ba8"
  "16|mcr.microsoft.com/mssql/server:2022-latest@sha256:ba4c8329f48fb8f02e1416be6a930ebfd71268caee78aa985f3af4315e457c89"
  "17|mcr.microsoft.com/mssql/server:2025-latest@sha256:4bab24f36c1ecd48e85f7d37df26e6bf301641d84c3fe652f9a0dcc947d512e1"
)

active_container=""
test_target_volume=""
owned_builder=""
cleanup() {
  if [[ -n "${active_container}" ]]; then
    docker rm --force --volumes "${active_container}" >/dev/null 2>&1 || true
    active_container=""
  fi
}
cleanup_all() {
  cleanup
  if [[ -n "$test_target_volume" ]]; then
    docker volume rm "$test_target_volume" >/dev/null 2>&1 || true
  fi
  if [[ -n "$owned_builder" ]]; then
    docker image rm "$owned_builder" >/dev/null 2>&1 || true
  fi
}
trap cleanup_all EXIT INT TERM

# Qualify the deployed OpenSSL transport, not macOS SecureTransport. The native
# macOS driver is a separate, unqualified platform boundary for SQL Server.
if [[ "$(uname -s)" == Darwin && -z "${BLACKBEAR_TEST_RUST_IMAGE:-}" ]]; then
  owned_builder="blackbear-mssql-test-builder:$$"
  docker build --platform linux/amd64 --target builder --tag "$owned_builder" "$repository_root"
  export BLACKBEAR_TEST_RUST_IMAGE="$owned_builder"
fi
if [[ -n "${BLACKBEAR_TEST_RUST_IMAGE:-}" ]]; then
  test_target_volume="blackbear-mssql-test-target-$$"
fi

run_tests() {
  if [[ -n "${BLACKBEAR_TEST_RUST_IMAGE:-}" ]]; then
    # The optional builder image contains this exact checkout and Cargo cache.
    # Host networking reaches only the disposable published loopback DB ports.
    docker run --rm --network host --memory 2g --cpus 2 \
      --volume "$test_target_volume:/src/target" \
      --env BLACKBEAR_EXPECTED_MSSQL_MAJOR --env BLACKBEAR_MSSQL_PORT \
      --env BLACKBEAR_MSSQL_PASSWORD --env BLACKBEAR_MSSQL_TEXT_PASSWORD \
      --env BLACKBEAR_MSSQL_CUSTOM_PASSWORD --env BLACKBEAR_MSSQL_ADMIN_PASSWORD \
      "$BLACKBEAR_TEST_RUST_IMAGE" cargo test --release "$@"
  else
    cargo test "$@"
  fi
}

sqlcmd() {
  if docker exec "${active_container}" test -x /opt/mssql-tools18/bin/sqlcmd; then
    docker exec "${active_container}" /opt/mssql-tools18/bin/sqlcmd -C "$@"
  else
    docker exec "${active_container}" /opt/mssql-tools/bin/sqlcmd "$@"
  fi
}

cd "${repository_root}"
# Compilation must finish before generating time-sensitive Query Store evidence.
run_tests --package blackbear-connector-mssql --test container_matrix --no-run
for entry in "${mssql_matrix[@]}"; do
  major="${entry%%|*}"
  image="${entry#*|}"
  active_container="blackbear-mssql-${major}-$$"

  docker pull --platform linux/amd64 "${image}"
  docker run --detach --platform linux/amd64 --name "${active_container}" \
    --publish 127.0.0.1::1433 \
    --env ACCEPT_EULA=Y \
    --env MSSQL_PID=Developer \
    --env MSSQL_SA_PASSWORD='Blackbear-Test-Only!9264' \
    "${image}" >/dev/null

  ready="false"
  for _attempt in {1..120}; do
    if sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -Q "SELECT 1" >/dev/null 2>&1; then
      ready="true"
      break
    fi
    sleep 1
  done
  if [[ "${ready}" != "true" ]]; then
    docker logs "${active_container}"
    exit 1
  fi

  host_port="$(docker port "${active_container}" 1433/tcp | sed -E 's/.*:([0-9]+)$/\1/' | head -n 1)"
  if [[ -z "${host_port}" ]]; then
    echo "Could not resolve the published SQL Server port" >&2
    exit 1
  fi

  sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -b -Q \
    "CREATE DATABASE blackbear_test; ALTER DATABASE blackbear_test SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE blackbear_test SET QUERY_STORE = ON (OPERATION_MODE = READ_WRITE, QUERY_CAPTURE_MODE = ALL, INTERVAL_LENGTH_MINUTES = 1); CREATE LOGIN blackbear_monitor WITH PASSWORD = 'Blackbear-Monitor-Only!4817', CHECK_POLICY = OFF; CREATE LOGIN blackbear_text_monitor WITH PASSWORD = 'Blackbear-Text-Only!5842', CHECK_POLICY = OFF; CREATE LOGIN blackbear_custom_count WITH PASSWORD = 'Blackbear-Custom-Only!6842', CHECK_POLICY = OFF; CREATE LOGIN blackbear_custom_sum WITH PASSWORD = 'Blackbear-Custom-Only!6842', CHECK_POLICY = OFF; CREATE LOGIN blackbear_custom_status WITH PASSWORD = 'Blackbear-Custom-Only!6842', CHECK_POLICY = OFF; CREATE LOGIN blackbear_custom_empty_status WITH PASSWORD = 'Blackbear-Custom-Only!6842', CHECK_POLICY = OFF;" >/dev/null
  sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -b -Q \
    "CREATE LOGIN blackbear_custom_owner WITH PASSWORD = 'Blackbear-Custom-Only!6842', CHECK_POLICY = OFF;" >/dev/null

  if [[ "${major}" -ge 16 ]]; then
    performance_permission="VIEW DATABASE PERFORMANCE STATE"
    text_permission="VIEW SERVER PERFORMANCE STATE"
  else
    performance_permission="VIEW DATABASE STATE"
    text_permission="VIEW SERVER STATE"
  fi
  sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -d blackbear_test -b -Q \
    "CREATE USER blackbear_monitor FOR LOGIN blackbear_monitor; GRANT CONNECT TO blackbear_monitor; GRANT ${performance_permission} TO blackbear_monitor; CREATE USER blackbear_text_monitor FOR LOGIN blackbear_text_monitor; GRANT CONNECT TO blackbear_text_monitor; GRANT ${performance_permission} TO blackbear_text_monitor; CREATE USER blackbear_custom_count FOR LOGIN blackbear_custom_count; GRANT CONNECT TO blackbear_custom_count; CREATE USER blackbear_custom_sum FOR LOGIN blackbear_custom_sum; GRANT CONNECT TO blackbear_custom_sum; CREATE USER blackbear_custom_status FOR LOGIN blackbear_custom_status; GRANT CONNECT TO blackbear_custom_status; CREATE USER blackbear_custom_empty_status FOR LOGIN blackbear_custom_empty_status; GRANT CONNECT TO blackbear_custom_empty_status; CREATE TABLE dbo.blackbear_marker (marker_id int NOT NULL PRIMARY KEY, payload nvarchar(100) NOT NULL); CREATE TABLE dbo.blackbear_custom_events (event_id bigint IDENTITY NOT NULL PRIMARY KEY, observed_at datetimeoffset(7) NOT NULL, amount int NOT NULL, status nvarchar(64) COLLATE Latin1_General_100_CI_AS NOT NULL); CREATE NONCLUSTERED INDEX IX_blackbear_custom_events_observed_at ON dbo.blackbear_custom_events(observed_at) INCLUDE(amount, status); CREATE TABLE dbo.blackbear_custom_empty_events (event_id bigint IDENTITY NOT NULL PRIMARY KEY, observed_at datetimeoffset(7) NOT NULL, status nvarchar(64) NOT NULL); CREATE NONCLUSTERED INDEX IX_blackbear_custom_empty_events_observed_at ON dbo.blackbear_custom_empty_events(observed_at) INCLUDE(status); DECLARE @window_end datetimeoffset(7) = TODATETIMEOFFSET(DATEADD(minute, (DATEDIFF_BIG(minute, CONVERT(datetime2, '20000101', 112), SYSUTCDATETIME()) / 5) * 5, CONVERT(datetime2, '20000101', 112)), '+00:00'); INSERT dbo.blackbear_custom_events(observed_at, amount, status) VALUES (DATEADD(minute, -5, @window_end), 10, N'paid'), (DATEADD(minute, -3, @window_end), -2, N'paid'), (DATEADD(minute, -2, @window_end), 0, N'PAID'), (DATEADD(minute, -1, @window_end), 5, N'paid '), (@window_end, 99, N'excluded'); GRANT SELECT ON OBJECT::dbo.blackbear_custom_events(observed_at) TO blackbear_custom_count; GRANT SELECT ON OBJECT::dbo.blackbear_custom_events(observed_at) TO blackbear_custom_sum; GRANT SELECT ON OBJECT::dbo.blackbear_custom_events(amount) TO blackbear_custom_sum; GRANT SELECT ON OBJECT::dbo.blackbear_custom_events(observed_at) TO blackbear_custom_status; GRANT SELECT ON OBJECT::dbo.blackbear_custom_events(status) TO blackbear_custom_status; GRANT SELECT ON OBJECT::dbo.blackbear_custom_empty_events(observed_at) TO blackbear_custom_empty_status; GRANT SELECT ON OBJECT::dbo.blackbear_custom_empty_events(status) TO blackbear_custom_empty_status; INSERT dbo.blackbear_marker VALUES (1, N'one'), (2, N'two'), (3, N'three'); SELECT COUNT_BIG(*) AS blackbear_marker_count FROM dbo.blackbear_marker WHERE marker_id > 0; SELECT COUNT_BIG(*) AS blackbear_marker_count FROM dbo.blackbear_marker WHERE marker_id > 0; EXEC sys.sp_query_store_flush_db;" >/dev/null
  sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -d master -b -Q \
    "GRANT ${text_permission} TO blackbear_text_monitor;" >/dev/null
  sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -d blackbear_test -b -Q \
    "CREATE USER blackbear_custom_owner FOR LOGIN blackbear_custom_owner; GRANT CONNECT TO blackbear_custom_owner;" >/dev/null
  sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -d blackbear_test -b -Q \
    "CREATE TYPE dbo.blackbear_owned_type FROM int NOT NULL;" >/dev/null
  sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -d blackbear_test -b -Q \
    "ALTER AUTHORIZATION ON TYPE::dbo.blackbear_owned_type TO blackbear_custom_owner; GRANT SELECT ON OBJECT::dbo.blackbear_custom_events(observed_at) TO blackbear_custom_owner;" >/dev/null

  # Seed only after setup, then wait for this query's own normal executions to close.
  sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -d blackbear_test -b -Q \
    "SELECT COUNT_BIG(*) AS blackbear_marker_count FROM dbo.blackbear_marker WHERE marker_id > 0; SELECT COUNT_BIG(*) AS blackbear_marker_count FROM dbo.blackbear_marker WHERE marker_id > 0; EXEC sys.sp_query_store_flush_db;" >/dev/null
  closed="false"
  for _attempt in {1..90}; do
    closed_count="$(sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -d blackbear_test -h -1 -W -Q "SET NOCOUNT ON; WITH recent AS (SELECT TOP (2) runtime_stats_interval_id FROM sys.query_store_runtime_stats_interval WHERE end_time <= SYSUTCDATETIME() ORDER BY end_time DESC, runtime_stats_interval_id DESC) SELECT COALESCE(MAX(marker.executions), 0) FROM (SELECT SUM(rs.count_executions) AS executions FROM sys.query_store_runtime_stats AS rs JOIN recent ON recent.runtime_stats_interval_id = rs.runtime_stats_interval_id JOIN sys.query_store_plan AS p ON p.plan_id = rs.plan_id JOIN sys.query_store_query AS q ON q.query_id = p.query_id JOIN sys.query_store_query_text AS qt ON qt.query_text_id = q.query_text_id WHERE rs.execution_type = 0 AND qt.query_sql_text LIKE N'%blackbear_marker_count%' AND qt.query_sql_text NOT LIKE N'%query_store%' GROUP BY rs.runtime_stats_interval_id, q.query_id, p.plan_id, rs.execution_type) AS marker;" | tr -d '\r[:space:]')"
    if [[ "${closed_count}" =~ ^[0-9]+$ ]] && (( closed_count >= 2 )); then
      closed="true"
      break
    fi
    sleep 1
  done
  if [[ "${closed}" != "true" ]]; then
    sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -d blackbear_test -Q "SELECT q.query_id, p.plan_id, rs.runtime_stats_interval_id, rs.count_executions, rs.execution_type, rsi.start_time, rsi.end_time FROM sys.query_store_runtime_stats rs JOIN sys.query_store_runtime_stats_interval rsi ON rsi.runtime_stats_interval_id = rs.runtime_stats_interval_id JOIN sys.query_store_plan p ON p.plan_id = rs.plan_id JOIN sys.query_store_query q ON q.query_id = p.query_id JOIN sys.query_store_query_text qt ON qt.query_text_id = q.query_text_id WHERE qt.query_sql_text LIKE N'%blackbear_marker_count%' AND qt.query_sql_text NOT LIKE N'%query_store%';"
    echo "Query Store marker did not reach two executions in the latest two closed intervals for SQL Server ${major}" >&2
    exit 1
  fi

  sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -d blackbear_test -b -Q \
    "DELETE FROM dbo.blackbear_custom_events; DECLARE @window_end datetimeoffset(7) = TODATETIMEOFFSET(DATEADD(minute, (DATEDIFF_BIG(minute, CONVERT(datetime2, '20000101', 112), SYSUTCDATETIME()) / 5) * 5, CONVERT(datetime2, '20000101', 112)), '+00:00'); INSERT dbo.blackbear_custom_events(observed_at, amount, status) VALUES (DATEADD(minute, -5, @window_end), 10, N'paid'), (DATEADD(minute, -3, @window_end), -2, N'paid'), (DATEADD(minute, -2, @window_end), 0, N'PAID'), (DATEADD(minute, -1, @window_end), 5, N'paid '), (@window_end, 99, N'excluded');" >/dev/null

  BLACKBEAR_EXPECTED_MSSQL_MAJOR="${major}" \
  BLACKBEAR_MSSQL_PORT="${host_port}" \
  BLACKBEAR_MSSQL_PASSWORD='Blackbear-Monitor-Only!4817' \
  BLACKBEAR_MSSQL_TEXT_PASSWORD='Blackbear-Text-Only!5842' \
  BLACKBEAR_MSSQL_CUSTOM_PASSWORD='Blackbear-Custom-Only!6842' \
  BLACKBEAR_MSSQL_ADMIN_PASSWORD='Blackbear-Test-Only!9264' \
    run_tests --package blackbear-connector-mssql --test container_matrix -- --ignored --nocapture

  cancelled="false"
  for _attempt in {1..20}; do
    active_count="$(sqlcmd -S localhost -U sa -P 'Blackbear-Test-Only!9264' -d master -h -1 -W -Q "SET NOCOUNT ON; SELECT COUNT_BIG(*) FROM sys.dm_exec_sessions WHERE program_name LIKE N'blackbear-mssql/%';" | tr -d '\r[:space:]')"
    if [[ "${active_count}" == "0" ]]; then
      cancelled="true"
      break
    fi
    sleep 0.1
  done
  if [[ "${cancelled}" != "true" ]]; then
    echo "Timed-out Blackbear SQL Server session remained active for more than two seconds" >&2
    exit 1
  fi

  cleanup
done

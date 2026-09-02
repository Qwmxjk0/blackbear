#!/usr/bin/env bash
set -euo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
postgres_matrix=(
  "14.24|postgres:14.24@sha256:2fdfb9b432d4a73bd3eea3d989752c1e669b68d502347e0bfd2cc6d709f3d6b4"
  "15.19|postgres:15.19@sha256:5f72c7b5bd616308ccfd2e74d6be16fb06364e5eecbb815fe9dc6ab9761d2111"
  "16.15|postgres:16.15@sha256:e17e86066e5ef83e0952a9347f5c792b7ece00972e2aa787a6986f471b3dd3d5"
  "17.11|postgres:17.11@sha256:e38411452a464af89e5adadb8d223bf53b898d47d6ef918b2d58c08707350449"
  "18.6|postgres:18.6@sha256:06cad38a5d9f5d24b4d83d86def30795d5e4b757fedbf5281172b576dedcd941"
)

active_container=""
cleanup() {
  if [[ -n "${active_container}" ]]; then
    docker rm --force --volumes "${active_container}" >/dev/null 2>&1 || true
    active_container=""
  fi
}
trap cleanup EXIT INT TERM

cd "${repository_root}"
for entry in "${postgres_matrix[@]}"; do
  version="${entry%%|*}"
  image="${entry#*|}"
  major="${version%%.*}"
  active_container="blackbear-pg-${version//./-}-$$"

  docker pull "${image}"
  docker run --detach --name "${active_container}" \
    --publish 127.0.0.1::5432 \
    --env POSTGRES_PASSWORD=blackbear-admin-test \
    --env POSTGRES_DB=blackbear_test \
    "${image}" \
    -c shared_preload_libraries=pg_stat_statements \
    -c compute_query_id=on >/dev/null

  ready="false"
  for _attempt in {1..60}; do
    if docker logs "${active_container}" 2>&1 | grep --fixed-strings "PostgreSQL init process complete" >/dev/null && \
      docker exec "${active_container}" pg_isready --username postgres --dbname blackbear_test >/dev/null 2>&1; then
      ready="true"
      break
    fi
    sleep 1
  done
  if [[ "${ready}" != "true" ]]; then
    docker logs "${active_container}"
    exit 1
  fi

  docker exec "${active_container}" psql --username postgres --dbname blackbear_test --set ON_ERROR_STOP=1 \
    --command "CREATE EXTENSION pg_stat_statements" \
    --command "REVOKE TEMP ON DATABASE blackbear_test FROM PUBLIC" \
    --command "REVOKE CREATE ON SCHEMA public FROM PUBLIC" \
    --command "CREATE ROLE blackbear_collector LOGIN PASSWORD 'blackbear-collector-test' CONNECTION LIMIT 2" \
    --command "GRANT pg_read_all_stats TO blackbear_collector" \
    --command "CREATE ROLE blackbear_restricted LOGIN PASSWORD 'blackbear-restricted-test' CONNECTION LIMIT 2" \
    --command "CREATE ROLE blackbear_count LOGIN PASSWORD 'blackbear-count-test' CONNECTION LIMIT 1" \
    --command "CREATE TABLE matrix_workload (id bigint PRIMARY KEY, payload text NOT NULL)" \
    --command "INSERT INTO matrix_workload SELECT value, repeat('x', 128) FROM generate_series(1, 2000) AS value" \
    --command "CREATE SCHEMA count_monitor AUTHORIZATION postgres" \
    --command "REVOKE ALL ON SCHEMA count_monitor FROM PUBLIC" \
    --command "CREATE TABLE count_monitor.events (id bigint NOT NULL, occurred_at timestamptz NOT NULL, amount_cents integer NOT NULL DEFAULT 0, status text NOT NULL DEFAULT 'other')" \
    --command "CREATE INDEX events_occurred_at_idx ON count_monitor.events (occurred_at) INCLUDE (amount_cents, status)" \
    --command "INSERT INTO count_monitor.events SELECT value, pg_catalog.clock_timestamp() - (value * interval '1 second'), value::integer, CASE WHEN value % 2 = 0 THEN 'paid' ELSE 'failed' END FROM generate_series(0, 1200) AS value" \
    --command "GRANT USAGE ON SCHEMA count_monitor TO blackbear_count" \
    --command "GRANT SELECT (occurred_at) ON count_monitor.events TO blackbear_count" \
    --command "SELECT count(*) FROM matrix_workload WHERE id % 7 = 0" >/dev/null
  printf -v long_comment '%*s' 2048 ''
  long_comment="${long_comment// /x}"
  docker exec "${active_container}" psql --username postgres --dbname blackbear_test --set ON_ERROR_STOP=1 \
    --command "SELECT count(*) FROM matrix_workload /* ${long_comment} */" >/dev/null
  docker exec "${active_container}" psql --username postgres --dbname postgres --set ON_ERROR_STOP=1 \
    --command "CREATE DATABASE foundation_only" >/dev/null
  docker exec "${active_container}" psql --username postgres --dbname postgres --set ON_ERROR_STOP=1 \
    --command "GRANT CONNECT ON DATABASE blackbear_test TO blackbear_collector, blackbear_restricted, blackbear_count" \
    --command "GRANT CONNECT ON DATABASE foundation_only TO blackbear_collector" >/dev/null

  port_mapping="$(docker port "${active_container}" 5432/tcp)"
  postgres_port="${port_mapping##*:}"
  BLACKBEAR_EXPECTED_POSTGRES_MAJOR="${major}" \
  BLACKBEAR_EXPECTED_POSTGRES_VERSION="${version}" \
  BLACKBEAR_POSTGRES_PORT="${postgres_port}" \
  BLACKBEAR_POSTGRES_MATRIX_URL="postgresql://blackbear_collector:blackbear-collector-test@127.0.0.1:${postgres_port}/blackbear_test" \
  BLACKBEAR_POSTGRES_FOUNDATION_URL="postgresql://blackbear_collector:blackbear-collector-test@127.0.0.1:${postgres_port}/foundation_only" \
  BLACKBEAR_POSTGRES_RESTRICTED_URL="postgresql://blackbear_restricted:blackbear-restricted-test@127.0.0.1:${postgres_port}/blackbear_test" \
  BLACKBEAR_POSTGRES_COUNT_URL="postgresql://blackbear_count:blackbear-count-test@127.0.0.1:${postgres_port}/blackbear_test" \
  BLACKBEAR_POSTGRES_ADMIN_URL="postgresql://postgres:blackbear-admin-test@127.0.0.1:${postgres_port}/blackbear_test" \
    cargo test --package blackbear-connector-postgres --test container_matrix -- --ignored --nocapture --test-threads=1

  bash scripts/test/postgres-tls-fixture.sh "$active_container" "$postgres_port"
  cleanup
done

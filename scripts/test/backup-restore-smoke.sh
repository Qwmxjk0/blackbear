#!/usr/bin/env bash
# Certifies backup completion markers, destructive restore confirmation, and
# retained control state against an isolated extracted release pack.
set -Eeuo pipefail
umask 077

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$repository_root/scripts/test/release-archive.sh"
temporary_root="$(mktemp -d)"
project_name="blackbear-restore-test-$$"
node_image="${BLACKBEAR_RELEASE_TEST_NODE_IMAGE:-blackbear-blackbear-node}"
web_image="${BLACKBEAR_RELEASE_TEST_WEB_IMAGE:-blackbear-blackbear-web}"
image_version="${BLACKBEAR_RELEASE_TEST_IMAGE_VERSION:-latest}"
helper_image="${BLACKBEAR_BACKUP_HELPER_IMAGE:-alpine:3.21@sha256:48b0309ca019d89d40f670aa1bc06e426dc0931948452e8491e3d65087abc07d}"
extracted_pack=""

compose() {
  (
    cd "$extracted_pack"
    COMPOSE_PROJECT_NAME="$project_name" \
    BLACKBEAR_NODE_IMAGE="$node_image" \
    BLACKBEAR_WEB_IMAGE="$web_image" \
    BLACKBEAR_VERSION="$image_version" \
    BLACKBEAR_WEB_PORT=0 \
      docker compose "$@"
  )
}

cleanup() {
  if [[ -n "$extracted_pack" && -f "$extracted_pack/compose.yaml" && "$project_name" == blackbear-restore-test-* ]]; then
    compose down --volumes --remove-orphans >/dev/null 2>&1 || true
  fi
  if [[ "${upgrade_node_image:-}" == "${project_name}-upgrade-node" ]]; then
    for mechanics_version in "$upgrade_source_version" "$upgrade_target_version"; do
      docker image rm "${upgrade_node_image}:${mechanics_version}" \
        "${upgrade_web_image}:${mechanics_version}" >/dev/null 2>&1 || true
    done
  fi
  rm -rf -- "$temporary_root"
}
trap cleanup EXIT INT TERM

release_tag="${BLACKBEAR_RELEASE_TEST_TAG:-v0.2.0}"
upgrade_source_version="${release_tag#v}"
[[ "$upgrade_source_version" =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || {
  echo "Backup/upgrade mechanics require a stable release test tag." >&2
  exit 64
}
IFS=. read -r upgrade_major upgrade_minor upgrade_patch <<< "$upgrade_source_version"
upgrade_target_version="$upgrade_major.$upgrade_minor.$((upgrade_patch + 1))"
extracted_pack="$(prepare_release_archive "$repository_root" "$release_tag" "$temporary_root" "${BLACKBEAR_RELEASE_TEST_ARCHIVE:-}")"

(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" \
  BLACKBEAR_NODE_IMAGE="$node_image" \
  BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" \
  BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/trial.sh >/dev/null
)

refresh_base_url() {
  web_container="$(compose ps --quiet blackbear-web)"
  web_port="$(docker inspect "$web_container" | jq -r '.[0].NetworkSettings.Ports["80/tcp"][0].HostPort // empty')"
  [[ "$web_port" =~ ^[0-9]+$ ]] || { echo "Could not resolve test Web port." >&2; exit 1; }
  base_url="http://127.0.0.1:$web_port"
}
refresh_base_url
cookie_jar="$temporary_root/cookies"
response_body="$temporary_root/response.json"
admin_password='Blackbear-Restore-Test-Only!7294'

# The validator must reject a caller-supplied image that differs from the exact
# Compose Node image before it creates disposable validation resources.
validation_volumes_before="$(docker volume ls --format '{{.Name}}' | grep -c '^blackbear-start-validation-' || true)"
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/validate-candidate.sh "${web_image}:${image_version}" "$extracted_pack/config/blackbear.toml"
) >/dev/null 2>&1
mismatched_candidate_status=$?
set -e
validation_volumes_after="$(docker volume ls --format '{{.Name}}' | grep -c '^blackbear-start-validation-' || true)"
[[ "$mismatched_candidate_status" != 0 && "$validation_volumes_before" == "$validation_volumes_after" ]] || {
  echo "Candidate validator accepted or allocated resources for a mismatched image." >&2
  exit 1
}

# A valid start against a running deployment exercises the frozen-state second
# validation and must return all services to healthy before any user setup.
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 ./scripts/ops/start.sh >/dev/null
)
compose up -d --wait --wait-timeout 180 clickhouse blackbear-node blackbear-web >/dev/null
refresh_base_url

status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie-jar "$cookie_jar" --header 'Content-Type: application/json' \
  --data "$(jq -cn --arg password "$admin_password" '{username:"restore_admin",password:$password}')" \
  "$base_url/api/v1/auth/setup")"
[[ "$status" == 201 ]] || { echo "Admin setup failed." >&2; exit 1; }

baseline_connection="$(jq -cn '{project_id:"restore-test",name:"retained encrypted credential",instance_id:"retained-mssql",environment:"test",engine:"mssql",host:"127.0.0.1",port:1433,bootstrap_database:"test",username:"test",tls_mode:"trust-server-certificate",password:"retained-test-only"}')"
status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie "$cookie_jar" --header 'Content-Type: application/json' --data "$baseline_connection" \
  "$base_url/api/v1/connections")"
[[ "$status" == 201 ]] || { echo "Baseline encrypted credential creation failed." >&2; exit 1; }

# A host-side edit after the frozen validation boundary must not replace the
# exact private candidate that start.sh already validated. This recreates the
# former config/key TOCTOU window while retained encrypted state is present.
toctou_config="$extracted_pack/config/blackbear.toml"
toctou_key="$extracted_pack/secrets/credentials/primary.key"
toctou_env="$extracted_pack/.env"
toctou_saved_config="$temporary_root/toctou-blackbear.toml"
toctou_saved_key="$temporary_root/toctou-primary.key"
toctou_saved_env="$temporary_root/toctou.env"
cp "$toctou_config" "$toctou_saved_config"
cp "$toctou_key" "$toctou_saved_key"
cp "$toctou_env" "$toctou_saved_env"
toctou_config_hash="$(sha256sum "$toctou_saved_config" | awk '{print $1}')"
toctou_key_hash="$(sha256sum "$toctou_saved_key" | awk '{print $1}')"
toctou_node_tag="${node_image}:${image_version}"
toctou_original_node_id="$(docker image inspect --format '{{.Id}}' "$toctou_node_tag")"
toctou_web_id="$(docker image inspect --format '{{.Id}}' "${web_image}:${image_version}")"
toctou_marker="$temporary_root/toctou-mutated"
toctou_last_good_node="$(compose ps --quiet blackbear-node)"
(
  for _attempt in {1..600}; do
    if [[ "$(docker inspect --format '{{.State.Running}}' "$toctou_last_good_node" 2>/dev/null || true)" != true ]]; then
      printf '\n# concurrent host edit must be deferred\n' >> "$toctou_config"
      chmod 0600 "$toctou_key"
      openssl rand -hex 32 > "$toctou_key"
      chmod 0400 "$toctou_key"
      printf '\nBLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID=unvalidated-race-key\n' >> "$toctou_env"
      docker image tag "$toctou_web_id" "$toctou_node_tag"
      : > "$toctou_marker"
      exit 0
    fi
    sleep 0.05
  done
  exit 1
) &
toctou_mutator_pid=$!
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 ./scripts/ops/start.sh
) >"$temporary_root/toctou-start.log" 2>&1
toctou_start_status=$?
wait "$toctou_mutator_pid"
toctou_mutator_status=$?
set -e
cat "$toctou_saved_env" > "$toctou_env"
chmod 0600 "$toctou_env"
docker image tag "$toctou_original_node_id" "$toctou_node_tag"
if [[ "$toctou_start_status" != 0 || "$toctou_mutator_status" != 0 || ! -f "$toctou_marker" ]]; then
  cat "$temporary_root/toctou-start.log" >&2
  echo "Could not exercise the frozen-validation host-file race." >&2
  exit 1
fi
toctou_config_volume="$(docker volume ls --filter "label=com.docker.compose.project=$project_name" --filter 'label=com.docker.compose.volume=blackbear_config' --quiet | head -n 1)"
toctou_credential_volume="$(docker volume ls --filter "label=com.docker.compose.project=$project_name" --filter 'label=com.docker.compose.volume=blackbear_credentials' --quiet | head -n 1)"
derived_toctou_config_hash="$(docker run --rm --network none -v "$toctou_config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
derived_toctou_key_hash="$(docker run --rm --network none -v "$toctou_credential_volume:/derived:ro" "$helper_image" sha256sum /derived/primary.key | awk '{print $1}')"
host_toctou_config_hash="$(sha256sum "$toctou_config" | awk '{print $1}')"
host_toctou_key_hash="$(sha256sum "$toctou_key" | awk '{print $1}')"
toctou_running_node="$(compose ps --quiet blackbear-node)"
[[ "$(docker inspect --format '{{.Image}}' "$toctou_running_node")" == "$toctou_original_node_id" ]] || {
  echo "Start launched an image tag that changed after validation." >&2
  exit 1
}
[[ "$derived_toctou_config_hash" == "$toctou_config_hash" && "$derived_toctou_key_hash" == "$toctou_key_hash" ]] || {
  echo "Host files changed after validation were promoted to a live derived volume." >&2
  exit 1
}
[[ "$host_toctou_config_hash" != "$toctou_config_hash" && "$host_toctou_key_hash" != "$toctou_key_hash" ]] || {
  echo "The TOCTOU fixture did not change both owner-managed host files." >&2
  exit 1
}
refresh_base_url
[[ "$(docker inspect --format '{{.State.Health.Status}}' "$toctou_running_node")" == healthy ]] || {
  echo "Runtime was not healthy after the frozen-validation host-file race." >&2
  exit 1
}
docker exec "$toctou_running_node" blackbear-node --healthcheck >/dev/null || {
  echo "Direct Node readiness failed after the frozen-validation host-file race." >&2
  exit 1
}
status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie "$cookie_jar" "$base_url/api/v1/connections")"
[[ "$status" == 200 ]] || { echo "Retained connection inventory was unavailable after candidate cutover." >&2; exit 1; }
jq -e '.data | any(.name == "retained encrypted credential")' "$response_body" >/dev/null || {
  echo "Retained encrypted connection was missing after candidate cutover." >&2
  exit 1
}
cat "$toctou_saved_config" > "$toctou_config"
chmod 0600 "$toctou_config"
chmod 0600 "$toctou_key"
cat "$toctou_saved_key" > "$toctou_key"
chmod 0400 "$toctou_key"

# An interrupt while the last-good Node is stopped for the second validation
# must restart that exact container and return it to direct health.
interrupt_last_good_node="$(compose ps --quiet blackbear-node)"
(
  cd "$extracted_pack"
  exec env COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
    BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 ./scripts/ops/start.sh
) >"$temporary_root/interrupted-start.log" 2>&1 &
interrupted_start_pid=$!
second_validation_observed=false
for _attempt in {1..600}; do
  if [[ "$(docker inspect --format '{{.State.Running}}' "$interrupt_last_good_node" 2>/dev/null || true)" != true ]]; then
    second_validation_observed=true
    kill -TERM "$interrupted_start_pid"
    break
  fi
  sleep 0.05
done
[[ "$second_validation_observed" == true ]] || {
  kill -TERM "$interrupted_start_pid" >/dev/null 2>&1 || true
  wait "$interrupted_start_pid" >/dev/null 2>&1 || true
  echo "Could not observe the frozen second-validation interrupt boundary." >&2
  exit 1
}
set +e
wait "$interrupted_start_pid"
interrupted_start_status=$?
set -e
[[ "$interrupted_start_status" != 0 ]] || { echo "Interrupted start returned success." >&2; exit 1; }
interrupted_node="$(compose ps --quiet blackbear-node)"
interrupted_node_healthy=false
for _attempt in {1..60}; do
  if [[ "$(docker inspect --format '{{.State.Health.Status}}' "$interrupted_node" 2>/dev/null || true)" == healthy ]] \
    && docker exec "$interrupted_node" blackbear-node --healthcheck >/dev/null 2>&1; then
    interrupted_node_healthy=true
    break
  fi
  sleep 1
done
[[ "$interrupted_node_healthy" == true ]] || {
  cat "$temporary_root/interrupted-start.log" >&2
  echo "Last-good Node did not recover after an interrupt during frozen validation." >&2
  exit 1
}
[[ -z "$(docker ps --all --filter 'name=blackbear-start-validation-' --format '{{.Names}}' | head -n 1)" ]] || {
  echo "Interrupted candidate validation left a disposable container behind." >&2
  exit 1
}

backup_root="$temporary_root/backups"
safety_root="$temporary_root/safety"
mkdir "$backup_root" "$safety_root"
leave_stopped_root="$temporary_root/leave-stopped-backups"
mkdir "$leave_stopped_root"
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" \
  BLACKBEAR_NODE_IMAGE="$node_image" \
  BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" \
  BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/backup.sh --leave-stopped "$leave_stopped_root" >/dev/null
)
[[ -f "$(find "$leave_stopped_root" -mindepth 2 -maxdepth 2 -name COMPLETE -print -quit)" ]] || {
  echo "Leave-stopped backup did not complete." >&2
  exit 1
}
[[ -z "$(compose ps --services --status running | grep -E '^(blackbear-web|blackbear-node|clickhouse)$' || true)" ]] || {
  echo "Leave-stopped backup restarted a runtime service." >&2
  exit 1
}
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" \
  BLACKBEAR_NODE_IMAGE="$node_image" \
  BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" \
  BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/start.sh >/dev/null
)
compose up -d --wait --wait-timeout 180 clickhouse blackbear-node blackbear-web >/dev/null
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" \
  BLACKBEAR_NODE_IMAGE="$node_image" \
  BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" \
  BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/smoke-test.sh >/dev/null
)
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" \
  BLACKBEAR_NODE_IMAGE="$node_image" \
  BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" \
  BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/backup.sh "$backup_root" >/dev/null
)
backup_dir="$(find "$backup_root" -mindepth 1 -maxdepth 1 -type d -name 'blackbear-*' -print -quit)"
[[ -n "$backup_dir" && -f "$backup_dir/COMPLETE" ]] || { echo "Complete backup was not created." >&2; exit 1; }
grep -qx 'format_version=3' "$backup_dir/manifest.env" || { echo "Backup manifest is not format 3." >&2; exit 1; }
grep -Eq '^clickhouse_image_id=sha256:[0-9a-f]{64}$' "$backup_dir/manifest.env" || { echo "Backup manifest lacks a ClickHouse image ID." >&2; exit 1; }
grep -Eq '^node_image_id=sha256:[0-9a-f]{64}$' "$backup_dir/manifest.env" || { echo "Backup manifest lacks a Blackbear Node image ID." >&2; exit 1; }
grep -Eq '^clickhouse_server_version=[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$' "$backup_dir/manifest.env" || { echo "Backup manifest lacks the ClickHouse server version." >&2; exit 1; }
grep -qx 'clickhouse_schema_version=3' "$backup_dir/manifest.env" || { echo "Backup manifest lacks schema version 3." >&2; exit 1; }
grep -Eq '^credential_key_ids=([^,]+,)*primary(,[^,]+)*$' "$backup_dir/manifest.env" || { echo "Backup manifest lacks the primary key ID inventory." >&2; exit 1; }
if grep -Fq 'Blackbear-Restore-Test-Only' "$backup_dir/manifest.env" || grep -Eq '=[0-9A-Fa-f]{64}$' "$backup_dir/manifest.env"; then
  echo "Backup manifest contains secret material." >&2
  exit 1
fi
refresh_base_url

# A running process that cannot answer its direct readiness probe must be
# rejected before backup enters maintenance or emits COMPLETE.
not_ready_backup_root="$temporary_root/not-ready-backup"
mkdir "$not_ready_backup_root"
node_container="$(compose ps --quiet blackbear-node)"
docker exec "$node_container" sh -ec '
  found=false
  for comm in /proc/[0-9]*/comm; do
    IFS= read -r name < "$comm"
    [ "$name" = blackbear-node ] || continue
    pid=${comm#/proc/}; pid=${pid%/comm}
    kill -STOP "$pid"
    found=true
  done
  [ "$found" = true ]
'
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 ./scripts/ops/backup.sh "$not_ready_backup_root"
) >/dev/null 2>&1
not_ready_backup_status=$?
set -e
docker exec "$node_container" sh -ec '
  for comm in /proc/[0-9]*/comm; do
    IFS= read -r name < "$comm"
    [ "$name" = blackbear-node ] || continue
    pid=${comm#/proc/}; pid=${pid%/comm}
    kill -CONT "$pid"
  done
'
[[ "$not_ready_backup_status" != 0 ]] || { echo "Backup accepted a running but unready Node." >&2; exit 1; }
[[ -z "$(find "$not_ready_backup_root" -name COMPLETE -print -quit)" ]] || { echo "Unready Node backup emitted COMPLETE." >&2; exit 1; }
node_ready=false
for _attempt in {1..30}; do
  if docker exec "$node_container" blackbear-node --healthcheck >/dev/null 2>&1; then
    node_ready=true
    break
  fi
  sleep 1
done
[[ "$node_ready" == true ]] || { echo "Node did not recover after the unready-backup fixture." >&2; exit 1; }
[[ "$(compose ps --services --status running | grep -Ec '^(blackbear-web|blackbear-node|clickhouse)$')" == 3 ]] || { echo "Rejected unready backup interrupted the runtime." >&2; exit 1; }

# A changed host key that has not been synchronized to the runtime key volume
# must never produce a COMPLETE backup or interrupt the running deployment.
key_path="$extracted_pack/secrets/credentials/primary.key"
saved_key="$temporary_root/original-primary.key"
cp "$key_path" "$saved_key"
chmod 0600 "$key_path"
openssl rand -hex 32 > "$key_path"
chmod 0400 "$key_path"
unsynchronized_backup_root="$temporary_root/unsynchronized-key-backup"
mkdir "$unsynchronized_backup_root"
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/backup.sh "$unsynchronized_backup_root"
) >/dev/null 2>&1
unsynchronized_backup_status=$?
set -e
mv "$saved_key" "$key_path"
chmod 0400 "$key_path"
[[ "$unsynchronized_backup_status" != 0 ]] || { echo "Backup accepted an unsynchronized host credential key." >&2; exit 1; }
[[ -z "$(find "$unsynchronized_backup_root" -name COMPLETE -print -quit)" ]] || { echo "Unsynchronized key backup emitted COMPLETE." >&2; exit 1; }
[[ "$(compose ps --services --status running | grep -Ec '^(blackbear-web|blackbear-node|clickhouse)$')" == 3 ]] || { echo "Rejected backup interrupted the runtime." >&2; exit 1; }

# Host configuration and its private runtime copy must be synchronized before a
# qualified backup. Rejection happens before the maintenance window.
config_path="$extracted_pack/config/blackbear.toml"
saved_config="$temporary_root/original-blackbear.toml"
cp "$config_path" "$saved_config"
restore_valid_config() {
  docker run --rm --network none --user 0:0 \
    --volume "$saved_config:/fixture/blackbear.toml:ro" \
    --volume "$extracted_pack/config:/config" \
    "$helper_image" sh -ec '
      cat /fixture/blackbear.toml > /config/blackbear.toml
      chmod 0600 /config/blackbear.toml
    '
}
config_volume="$(docker volume ls --filter "label=com.docker.compose.project=$project_name" --filter 'label=com.docker.compose.volume=blackbear_config' --quiet | head -n 1)"
assert_runtime_config_sync() {
  local checkpoint="$1"
  docker run --rm --network none \
    --volume "$config_path:/source:ro" --volume "$config_volume:/derived:ro" \
    "$helper_image" cmp -s /source /derived/blackbear.toml || {
      echo "Host/derived config drift detected at checkpoint: $checkpoint" >&2
      exit 1
    }
}
derived_config_before="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
docker run --rm --network none --user 0:0 \
  --volume "$extracted_pack/config:/config" "$helper_image" \
  sh -ec "printf '\n# unsynchronized backup fixture\n' >> /config/blackbear.toml; chmod 0600 /config/blackbear.toml"
host_config_fixture_hash="$(sha256sum "$config_path" | awk '{print $1}')"
derived_config_fixture_hash="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
[[ "$host_config_fixture_hash" != "$derived_config_fixture_hash" ]] || { echo "Unsynchronized config fixture did not create byte drift." >&2; exit 1; }
set +e
docker run --rm --network none \
  --volume "$config_path:/source:ro" --volume "$config_volume:/derived:ro" \
  "$helper_image" cmp -s /source /derived/blackbear.toml
direct_config_drift_status=$?
set -e
[[ "$direct_config_drift_status" != 0 ]] || { echo "Container-side config drift fixture unexpectedly compares equal." >&2; exit 1; }
unsynchronized_config_root="$temporary_root/unsynchronized-config-backup"
mkdir "$unsynchronized_config_root"
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_CONFIG_FILE="$config_path" \
  BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/backup.sh "$unsynchronized_config_root"
) >/dev/null 2>&1
unsynchronized_config_status=$?
set -e
stale_config_safety="$temporary_root/stale-config-restore-safety"
mkdir "$stale_config_safety"
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_CONFIG_FILE="$config_path" \
  BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/restore.sh "$backup_dir" "$stale_config_safety" "--confirm-project=$project_name"
) >/dev/null 2>&1
stale_config_restore_status=$?
set -e
restore_valid_config
[[ "$unsynchronized_config_status" != 0 ]] || { echo "Backup accepted unsynchronized host configuration." >&2; exit 1; }
[[ "$stale_config_restore_status" != 0 ]] || { echo "Restore accepted unsynchronized host configuration." >&2; exit 1; }
[[ -z "$(find "$unsynchronized_config_root" -name COMPLETE -print -quit)" ]] || { echo "Unsynchronized config backup emitted COMPLETE." >&2; exit 1; }
[[ -z "$(find "$stale_config_safety" -mindepth 1 -print -quit)" ]] || { echo "Unsynchronized config restore entered maintenance." >&2; exit 1; }
derived_config_after="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
[[ "$derived_config_before" == "$derived_config_after" ]] || { echo "Rejected config drift changed the derived runtime copy." >&2; exit 1; }
[[ "$(compose ps --services --status running | grep -Ec '^(blackbear-web|blackbear-node|clickhouse)$')" == 3 ]] || { echo "Rejected config backup interrupted the runtime." >&2; exit 1; }
assert_runtime_config_sync config-drift-rejections

# Unexpected non-file entries in the private config volume invalidate backup.
docker run --rm --network none --user 0:0 -v "$config_volume:/derived" "$helper_image" mkdir /derived/unexpected
unexpected_config_root="$temporary_root/unexpected-config-entry-backup"
mkdir "$unexpected_config_root"
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 ./scripts/ops/backup.sh "$unexpected_config_root"
) >/dev/null 2>&1
unexpected_config_status=$?
set -e
docker run --rm --network none --user 0:0 -v "$config_volume:/derived" "$helper_image" rmdir /derived/unexpected
[[ "$unexpected_config_status" != 0 ]] || { echo "Backup accepted an unexpected derived config entry." >&2; exit 1; }
[[ -z "$(find "$unexpected_config_root" -name COMPLETE -print -quit)" ]] || { echo "Unexpected config entry backup emitted COMPLETE." >&2; exit 1; }
[[ "$(compose ps --services --status running | grep -Ec '^(blackbear-web|blackbear-node|clickhouse)$')" == 3 ]] || { echo "Unexpected config entry backup interrupted the runtime." >&2; exit 1; }

# Oversized input must fail in preflight without replacing the last valid
# derived file or interrupting runtime services.
derived_config_before="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
docker run --rm --network none --user 0:0 \
  --volume "$extracted_pack/config:/config" "$helper_image" sh -ec '
    head -c 1048577 /dev/zero | tr "\000" "#" > /config/blackbear.toml
    chmod 0600 /config/blackbear.toml
  '
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 ./scripts/ops/start.sh
) >/dev/null 2>&1
oversized_config_status=$?
set -e
derived_config_after="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
restore_valid_config
[[ "$oversized_config_status" != 0 && "$derived_config_before" == "$derived_config_after" ]] || { echo "Oversized config changed the derived runtime copy." >&2; exit 1; }
[[ "$(compose ps --services --status running | grep -Ec '^(blackbear-web|blackbear-node|clickhouse)$')" == 3 ]] || { echo "Oversized config interrupted the runtime." >&2; exit 1; }

# Pure semantic and composed-environment failures must be caught before init.
derived_config_before="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
docker run --rm --network none --user 0:0 \
  --volume "$extracted_pack/config:/config" "$helper_image" sh -ec '
    sed "s/telemetry_mode = \"clickhouse\"/telemetry_mode = \"unsupported-fixture\"/" \
      /config/blackbear.toml > /config/.blackbear.toml.next
    cat /config/.blackbear.toml.next > /config/blackbear.toml
    rm -f /config/.blackbear.toml.next
    chmod 0600 /config/blackbear.toml
  '
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 ./scripts/ops/start.sh
) >/dev/null 2>&1
semantic_config_status=$?
set -e
restore_valid_config
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 BLACKBEAR_COLLECTOR_INTERVAL_SECONDS=0 \
    ./scripts/ops/start.sh
) >/dev/null 2>&1
invalid_env_status=$?
set -e
derived_config_after="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
[[ "$semantic_config_status" != 0 && "$invalid_env_status" != 0 ]] || { echo "Start accepted invalid semantic config or runtime environment." >&2; exit 1; }
[[ "$derived_config_before" == "$derived_config_after" ]] || { echo "Semantic config rejection changed the derived copy." >&2; exit 1; }
[[ "$(compose ps --services --status running | grep -Ec '^(blackbear-web|blackbear-node|clickhouse)$')" == 3 ]] || { echo "Semantic config rejection interrupted the runtime." >&2; exit 1; }
assert_runtime_config_sync semantic-rejections

# Syntactically invalid TOML must be rejected by ordinary start before init or
# force-recreate. Restore must also reject the resulting host/runtime drift.
derived_config_before="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
credential_volume="$(docker volume ls --filter "label=com.docker.compose.project=$project_name" --filter 'label=com.docker.compose.volume=blackbear_credentials' --quiet | head -n 1)"
derived_keys_before="$(docker run --rm --network none -v "$credential_volume:/derived:ro" "$helper_image" sh -ec 'find /derived -mindepth 1 -maxdepth 1 -type f -exec sha256sum {} + | sort' | sha256sum | awk '{print $1}')"
docker run --rm --network none --user 0:0 \
  --volume "$extracted_pack/config:/config" "$helper_image" sh -ec '
    printf "[invalid-toml\n" > /config/blackbear.toml
    chmod 0600 /config/blackbear.toml
  '
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 ./scripts/ops/start.sh
) >/dev/null 2>&1
invalid_config_start_status=$?
set -e
invalid_config_safety="$temporary_root/invalid-config-safety"
mkdir "$invalid_config_safety"
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/restore.sh "$backup_dir" "$invalid_config_safety" "--confirm-project=$project_name"
) >/dev/null 2>&1
invalid_config_restore_status=$?
set -e
restore_valid_config
[[ "$invalid_config_start_status" != 0 ]] || { echo "Start accepted invalid production configuration." >&2; exit 1; }
[[ "$invalid_config_restore_status" != 0 ]] || { echo "Restore accepted invalid production configuration." >&2; exit 1; }
[[ -z "$(find "$invalid_config_safety" -mindepth 1 -print -quit)" ]] || { echo "Invalid config restore entered maintenance." >&2; exit 1; }
derived_config_after="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
derived_keys_after="$(docker run --rm --network none -v "$credential_volume:/derived:ro" "$helper_image" sh -ec 'find /derived -mindepth 1 -maxdepth 1 -type f -exec sha256sum {} + | sort' | sha256sum | awk '{print $1}')"
[[ "$derived_config_before" == "$derived_config_after" && "$derived_keys_before" == "$derived_keys_after" ]] || { echo "Rejected invalid config changed a live derived volume." >&2; exit 1; }
[[ "$(compose ps --services --status running | grep -Ec '^(blackbear-web|blackbear-node|clickhouse)$')" == 3 ]] || { echo "Invalid config restore interrupted the runtime." >&2; exit 1; }
compose restart blackbear-node >/dev/null
restarted_node="$(compose ps --quiet blackbear-node)"
restart_healthy=false
for _attempt in {1..60}; do
  if [[ "$(docker inspect --format '{{.State.Health.Status}}' "$restarted_node" 2>/dev/null || true)" == healthy ]]; then
    restart_healthy=true
    break
  fi
  sleep 1
done
[[ "$restart_healthy" == true ]] || { echo "Node did not become healthy after invalid config rejection." >&2; exit 1; }
[[ "$(compose ps --services --status running | grep -Ec '^(blackbear-web|blackbear-node|clickhouse)$')" == 3 ]] || { echo "Runtime did not survive restart after invalid config rejection." >&2; exit 1; }
assert_runtime_config_sync invalid-toml-restart

regenerate_backup_checksums() {
  local directory="$1"
  if command -v sha256sum >/dev/null; then
    (cd "$directory" && sha256sum control.tar.gz outbox.tar.gz exports.tar.gz clickhouse.tar.gz manifest.env > SHA256SUMS)
  else
    (cd "$directory" && shasum -a 256 control.tar.gz outbox.tar.gz exports.tar.gz clickhouse.tar.gz manifest.env > SHA256SUMS)
  fi
}
for mismatch in clickhouse key_inventory; do
  mismatch_backup="$temporary_root/mismatch-$mismatch"
  cp -R "$backup_dir" "$mismatch_backup"
  if [[ "$mismatch" == clickhouse ]]; then
    sed -i.bak 's/^clickhouse_image_id=.*/clickhouse_image_id=sha256:0000000000000000000000000000000000000000000000000000000000000000/' "$mismatch_backup/manifest.env"
  else
    sed -i.bak 's/^credential_key_ids=.*/credential_key_ids=missing-key,primary/' "$mismatch_backup/manifest.env"
  fi
  rm -f "$mismatch_backup/manifest.env.bak"
  regenerate_backup_checksums "$mismatch_backup"
  mismatch_safety="$temporary_root/mismatch-safety-$mismatch"
  mkdir "$mismatch_safety"
  set +e
  (
    cd "$extracted_pack"
    COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
    BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 \
      ./scripts/ops/restore.sh "$mismatch_backup" "$mismatch_safety" "--confirm-project=$project_name"
  ) >/dev/null 2>&1
  mismatch_status=$?
  set -e
  [[ "$mismatch_status" != 0 ]] || { echo "Restore accepted $mismatch compatibility mismatch." >&2; exit 1; }
  [[ -z "$(find "$mismatch_safety" -mindepth 1 -print -quit)" ]] || { echo "$mismatch mismatch reached maintenance." >&2; exit 1; }
  [[ "$(compose ps --services --status running | grep -Ec '^(blackbear-web|blackbear-node|clickhouse)$')" == 3 ]] || {
    echo "$mismatch mismatch changed the live runtime." >&2
    exit 1
  }
done

docker tag "${web_image}:${image_version}" "blackbear-node-config-drift:${image_version}"
for configured_mismatch in node clickhouse; do
  mismatch_safety="$temporary_root/configured-mismatch-safety-$configured_mismatch"
  mkdir "$mismatch_safety"
  set +e
  if [[ "$configured_mismatch" == node ]]; then
    (
      cd "$extracted_pack"
      COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE=blackbear-node-config-drift BLACKBEAR_WEB_IMAGE="$web_image" \
      BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 \
        ./scripts/ops/restore.sh "$backup_dir" "$mismatch_safety" "--confirm-project=$project_name"
    ) >/dev/null 2>&1
  else
    (
      cd "$extracted_pack"
      COMPOSE_PROJECT_NAME="$project_name" CLICKHOUSE_IMAGE=alpine:3.21@sha256:48b0309ca019d89d40f670aa1bc06e426dc0931948452e8491e3d65087abc07d \
      BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 \
        ./scripts/ops/restore.sh "$backup_dir" "$mismatch_safety" "--confirm-project=$project_name"
    ) >/dev/null 2>&1
  fi
  configured_mismatch_status=$?
  set -e
  [[ "$configured_mismatch_status" != 0 ]] || { echo "Restore accepted configured $configured_mismatch image drift." >&2; exit 1; }
  [[ -z "$(find "$mismatch_safety" -mindepth 1 -print -quit)" ]] || { echo "Configured $configured_mismatch drift reached maintenance." >&2; exit 1; }
  [[ "$(compose ps --services --status running | grep -Ec '^(blackbear-web|blackbear-node|clickhouse)$')" == 3 ]] || { echo "Configured $configured_mismatch drift changed the runtime." >&2; exit 1; }
done
assert_runtime_config_sync compatibility-mismatch-rejections

connection_input="$(jq -cn '{project_id:"restore-test",name:"must disappear",instance_id:"restore-mssql",environment:"test",engine:"mssql",host:"127.0.0.1",port:1433,bootstrap_database:"test",username:"test",tls_mode:"trust-server-certificate",password:"test-only"}')"
status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie "$cookie_jar" --header 'Content-Type: application/json' --data "$connection_input" \
  "$base_url/api/v1/connections")"
[[ "$status" == 201 ]] || { echo "Control-state mutation failed." >&2; exit 1; }

(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" \
  BLACKBEAR_NODE_IMAGE="$node_image" \
  BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" \
  BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/restore.sh "$backup_dir" "$safety_root" "--confirm-project=$project_name" >/dev/null
)

refresh_base_url
rm -f "$cookie_jar"
status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie-jar "$cookie_jar" --header 'Content-Type: application/json' \
  --data "$(jq -cn --arg password "$admin_password" '{username:"restore_admin",password:$password}')" \
  "$base_url/api/v1/auth/login")"
[[ "$status" == 200 ]] || { echo "Restored administrator could not sign in." >&2; exit 1; }
curl --silent --show-error --fail --cookie "$cookie_jar" "$base_url/api/v1/connections" --output "$response_body"
jq -e '(.data | length) == 1 and .data[0].name == "retained encrypted credential" and .data[0].credential_configured == true' "$response_body" >/dev/null || {
  echo "Restore did not return control state to the backup point." >&2
  exit 1
}

# A syntactically valid but wrong key must be rejected by the staged control
# validator before the target volumes or safety-backup destination are touched.
key_path="$extracted_pack/secrets/credentials/primary.key"
saved_key="$temporary_root/restore-original-primary.key"
cp "$key_path" "$saved_key"
chmod 0600 "$key_path"
openssl rand -hex 32 > "$key_path"
chmod 0400 "$key_path"
derived_config_before="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
derived_keys_before="$(docker run --rm --network none -v "$credential_volume:/derived:ro" "$helper_image" sh -ec 'find /derived -mindepth 1 -maxdepth 1 -type f -exec sha256sum {} + | sort' | sha256sum | awk '{print $1}')"
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 ./scripts/ops/start.sh
) >/dev/null 2>&1
wrong_key_start_status=$?
set -e
wrong_key_safety="$temporary_root/wrong-key-safety"
mkdir "$wrong_key_safety"
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" \
  BLACKBEAR_NODE_IMAGE="$node_image" \
  BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" \
  BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/restore.sh "$backup_dir" "$wrong_key_safety" "--confirm-project=$project_name"
) >/dev/null 2>&1
wrong_key_status=$?
set -e
mv "$saved_key" "$key_path"
chmod 0400 "$key_path"
derived_config_after="$(docker run --rm --network none -v "$config_volume:/derived:ro" "$helper_image" sha256sum /derived/blackbear.toml | awk '{print $1}')"
derived_keys_after="$(docker run --rm --network none -v "$credential_volume:/derived:ro" "$helper_image" sh -ec 'find /derived -mindepth 1 -maxdepth 1 -type f -exec sha256sum {} + | sort' | sha256sum | awk '{print $1}')"
[[ "$wrong_key_start_status" != 0 ]] || { echo "Start accepted a replacement key that cannot decrypt retained credentials." >&2; exit 1; }
[[ "$wrong_key_status" != 0 ]] || { echo "Restore accepted a mismatched credential key." >&2; exit 1; }
[[ "$derived_config_before" == "$derived_config_after" && "$derived_keys_before" == "$derived_keys_after" ]] || { echo "Rejected wrong key changed a live derived volume." >&2; exit 1; }
[[ -z "$(find "$wrong_key_safety" -mindepth 1 -print -quit)" ]] || {
  echo "Wrong-key restore reached the destructive safety-backup phase." >&2
  exit 1
}
curl --silent --show-error --fail --cookie "$cookie_jar" "$base_url/api/v1/connections" --output "$response_body"
jq -e '(.data | length) == 1 and .data[0].name == "retained encrypted credential"' "$response_body" >/dev/null || {
  echo "Wrong-key validation changed live control state." >&2
  exit 1
}

# Isolated tags of the SAME candidate binaries test forward-only mechanics,
# not cross-version schema compatibility or a published N-1 upgrade.
upgrade_node_image="${project_name}-upgrade-node"
upgrade_web_image="${project_name}-upgrade-web"
for mechanics_version in "$upgrade_source_version" "$upgrade_target_version"; do
  docker tag "${node_image}:${image_version}" "${upgrade_node_image}:${mechanics_version}"
  docker tag "${web_image}:${image_version}" "${upgrade_web_image}:${mechanics_version}"
done
upgrade_backup_root="$temporary_root/upgrade-backups"
mkdir "$upgrade_backup_root"
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" \
  BLACKBEAR_NODE_IMAGE="$upgrade_node_image" \
  BLACKBEAR_WEB_IMAGE="$upgrade_web_image" \
  BLACKBEAR_UPGRADE_SKIP_PULL=true \
  BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/upgrade.sh "$upgrade_target_version" "$upgrade_backup_root"
)
grep -qx "BLACKBEAR_VERSION=$upgrade_target_version" "$extracted_pack/.env" || {
  echo "Successful upgrade did not persist the target version." >&2
  exit 1
}
[[ "$(stat -f '%Lp' "$extracted_pack/.env" 2>/dev/null || stat -c '%a' "$extracted_pack/.env")" == 600 ]] || {
  echo "Successful upgrade did not preserve owner-only .env permissions." >&2
  exit 1
}
upgrade_backup_count="$(find "$upgrade_backup_root" -mindepth 1 -maxdepth 1 -type d | wc -l | tr -d ' ')"
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_UPGRADE_SKIP_PULL=true BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/upgrade.sh "$upgrade_target_version" "$upgrade_backup_root" >/dev/null
)
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_UPGRADE_SKIP_PULL=true BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/upgrade.sh "$upgrade_source_version" "$upgrade_backup_root"
) >/dev/null 2>&1
downgrade_status=$?
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_UPGRADE_SKIP_PULL=true BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/upgrade.sh "$upgrade_target_version-rc.1" "$upgrade_backup_root"
) >/dev/null 2>&1
prerelease_status=$?
set -e
[[ "$downgrade_status" != 0 && "$prerelease_status" != 0 ]] || { echo "Upgrade accepted a backward or prerelease target." >&2; exit 1; }
[[ "$(find "$upgrade_backup_root" -mindepth 1 -maxdepth 1 -type d | wc -l | tr -d ' ')" == "$upgrade_backup_count" ]] || {
  echo "Rejected/idempotent upgrade created an unexpected backup." >&2
  exit 1
}
grep -qx "BLACKBEAR_VERSION=$upgrade_target_version" "$extracted_pack/.env" || { echo "Rejected upgrade changed .env." >&2; exit 1; }

# Preserve failed-upgrade recovery coverage without depending on a historical
# release: force smoke failure after starting the same candidate binaries.
failed_target_version="$upgrade_major.$upgrade_minor.$((upgrade_patch + 2))"
failed_upgrade_root="$temporary_root/failed-upgrade-backups"
mkdir "$failed_upgrade_root"
cp "$extracted_pack/scripts/ops/smoke-test.sh" "$temporary_root/upgrade-smoke-test.sh"
printf '#!/usr/bin/env bash\nexit 92\n' > "$extracted_pack/scripts/ops/smoke-test.sh"
chmod +x "$extracted_pack/scripts/ops/smoke-test.sh"
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_WEB_PORT=0 \
  BLACKBEAR_NODE_IMAGE="$upgrade_node_image" BLACKBEAR_WEB_IMAGE="$upgrade_web_image" \
  BLACKBEAR_UPGRADE_IMAGE_VERSION="$upgrade_target_version" BLACKBEAR_UPGRADE_SKIP_PULL=true \
    ./scripts/ops/upgrade.sh "$failed_target_version" "$failed_upgrade_root"
) >/dev/null 2>&1
upgrade_failure_status=$?
set -e
mv "$temporary_root/upgrade-smoke-test.sh" "$extracted_pack/scripts/ops/smoke-test.sh"
chmod +x "$extracted_pack/scripts/ops/smoke-test.sh"
[[ "$upgrade_failure_status" == 92 ]] || { echo "Forced upgrade failure returned $upgrade_failure_status." >&2; exit 1; }
grep -qx "BLACKBEAR_VERSION=$upgrade_target_version" "$extracted_pack/.env" || { echo "Failed upgrade changed .env." >&2; exit 1; }
[[ -z "$(compose ps --services --status running | grep -E '^(blackbear-web|blackbear-node|clickhouse)$' || true)" ]] || {
  echo "Failed upgrade left a runtime service running." >&2
  exit 1
}
failed_upgrade_backup="$(find "$failed_upgrade_root" -mindepth 1 -maxdepth 1 -type d -name 'blackbear-*' -print -quit)"
[[ -n "$failed_upgrade_backup" && -f "$failed_upgrade_backup/COMPLETE" ]] || { echo "Failed upgrade lacks a complete recovery backup." >&2; exit 1; }
(
  cd "$extracted_pack"
  export COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_WEB_PORT=0
  export BLACKBEAR_NODE_IMAGE="$upgrade_node_image" BLACKBEAR_WEB_IMAGE="$upgrade_web_image"
  export BLACKBEAR_VERSION="$upgrade_target_version"
  ./scripts/ops/restore.sh "$failed_upgrade_backup" "$temporary_root/stopped-recovery-safety" \
    "--confirm-project=$project_name" --recover-stopped-upgrade >/dev/null
  ./scripts/ops/smoke-test.sh >/dev/null
  ./scripts/ops/doctor.sh >/dev/null
)
refresh_base_url
rm -f "$cookie_jar"
status="$(curl --silent --show-error --output "$response_body" --write-out '%{http_code}' \
  --cookie-jar "$cookie_jar" --header 'Content-Type: application/json' \
  --data "$(jq -cn --arg password "$admin_password" '{username:"restore_admin",password:$password}')" \
  "$base_url/api/v1/auth/login")"
[[ "$status" == 200 ]] || { echo "Administrator could not sign in after stopped-upgrade recovery." >&2; exit 1; }
curl --silent --show-error --fail --cookie "$cookie_jar" "$base_url/api/v1/connections" --output "$response_body"
jq -e '(.data | length) == 1 and .data[0].name == "retained encrypted credential" and .data[0].credential_configured == true' "$response_body" >/dev/null || {
  echo "Stopped-upgrade recovery did not retain encrypted connection state." >&2
  exit 1
}

# Force a post-start smoke failure without adding a production failpoint. The
# restore EXIT state machine must leave every runtime service stopped.
cp "$extracted_pack/scripts/ops/smoke-test.sh" "$temporary_root/smoke-test.sh"
printf '#!/usr/bin/env bash\nexit 91\n' > "$extracted_pack/scripts/ops/smoke-test.sh"
chmod +x "$extracted_pack/scripts/ops/smoke-test.sh"
failure_safety="$temporary_root/failure-safety"
mkdir "$failure_safety"
set +e
(
  cd "$extracted_pack"
  COMPOSE_PROJECT_NAME="$project_name" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" \
  BLACKBEAR_VERSION="$image_version" BLACKBEAR_WEB_PORT=0 \
    ./scripts/ops/restore.sh "$backup_dir" "$failure_safety" "--confirm-project=$project_name"
) >/dev/null 2>&1
restore_failure_status=$?
set -e
mv "$temporary_root/smoke-test.sh" "$extracted_pack/scripts/ops/smoke-test.sh"
chmod +x "$extracted_pack/scripts/ops/smoke-test.sh"
[[ "$restore_failure_status" == 91 ]] || { echo "Forced post-start restore failure returned $restore_failure_status." >&2; exit 1; }
[[ -f "$(find "$failure_safety" -mindepth 2 -maxdepth 2 -name COMPLETE -print -quit)" ]] || { echo "Failed restore did not create a safety backup." >&2; exit 1; }
[[ -z "$(compose ps --services --status running | grep -E '^(blackbear-web|blackbear-node|clickhouse)$' || true)" ]] || {
  echo "Failed restore left a runtime service running." >&2
  exit 1
}

echo "Extracted release backup, restore, and upgrade acceptance passed."

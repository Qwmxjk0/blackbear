#!/usr/bin/env bash
# Stop-the-world volume backup. This trades a short maintenance window for a
# consistent SQLite + ClickHouse snapshot. It does not delete source data.
set -Eeuo pipefail
umask 077

repo_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_dir"
leave_stopped=false
if [[ "${1:-}" == "--leave-stopped" ]]; then
  leave_stopped=true
  shift
fi
[[ "${1:-}" != --* && $# -eq 1 ]] || {
  echo "Usage: $0 [--leave-stopped] /absolute/backup/directory" >&2
  exit 64
}
backup_root="$1"
[[ "$backup_root" = /* ]] || { echo "Backup directory must be an absolute path." >&2; exit 64; }
mkdir -p "$backup_root"
backup_root="$(cd "$backup_root" && pwd)"
timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
final_backup_dir="$backup_root/blackbear-$timestamp"
backup_dir="$backup_root/.blackbear-$timestamp.incomplete"
[[ ! -e "$final_backup_dir" && ! -e "$backup_dir" ]] || {
  echo "Backup destination already exists for timestamp $timestamp." >&2
  exit 1
}
./scripts/ops/preflight.sh
mkdir -m 0700 "$backup_dir"

# `name: blackbear` is the default in compose.yaml. Operators who set
# COMPOSE_PROJECT_NAME must export the same value when backing up.
project="${COMPOSE_PROJECT_NAME:-blackbear}"
volume_id() {
  docker volume ls --filter "label=com.docker.compose.project=$project" \
    --filter "label=com.docker.compose.volume=$1" --quiet | head -n 1
}

control_volume="$(volume_id blackbear_control)"
outbox_volume="$(volume_id blackbear_outbox)"
exports_volume="$(volume_id blackbear_exports)"
clickhouse_volume="$(volume_id blackbear_clickhouse)"
credential_volume="$(volume_id blackbear_credentials)"
config_volume="$(volume_id blackbear_config)"
for volume in "$control_volume" "$outbox_volume" "$exports_volume" "$clickhouse_volume" "$credential_volume" "$config_volume"; do
  [[ -n "$volume" ]] || { echo "Expected Blackbear volume not found." >&2; exit 1; }
done

read_setting() {
  local name="$1" value
  value="${!name:-}"
  if [[ -z "$value" && -f .env ]]; then
    value="$(sed -n -E "s/^[[:space:]]*${name}[[:space:]]*=[[:space:]]*//p" .env | head -n 1)"
  fi
  printf '%s' "$value"
}

configured_clickhouse_reference="$(read_setting CLICKHOUSE_IMAGE)"
configured_clickhouse_reference="${configured_clickhouse_reference:-clickhouse/clickhouse-server:25.8@sha256:4d1c9bb8b6a62f47a5217931ce04f1274938fecb39d733d918de4cd38b421b25}"
configured_node_repository="$(read_setting BLACKBEAR_NODE_IMAGE)"
configured_node_repository="${configured_node_repository:-ghcr.io/qwmxjk0/blackbear-node}"
configured_node_version="$(read_setting BLACKBEAR_VERSION)"
[[ -n "$configured_node_version" ]] || { echo "BLACKBEAR_VERSION is required for a qualified backup." >&2; exit 1; }
configured_node_reference="${configured_node_repository}:${configured_node_version}"
config_file="$(read_setting BLACKBEAR_CONFIG_FILE)"
config_file="${config_file:-./config/blackbear.toml}"
[[ "$config_file" = /* ]] || config_file="$repo_dir/$config_file"
configured_clickhouse_image_id="$(docker image inspect --format '{{.Id}}' "$configured_clickhouse_reference" 2>/dev/null || true)"
configured_node_image_id="$(docker image inspect --format '{{.Id}}' "$configured_node_reference" 2>/dev/null || true)"
[[ "$configured_clickhouse_image_id" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "Configured ClickHouse image is not available locally; pull/start it before backup." >&2; exit 1; }
[[ "$configured_node_image_id" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "Configured Blackbear Node image is not available locally; pull/start it before backup." >&2; exit 1; }

clickhouse_container="$(docker compose ps --all --quiet clickhouse | head -n 1)"
[[ -n "$clickhouse_container" ]] || { echo "ClickHouse container is required for a qualified backup." >&2; exit 1; }
[[ "$(docker inspect --format '{{.State.Running}}' "$clickhouse_container")" == true ]] || {
  echo "ClickHouse must be running so its compatibility metadata can be recorded." >&2
  exit 1
}
clickhouse_image_id="$(docker inspect --format '{{.Image}}' "$clickhouse_container")"
[[ "$clickhouse_image_id" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "Invalid ClickHouse image ID." >&2; exit 1; }
[[ "$clickhouse_image_id" == "$configured_clickhouse_image_id" ]] || {
  echo "Running ClickHouse does not match the configured image; synchronize the deployment before backup." >&2
  exit 1
}
node_container="$(docker compose ps --all --quiet blackbear-node | head -n 1)"
[[ -n "$node_container" && "$(docker inspect --format '{{.State.Running}}' "$node_container")" == true ]] || {
  echo "Blackbear Node must be running for a qualified backup." >&2
  exit 1
}
[[ "$(docker inspect --format '{{.State.Health.Status}}' "$node_container" 2>/dev/null || true)" == healthy ]] || {
  echo "Blackbear Node must be healthy for a qualified backup." >&2
  exit 1
}
docker exec "$node_container" blackbear-node --healthcheck >/dev/null 2>&1 || {
  echo "Blackbear Node readiness check failed; backup did not enter maintenance." >&2
  exit 1
}
node_image_id="$(docker inspect --format '{{.Image}}' "$node_container")"
[[ "$node_image_id" == "$configured_node_image_id" ]] || {
  echo "Running Blackbear Node does not match the configured image; synchronize the deployment before backup." >&2
  exit 1
}
clickhouse_server_version="$(docker compose exec -T clickhouse sh -ec 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT version()"')"
clickhouse_schema_version="$(docker compose exec -T clickhouse sh -ec 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT max(version) FROM blackbear.blackbear_schema_migrations"')"
[[ "$clickhouse_server_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "ClickHouse server version is unavailable." >&2; exit 1; }
[[ "$clickhouse_schema_version" =~ ^[0-9]+$ ]] || { echo "ClickHouse schema version is unavailable." >&2; exit 1; }

credential_key_directory="${BLACKBEAR_CREDENTIAL_KEY_DIRECTORY:-}"
if [[ -z "$credential_key_directory" && -f .env ]]; then
  credential_key_directory="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CREDENTIAL_KEY_DIRECTORY[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
credential_key_directory="${credential_key_directory:-./secrets/credentials}"
[[ "$credential_key_directory" = /* ]] || credential_key_directory="$repo_dir/$credential_key_directory"
credential_key_ids=()
while IFS= read -r key_path; do
  [[ -f "$key_path" && ! -L "$key_path" ]] || continue
  key_name="${key_path##*/}"
  credential_key_ids+=("${key_name%.key}")
done < <(find "$credential_key_directory" -maxdepth 1 -type f -name '*.key' -print | LC_ALL=C sort)
[[ ${#credential_key_ids[@]} -gt 0 ]] || { echo "Credential key inventory is empty." >&2; exit 1; }
credential_key_inventory="$(IFS=,; echo "${credential_key_ids[*]}")"
credential_active_key_id="${BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID:-}"
if [[ -z "$credential_active_key_id" && -f .env ]]; then
  credential_active_key_id="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
credential_active_key_id="${credential_active_key_id:-primary}"

# The host keyring is the recovery source while the derived volume is what the
# running Node actually consumes. A COMPLETE backup is valid only when they are
# byte-for-byte synchronized; comparison output is suppressed to avoid leaking
# secret material.
helper_image="${BLACKBEAR_BACKUP_HELPER_IMAGE:-alpine:3.21@sha256:48b0309ca019d89d40f670aa1bc06e426dc0931948452e8491e3d65087abc07d}"
docker run --rm --network none --user 0:0 \
  -v "$config_file:/source-config:ro" -v "$config_volume:/derived-config:ro" \
  "$helper_image" sh -ec '
    [ -f /source-config ] && [ ! -L /source-config ]
    [ -f /derived-config/blackbear.toml ] && [ ! -L /derived-config/blackbear.toml ]
    [ "$(find /derived-config -mindepth 1 -maxdepth 1 | wc -l)" -eq 1 ]
    cmp -s /source-config /derived-config/blackbear.toml
  ' || {
    echo "Host configuration does not match the derived runtime configuration; run start.sh to synchronize it before backup." >&2
    exit 1
  }
docker run --rm --network none --user 0:0 \
  -v "$credential_key_directory:/source:ro" -v "$credential_volume:/derived:ro" \
  "$helper_image" sh -ec '
    source_count=0
    for source_key in /source/*.key; do
      [ -f "$source_key" ] && [ ! -L "$source_key" ] || continue
      source_count=$((source_count + 1))
      key_name=${source_key##*/}
      [ -f "/derived/$key_name" ] && [ ! -L "/derived/$key_name" ] || exit 21
      cmp -s "$source_key" "/derived/$key_name" || exit 22
    done
    derived_count=0
    for derived_key in /derived/*.key; do
      [ -f "$derived_key" ] && [ ! -L "$derived_key" ] || continue
      derived_count=$((derived_count + 1))
      key_name=${derived_key##*/}
      [ -f "/source/$key_name" ] && [ ! -L "/source/$key_name" ] || exit 23
    done
    [ "$source_count" -eq "$derived_count" ] && [ "$source_count" -ge 1 ]
  ' || {
    echo "Host credential keyring does not match the derived runtime keyring; run start.sh to synchronize it before backup." >&2
    exit 1
  }

was_running=()
was_running_containers=()
for service in clickhouse blackbear-node blackbear-web; do
  service_container="$(docker compose ps --all --quiet "$service" | head -n 1)"
  if [[ -n "$service_container" && "$(docker inspect --format '{{.State.Running}}' "$service_container" 2>/dev/null || true)" == true ]]; then
    was_running+=("$service")
    was_running_containers+=("$service_container")
  fi
done
runtime_stop_started=false
backup_complete=false
finish() {
  local original_status=$?
  local restart_status=0
  trap - EXIT
  if [[ "$runtime_stop_started" == true && "$leave_stopped" != true && ${#was_running[@]} -gt 0 ]]; then
    # Restart the exact containers that entered maintenance. Compose start can
    # also start an exited initializer whose one-shot private source no longer
    # exists, or resolve changed tags/environment after the backup boundary.
    if docker start "${was_running_containers[@]}" >/dev/null; then
      restart_ready=false
      for _attempt in {1..180}; do
        restart_ready=true
        for service_container in "${was_running_containers[@]}"; do
          if [[ -z "$service_container" || "$(docker inspect --format '{{.State.Running}}' "$service_container" 2>/dev/null || true)" != true ]]; then
            restart_ready=false
            break
          fi
          service_health="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$service_container" 2>/dev/null || true)"
          if [[ -n "$service_health" && "$service_health" != healthy ]]; then
            restart_ready=false
            break
          fi
        done
        [[ "$restart_ready" == true ]] && break
        sleep 1
      done
      [[ "$restart_ready" == true ]] || restart_status=1
    else
      restart_status=$?
    fi
  fi
  if [[ "$backup_complete" != true && -d "$backup_dir" ]]; then
    echo "Incomplete backup retained for diagnosis: $backup_dir" >&2
  fi
  if (( original_status == 0 && restart_status != 0 )); then
    original_status=$restart_status
  fi
  exit "$original_status"
}
trap finish EXIT
runtime_stop_started=true
docker compose stop blackbear-web blackbear-node clickhouse

archive_volume() {
  local volume="$1" name="$2"
  docker run --rm --network none --user 0:0 -v "$volume:/source:ro" -v "$backup_dir:/backup" "$helper_image" \
    sh -ec "tar -C /source -czf '/backup/$name.tar.gz' . && chmod 0600 '/backup/$name.tar.gz'"
}
archive_volume "$control_volume" control
archive_volume "$outbox_volume" outbox
archive_volume "$exports_volume" exports
archive_volume "$clickhouse_volume" clickhouse
blackbear_version="${BLACKBEAR_VERSION:-}"
if [[ -z "$blackbear_version" && -f .env ]]; then
  blackbear_version="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_VERSION[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
blackbear_version="${blackbear_version:-source-checkout}"
printf 'format_version=3\ncreated_at_utc=%s\ncompose_project=%s\nblackbear_version=%s\nclickhouse_image_reference=%s\nclickhouse_image_id=%s\nnode_image_reference=%s\nnode_image_id=%s\nclickhouse_server_version=%s\nclickhouse_schema_version=%s\ncredential_key_ids=%s\ncredential_active_key_id=%s\n' \
  "$timestamp" "$project" "$blackbear_version" "$configured_clickhouse_reference" \
  "$clickhouse_image_id" "$configured_node_reference" "$node_image_id" "$clickhouse_server_version" "$clickhouse_schema_version" \
  "$credential_key_inventory" "$credential_active_key_id" > "$backup_dir/manifest.env"
chmod 0600 "$backup_dir/manifest.env"
if command -v sha256sum >/dev/null; then
  (cd "$backup_dir" && sha256sum control.tar.gz outbox.tar.gz exports.tar.gz clickhouse.tar.gz manifest.env > SHA256SUMS)
elif command -v shasum >/dev/null; then
  (cd "$backup_dir" && shasum -a 256 control.tar.gz outbox.tar.gz exports.tar.gz clickhouse.tar.gz manifest.env > SHA256SUMS)
else
  echo "A SHA-256 tool is required (sha256sum or shasum)." >&2
  exit 1
fi
chmod 0600 "$backup_dir/SHA256SUMS"
printf 'complete\n' > "$backup_dir/COMPLETE"
chmod 0600 "$backup_dir/COMPLETE"
mv "$backup_dir" "$final_backup_dir"
backup_dir="$final_backup_dir"
backup_complete=true
echo "Backup completed: $final_backup_dir"

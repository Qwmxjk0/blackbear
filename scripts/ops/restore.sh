#!/usr/bin/env bash
# Destructive, confirmed restore of a complete stop-the-world backup. A safety
# backup of the current volumes is mandatory before replacement.
set -Eeuo pipefail
umask 077

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repository_root"

backup_dir="${1:-}"
safety_backup_root="${2:-}"
confirmation="${3:-}"
recovery_mode="${4:-}"
project="${COMPOSE_PROJECT_NAME:-blackbear}"
usage="Usage: $0 /absolute/blackbear-backup /absolute/pre-restore-backups --confirm-project=$project [--recover-stopped-upgrade]"
[[ -n "$backup_dir" && -n "$safety_backup_root" && -n "$confirmation" ]] || { echo "$usage" >&2; exit 64; }
[[ "$backup_dir" = /* && "$safety_backup_root" = /* ]] || { echo "Both paths must be absolute." >&2; exit 64; }
[[ "$confirmation" == "--confirm-project=$project" ]] || {
  echo "Confirmation must exactly match --confirm-project=$project" >&2
  exit 64
}
[[ -z "$recovery_mode" || "$recovery_mode" == "--recover-stopped-upgrade" ]] || {
  echo "$usage" >&2
  exit 64
}
backup_dir="$(cd "$backup_dir" && pwd)"
mkdir -p "$safety_backup_root"
safety_backup_root="$(cd "$safety_backup_root" && pwd)"
[[ "$backup_dir" != "$safety_backup_root" ]] || { echo "Restore source and safety-backup root must differ." >&2; exit 64; }

for file in COMPLETE SHA256SUMS manifest.env control.tar.gz outbox.tar.gz exports.tar.gz clickhouse.tar.gz; do
  [[ -f "$backup_dir/$file" && ! -L "$backup_dir/$file" ]] || {
    echo "Restore source is incomplete: missing regular $file" >&2
    exit 1
  }
done
[[ "$(tr -d '\r\n' < "$backup_dir/COMPLETE")" == complete ]] || {
  echo "Restore source does not have a valid completion marker." >&2
  exit 1
}

if command -v sha256sum >/dev/null; then
  (cd "$backup_dir" && sha256sum -c SHA256SUMS)
elif command -v shasum >/dev/null; then
  (cd "$backup_dir" && shasum -a 256 -c SHA256SUMS)
else
  echo "A SHA-256 tool is required (sha256sum or shasum)." >&2
  exit 1
fi

manifest_value() {
  sed -n -E "s/^$1=//p" "$backup_dir/manifest.env" | head -n 1
}
[[ "$(manifest_value format_version)" == 3 ]] || { echo "Unsupported backup format." >&2; exit 1; }
[[ "$(manifest_value compose_project)" == "$project" ]] || {
  echo "Backup belongs to a different Compose project." >&2
  exit 1
}
backup_version="$(manifest_value blackbear_version)"
current_version="${BLACKBEAR_VERSION:-}"
if [[ -z "$current_version" && -f .env ]]; then
  current_version="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_VERSION[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
current_version="${current_version:-source-checkout}"
[[ "$backup_version" == "$current_version" ]] || {
  echo "Backup version $backup_version does not match this release pack ($current_version). Use the matching release pack before restoring." >&2
  exit 1
}
backup_clickhouse_image_reference="$(manifest_value clickhouse_image_reference)"
backup_clickhouse_image_id="$(manifest_value clickhouse_image_id)"
backup_node_image_reference="$(manifest_value node_image_reference)"
backup_node_image_id="$(manifest_value node_image_id)"
backup_clickhouse_server_version="$(manifest_value clickhouse_server_version)"
backup_clickhouse_schema_version="$(manifest_value clickhouse_schema_version)"
backup_credential_key_ids="$(manifest_value credential_key_ids)"
backup_credential_active_key_id="$(manifest_value credential_active_key_id)"
[[ "$backup_clickhouse_image_reference" =~ ^[^[:space:]]+$ ]] || { echo "Invalid ClickHouse image reference in manifest." >&2; exit 1; }
[[ "$backup_clickhouse_image_id" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "Invalid ClickHouse image ID in manifest." >&2; exit 1; }
[[ "$backup_node_image_reference" =~ ^[^[:space:]]+$ ]] || { echo "Invalid Blackbear Node image reference in manifest." >&2; exit 1; }
[[ "$backup_node_image_id" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "Invalid Blackbear Node image ID in manifest." >&2; exit 1; }
[[ "$backup_clickhouse_server_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "Invalid ClickHouse server version in manifest." >&2; exit 1; }
[[ "$backup_clickhouse_schema_version" =~ ^[0-9]+$ ]] || { echo "Invalid ClickHouse schema version in manifest." >&2; exit 1; }
[[ "$backup_credential_key_ids" =~ ^[A-Za-z0-9_-]{1,32}(,[A-Za-z0-9_-]{1,32})*$ ]] || { echo "Invalid credential key inventory in manifest." >&2; exit 1; }
[[ "$backup_credential_active_key_id" =~ ^[A-Za-z0-9_-]{1,32}$ ]] || { echo "Invalid active key ID in manifest." >&2; exit 1; }

for archive in control outbox exports clickhouse; do
  tar -tzf "$backup_dir/$archive.tar.gz" | awk '
    /^\// || /(^|\/)\.\.($|\/)/ { bad=1 }
    END { exit bad }
  ' || { echo "Unsafe path found in $archive archive." >&2; exit 1; }
done

./scripts/ops/preflight.sh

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
  [[ -n "$volume" ]] || { echo "Expected Blackbear target volume not found." >&2; exit 1; }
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
[[ -n "$configured_node_version" ]] || { echo "BLACKBEAR_VERSION is required for restore." >&2; exit 1; }
configured_node_reference="${configured_node_repository}:${configured_node_version}"
configured_clickhouse_image_id="$(docker image inspect --format '{{.Id}}' "$configured_clickhouse_reference" 2>/dev/null || true)"
configured_node_image_id="$(docker image inspect --format '{{.Id}}' "$configured_node_reference" 2>/dev/null || true)"
[[ "$configured_clickhouse_image_id" == "$backup_clickhouse_image_id" ]] || {
  echo "Configured ClickHouse image does not match the backup; target volumes were not changed." >&2
  exit 1
}
[[ "$configured_node_image_id" == "$backup_node_image_id" ]] || {
  echo "Configured Blackbear Node image does not match the backup; target volumes were not changed." >&2
  exit 1
}
credential_key_directory="${BLACKBEAR_CREDENTIAL_KEY_DIRECTORY:-}"
if [[ -z "$credential_key_directory" && -f .env ]]; then
  credential_key_directory="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CREDENTIAL_KEY_DIRECTORY[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
credential_key_directory="${credential_key_directory:-./secrets/credentials}"
[[ "$credential_key_directory" = /* ]] || credential_key_directory="$repository_root/$credential_key_directory"
config_file="$(read_setting BLACKBEAR_CONFIG_FILE)"
config_file="${config_file:-./config/blackbear.toml}"
[[ "$config_file" = /* ]] || config_file="$repository_root/$config_file"
IFS=',' read -r -a required_key_ids <<< "$backup_credential_key_ids"
for key_id in "${required_key_ids[@]}"; do
  key_path="$credential_key_directory/$key_id.key"
  [[ -f "$key_path" && ! -L "$key_path" ]] || {
    echo "Backup requires credential key ID $key_id; target volumes were not changed." >&2
    exit 1
  }
done

# Restore compatibility must be checked against the exact configuration and
# keyring used by the running Node. Reject drift before maintenance and before
# creating any disposable validation copy.
helper_image="${BLACKBEAR_BACKUP_HELPER_IMAGE:-alpine:3.21@sha256:48b0309ca019d89d40f670aa1bc06e426dc0931948452e8491e3d65087abc07d}"
docker run --rm --network none --user 0:0 \
  -v "$config_file:/source-config:ro" -v "$config_volume:/derived-config:ro" \
  "$helper_image" sh -ec '
    [ -f /source-config ] && [ ! -L /source-config ]
    [ -f /derived-config/blackbear.toml ] && [ ! -L /derived-config/blackbear.toml ]
    [ "$(find /derived-config -mindepth 1 -maxdepth 1 | wc -l)" -eq 1 ]
    cmp -s /source-config /derived-config/blackbear.toml
  ' || {
    echo "Host configuration does not match the derived runtime configuration; run start.sh to synchronize it before restore." >&2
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
    echo "Host credential keyring does not match the derived runtime keyring; run start.sh to synchronize it before restore." >&2
    exit 1
  }

# Validate the archived control store against the current release binary and
# current keyring before clearing any target volume. Every validation volume is
# disposable and every validation container has networking disabled.
validation_volume="blackbear-restore-validation-control-$$"
validation_config_volume="blackbear-restore-validation-config-$$"
validation_credential_volume="blackbear-restore-validation-credentials-$$"
validation_container="blackbear-restore-validation-$$"
validation_resources_created=false
maintenance_started=false
destructive_started=false
target_start_attempted=false
restore_succeeded=false
cleanup_restore() {
  local original_status=$?
  trap - EXIT
  docker rm --force "$validation_container" >/dev/null 2>&1 || true
  docker volume rm "$validation_volume" >/dev/null 2>&1 || true
  docker volume rm "$validation_config_volume" >/dev/null 2>&1 || true
  docker volume rm "$validation_credential_volume" >/dev/null 2>&1 || true
  if [[ "$maintenance_started" == true && "$restore_succeeded" != true ]]; then
    if ! docker compose stop blackbear-web blackbear-node clickhouse >/dev/null 2>&1; then
      echo "CRITICAL: failed to stop an incomplete restore. Run: docker compose stop blackbear-web blackbear-node clickhouse" >&2
    fi
    echo "Restore did not complete. Runtime services are intentionally stopped. Inspect the safety backup under $safety_backup_root before choosing a recovery source." >&2
  fi
  exit "$original_status"
}
trap cleanup_restore EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
docker volume create "$validation_volume" >/dev/null
docker volume create "$validation_config_volume" >/dev/null
docker volume create "$validation_credential_volume" >/dev/null
validation_resources_created=true
docker run --rm --network none --user 0:0 -v "$validation_volume:/target" -v "$backup_dir:/backup:ro" "$helper_image" \
  sh -ec "tar -C /target -xzf /backup/control.tar.gz"
docker compose run --rm --no-deps \
  --volume "$validation_config_volume:/config-volume" \
  --volume "$validation_credential_volume:/credential-volume" \
  blackbear-credential-init >/dev/null
active_key_id="${BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID:-}"
if [[ -z "$active_key_id" && -f .env ]]; then
  active_key_id="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
active_key_id="${active_key_id:-primary}"
docker run --detach --name "$validation_container" --network none --read-only \
  --tmpfs /tmp:mode=1777,size=64m \
  --volume "$validation_volume:/var/lib/blackbear/control" \
  --volume "$validation_config_volume:/run/blackbear-config:ro" \
  --volume "$validation_credential_volume:/run/secrets/blackbear-credentials:ro" \
  --env BLACKBEAR_CONFIG=/run/blackbear-config/blackbear.toml \
  --env BLACKBEAR_BIND_ADDRESS=127.0.0.1:3000 \
  --env BLACKBEAR_CONTROL_DATABASE=/var/lib/blackbear/control/blackbear.db \
  --env BLACKBEAR_OUTBOX_DIRECTORY=/tmp/outbox \
  --env BLACKBEAR_EXPORT_DIRECTORY=/tmp/exports \
  --env BLACKBEAR_TELEMETRY_MODE=memory \
  --env BLACKBEAR_CREDENTIAL_KEY_DIRECTORY=/run/secrets/blackbear-credentials \
  --env BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID="$active_key_id" \
  "$configured_node_image_id" >/dev/null
archive_compatible=false
for _attempt in {1..30}; do
  if docker exec "$validation_container" blackbear-node --healthcheck >/dev/null 2>&1; then
    archive_compatible=true
    break
  fi
  [[ "$(docker inspect --format '{{.State.Running}}' "$validation_container" 2>/dev/null || true)" == true ]] || break
  sleep 1
done
[[ "$archive_compatible" == true ]] || {
  echo "Archived control state is incompatible with this release or credential keyring; target volumes were not changed." >&2
  exit 1
}
docker rm --force "$validation_container" >/dev/null 2>&1 || true
docker volume rm "$validation_volume" >/dev/null 2>&1 || true
docker volume rm "$validation_config_volume" >/dev/null 2>&1 || true
docker volume rm "$validation_credential_volume" >/dev/null 2>&1 || true
validation_resources_created=false

maintenance_started=true
if [[ "$recovery_mode" == "--recover-stopped-upgrade" ]]; then
  if docker compose ps --services --status running | grep -Eq '^(blackbear-web|blackbear-node|clickhouse)$'; then
    echo "Stopped-upgrade recovery requires Web, Node, and ClickHouse to already be stopped." >&2
    exit 1
  fi
  echo "Confirmed stopped-upgrade recovery; the supplied pre-upgrade backup is the rollback point, so no backup of the incomplete target is created."
else
  echo "Creating mandatory safety backup before replacing project $project."
  ./scripts/ops/backup.sh --leave-stopped "$safety_backup_root"
fi
if docker compose ps --services --status running | grep -Eq '^(blackbear-web|blackbear-node|clickhouse)$'; then
  echo "Runtime service restarted during restore maintenance." >&2
  exit 1
fi
destructive_started=true

restore_volume() {
  local volume="$1" archive="$2"
  docker run --rm --network none --user 0:0 -v "$volume:/target" -v "$backup_dir:/backup:ro" "$helper_image" \
    sh -ec "find /target -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +; tar -C /target -xzf '/backup/$archive.tar.gz'; sync"
}

restore_volume "$control_volume" control
restore_volume "$outbox_volume" outbox
restore_volume "$exports_volume" exports
restore_volume "$clickhouse_volume" clickhouse

target_start_attempted=true
./scripts/ops/start.sh
if [[ "$recovery_mode" == "--recover-stopped-upgrade" ]]; then
  echo "Recovered matching pre-upgrade images and volumes; run the matching old release smoke test before resuming upgrade work."
else
  ./scripts/ops/smoke-test.sh
  ./scripts/ops/doctor.sh
fi
restore_succeeded=true
echo "Restore completed for project $project from $backup_dir."

#!/usr/bin/env bash
# Validates configuration, refreshes the owner-only config and credential
# volumes, and recreates Node so every approved change takes effect.
set -Eeuo pipefail

repo_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_dir"

./scripts/ops/preflight.sh

config_file="${BLACKBEAR_CONFIG_FILE:-}"
if [[ -z "$config_file" && -f .env ]]; then
  config_file="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CONFIG_FILE[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
config_file="${config_file:-./config/blackbear.toml}"
[[ "$config_file" = /* ]] || config_file="$repo_dir/$config_file"
credential_key_directory="${BLACKBEAR_CREDENTIAL_KEY_DIRECTORY:-}"
if [[ -z "$credential_key_directory" && -f .env ]]; then
  credential_key_directory="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CREDENTIAL_KEY_DIRECTORY[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
credential_key_directory="${credential_key_directory:-./secrets/credentials}"
[[ "$credential_key_directory" = /* ]] || credential_key_directory="$repo_dir/$credential_key_directory"

# Snapshot the owner-managed candidate once. Every validation and the eventual
# volume refresh below uses these exact private bytes, so a concurrent edit of
# the host files is deferred to the next start instead of bypassing validation.
command -v openssl >/dev/null || { echo "openssl is required" >&2; exit 1; }
candidate_stage="$(mktemp -d "${TMPDIR:-/tmp}/blackbear-start-candidate.XXXXXX")"
last_good_stopped=false
last_good_container=""
cleanup_start() {
  local original_rc=$?
  trap - EXIT INT TERM
  if [[ "$last_good_stopped" == true ]]; then
    if [[ -z "$last_good_container" ]] || ! docker start "$last_good_container" >/dev/null; then
      echo "CRITICAL: candidate validation failed and the last-good Node could not be restarted." >&2
    fi
  fi
  chmod -R u+rwX "$candidate_stage" >/dev/null 2>&1 || true
  rm -rf -- "$candidate_stage"
  exit "$original_rc"
}
trap cleanup_start EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
chmod 0700 "$candidate_stage"
mkdir "$candidate_stage/credentials"
chmod 0700 "$candidate_stage/credentials"
[[ -f "$config_file" && ! -L "$config_file" ]] || { echo "Config source changed after preflight." >&2; exit 1; }
dd if="$config_file" of="$candidate_stage/blackbear.toml" bs=1048577 count=1 2>/dev/null
(( $(wc -c < "$candidate_stage/blackbear.toml") <= 1048576 )) || { echo "Config source changed or exceeds 1 MiB." >&2; exit 1; }
chmod 0600 "$candidate_stage/blackbear.toml"
for source_key in "$credential_key_directory"/*; do
  [[ -e "$source_key" ]] || continue
  key_name="${source_key##*/}"
  [[ -f "$source_key" && ! -L "$source_key" && "$key_name" =~ ^[A-Za-z0-9_-]{1,32}\.key$ ]] || {
    echo "Invalid credential key filename: $key_name" >&2
    exit 1
  }
  dd if="$source_key" of="$candidate_stage/credentials/$key_name" bs=257 count=1 2>/dev/null
  (( $(wc -c < "$candidate_stage/credentials/$key_name") <= 256 )) || { echo "Credential key changed or exceeds 256 bytes: $key_name" >&2; exit 1; }
  chmod 0400 "$candidate_stage/credentials/$key_name"
done

candidate_digest() {
  local manifest key_path key_name file_digest
  file_digest="$(openssl dgst -sha256 "$candidate_stage/blackbear.toml" | awk '{print $NF}')"
  manifest="config:$file_digest"
  for key_path in "$candidate_stage"/credentials/*.key; do
    [[ -f "$key_path" ]] || continue
    key_name="${key_path##*/}"
    file_digest="$(openssl dgst -sha256 "$key_path" | awk '{print $NF}')"
    manifest+=$'\n'"key:$key_name:$file_digest"
  done
  for key_path in "$candidate_stage/resolved-compose.yaml" "$candidate_stage/pinned-images.yaml"; do
    [[ -f "$key_path" ]] || continue
    key_name="${key_path##*/}"
    file_digest="$(openssl dgst -sha256 "$key_path" | awk '{print $NF}')"
    manifest+=$'\n'"compose:$key_name:$file_digest"
  done
  printf '%s' "$manifest" | openssl dgst -sha256 | awk '{print $NF}'
}
verify_candidate_stage() {
  [[ "$(candidate_digest)" == "$candidate_stage_digest" ]] || {
    echo "The private staged config/key candidate changed during validation; live volumes were not changed." >&2
    return 1
  }
}

export BLACKBEAR_CONFIG_FILE="$candidate_stage/blackbear.toml"
export BLACKBEAR_CREDENTIAL_KEY_DIRECTORY="$candidate_stage/credentials"
config_file="$BLACKBEAR_CONFIG_FILE"
active_credential_key_id="${BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID:-}"
if [[ -z "$active_credential_key_id" && -f .env ]]; then
  active_credential_key_id="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
export BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID="${active_credential_key_id:-primary}"

# Resolve Compose only once into a private file. It freezes .env, Compose-file,
# resource, TLS, key-ID, and image inputs for every remaining operation.
resolved_compose="$candidate_stage/resolved-compose.yaml"
docker compose config > "$resolved_compose"
chmod 0600 "$resolved_compose"
export COMPOSE_DISABLE_ENV_FILE=1
export COMPOSE_FILE="$resolved_compose"

resolve_service_image() {
  local service="$1"
  docker compose config | awk -v target="  $service:" '
    $0 == target { in_service = 1; next }
    in_service && $0 ~ /^    image: / { sub(/^    image: /, ""); print; exit }
    in_service && $0 ~ /^  [^ ]/ { exit }
  '
}

# Build or obtain the images named by the frozen candidate, then pin both
# services to immutable local image IDs before validation and cutover.
docker compose build --quiet blackbear-node blackbear-web >/dev/null
configured_node_image="$(resolve_service_image blackbear-node)"
configured_web_image="$(resolve_service_image blackbear-web)"
[[ -n "$configured_node_image" && -n "$configured_web_image" ]] || { echo "Could not resolve Blackbear images." >&2; exit 1; }
if ! docker image inspect "$configured_node_image" >/dev/null 2>&1; then
  docker compose pull blackbear-node >/dev/null
fi
if ! docker image inspect "$configured_web_image" >/dev/null 2>&1; then
  docker compose pull blackbear-web >/dev/null
fi
node_image="$(docker image inspect --format '{{.Id}}' "$configured_node_image")"
web_image="$(docker image inspect --format '{{.Id}}' "$configured_web_image")"
[[ "$node_image" =~ ^sha256:[0-9a-f]{64}$ && "$web_image" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "Could not pin exact Blackbear image IDs." >&2; exit 1; }
pinned_compose="$candidate_stage/pinned-images.yaml"
cat > "$pinned_compose" <<YAML
services:
  blackbear-node:
    image: "$node_image"
  blackbear-web:
    image: "$web_image"
YAML
chmod 0600 "$pinned_compose"
export COMPOSE_FILE="$resolved_compose:$pinned_compose"
candidate_stage_digest="$(candidate_digest)"
verify_candidate_stage
./scripts/ops/validate-candidate.sh "$node_image" "$config_file"

# Close the snapshot-to-cutover race. Invalid candidates fail above without an
# interruption. For an existing runtime, stop the sole control-store writer,
# re-snapshot/revalidate the frozen state, then keep it stopped through init.
node_container="$(docker compose ps --all --quiet blackbear-node | head -n 1)"
if [[ -n "$node_container" && "$(docker inspect --format '{{.State.Running}}' "$node_container" 2>/dev/null || true)" == true ]]; then
  last_good_container="$node_container"
  last_good_stopped=true
  docker compose stop blackbear-node >/dev/null
  verify_candidate_stage
  ./scripts/ops/validate-candidate.sh "$node_image" "$config_file"
fi

# From this point, a failure may have changed a derived volume. Do not restart
# an old process against partially refreshed state; leave it stopped for repair.
verify_candidate_stage
last_good_stopped=false

docker compose run --rm --no-deps blackbear-credential-init
docker compose up -d clickhouse
docker compose up -d --no-build --force-recreate --wait --wait-timeout 180 blackbear-node blackbear-web

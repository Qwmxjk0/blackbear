#!/usr/bin/env bash
# Validate host config/key candidates against a disposable control-store clone.
# This script never writes a live Blackbear volume and never enables networking.
set -Eeuo pipefail
umask 077

repo_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_dir"

node_image="${1:-}"
config_file="${2:-}"
[[ -n "$node_image" && "$config_file" = /* ]] || {
  echo "Usage: $0 <exact-node-image> /absolute/blackbear.toml" >&2
  exit 64
}
node_image_id="$(docker image inspect --format '{{.Id}}' "$node_image" 2>/dev/null || true)"
[[ "$node_image_id" =~ ^sha256:[0-9a-f]{64}$ ]] || {
  echo "Candidate Node image is not available as one exact local image." >&2
  exit 1
}
configured_node_image="$(docker compose config | awk '
  $0 == "  blackbear-node:" { in_node = 1; next }
  in_node && $0 ~ /^    image: / { sub(/^    image: /, ""); print; exit }
  in_node && $0 ~ /^  [^ ]/ { exit }
')"
if [[ -z "$configured_node_image" ]]; then
  configured_node_image="$(docker compose config --images | grep -E '(^|[/:-])blackbear-node(:|$)' | head -n 1)"
fi
configured_node_image_id="$(docker image inspect --format '{{.Id}}' "$configured_node_image" 2>/dev/null || true)"
[[ "$configured_node_image_id" == "$node_image_id" ]] || {
  echo "Candidate Node image does not match the exact image resolved by Compose." >&2
  exit 1
}
export BLACKBEAR_VALIDATION_NODE_IMAGE="$node_image_id"

project="${COMPOSE_PROJECT_NAME:-blackbear}"
helper_image="${BLACKBEAR_BACKUP_HELPER_IMAGE:-alpine:3.21@sha256:48b0309ca019d89d40f670aa1bc06e426dc0931948452e8491e3d65087abc07d}"
suffix="$$"
validation_control="blackbear-start-validation-control-$suffix"
validation_config="blackbear-start-validation-config-$suffix"
validation_credentials="blackbear-start-validation-credentials-$suffix"
validation_scratch="blackbear-start-validation-scratch-$suffix"
validation_container="blackbear-start-validation-$suffix"
snapshot_container="blackbear-start-snapshot-$suffix"
override_file="$(mktemp)"
base_compose_files="${COMPOSE_FILE:-compose.yaml}"
validation_compose_files="$base_compose_files:$override_file"

cleanup_validation() {
  local original_rc=$?
  trap - EXIT
  docker rm --force "$snapshot_container" >/dev/null 2>&1 || true
  docker rm --force "$validation_container" >/dev/null 2>&1 || true
  docker volume rm "$validation_control" "$validation_config" \
    "$validation_credentials" "$validation_scratch" >/dev/null 2>&1 || true
  rm -f -- "$override_file"
  exit "$original_rc"
}
trap cleanup_validation EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cat > "$override_file" <<'YAML'
services:
  blackbear-node:
    image: ${BLACKBEAR_VALIDATION_NODE_IMAGE:?exact candidate image is required}
    networks: !reset []
    network_mode: none
YAML

docker volume create "$validation_control" >/dev/null
docker volume create "$validation_config" >/dev/null
docker volume create "$validation_credentials" >/dev/null
docker volume create "$validation_scratch" >/dev/null

# Reuse the release initializer, but replace both derived destinations with
# disposable volumes. Its host-source bounds and owner-only modes still apply.
COMPOSE_FILE="$validation_compose_files" docker compose run --rm --no-deps \
  --volume "$validation_config:/config-volume" \
  --volume "$validation_credentials:/credential-volume" \
  blackbear-credential-init >/dev/null

# Exercise Config::from_env with the exact composed environment. Root receives
# only DAC_OVERRIDE so native-Linux operator-owned mode-0600 binds are readable.
COMPOSE_FILE="$validation_compose_files" docker compose run --rm --no-deps \
  --user 0:0 --cap-add DAC_OVERRIDE \
  --volume "$config_file:/candidate/blackbear.toml:ro" \
  --volume "$validation_config:/run/blackbear-config:ro" \
  --volume "$validation_credentials:/run/secrets/blackbear-credentials:ro" \
  --volume "$validation_control:/var/lib/blackbear/control" \
  --volume "$validation_scratch:/var/lib/blackbear/outbox" \
  --volume "$validation_scratch:/var/lib/blackbear/exports" \
  --env BLACKBEAR_CONFIG=/candidate/blackbear.toml \
  --env BLACKBEAR_DEMO=true \
  blackbear-node --check-config >/dev/null

live_control="$(docker volume ls --filter "label=com.docker.compose.project=$project" \
  --filter 'label=com.docker.compose.volume=blackbear_control' --quiet | head -n 1)"
if [[ -n "$live_control" ]]; then
  if docker run --rm --network none --volume "$live_control:/source:ro" \
    "$helper_image" test -f /source/blackbear.db; then
    docker run --detach --name "$snapshot_container" --network none --read-only \
      --user 10001:10001 --security-opt no-new-privileges --cap-drop ALL \
      --volume "$live_control:/source:ro" --volume "$validation_control:/target" \
      "$node_image_id" --snapshot-control /source/blackbear.db /target/blackbear.db >/dev/null
    snapshot_finished=false
    for _attempt in {1..30}; do
      if [[ "$(docker inspect --format '{{.State.Running}}' "$snapshot_container" 2>/dev/null || true)" != true ]]; then
        snapshot_finished=true
        break
      fi
      sleep 1
    done
    [[ "$snapshot_finished" == true ]] || {
      echo "SQLite online snapshot exceeded the 30 second outer limit; live volumes were not changed." >&2
      exit 1
    }
    [[ "$(docker inspect --format '{{.State.ExitCode}}' "$snapshot_container")" == 0 ]] || {
      docker logs "$snapshot_container" >&2 || true
      echo "SQLite online snapshot or integrity validation failed; live volumes were not changed." >&2
      exit 1
    }
    docker rm "$snapshot_container" >/dev/null
  fi
fi

active_key_id="${BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID:-}"
if [[ -z "$active_key_id" && -f .env ]]; then
  active_key_id="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
active_key_id="${active_key_id:-primary}"

# Boot the exact candidate image with the exact composed runtime environment,
# candidate config/key copies, cloned control state, in-memory telemetry, and
# no network. This proves retained sealed credentials remain decryptable.
COMPOSE_FILE="$validation_compose_files" docker compose run --detach --no-deps \
  --name "$validation_container" \
  --volume "$validation_config:/run/blackbear-config:ro" \
  --volume "$validation_credentials:/run/secrets/blackbear-credentials:ro" \
  --volume "$validation_control:/var/lib/blackbear/control" \
  --volume "$validation_scratch:/var/lib/blackbear/outbox" \
  --volume "$validation_scratch:/var/lib/blackbear/exports" \
  --env BLACKBEAR_CONFIG=/run/blackbear-config/blackbear.toml \
  --env BLACKBEAR_DEMO=false \
  --env BLACKBEAR_TELEMETRY_MODE=memory \
  --env BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID="$active_key_id" \
  blackbear-node >/dev/null

candidate_ready=false
for _attempt in {1..30}; do
  if docker exec "$validation_container" blackbear-node --healthcheck >/dev/null 2>&1; then
    candidate_ready=true
    break
  fi
  [[ "$(docker inspect --format '{{.State.Running}}' "$validation_container" 2>/dev/null || true)" == true ]] || break
  sleep 1
done
[[ "$candidate_ready" == true ]] || {
  echo "Candidate configuration/keyring is incompatible with the retained control state; live volumes were not changed." >&2
  exit 1
}

echo "Candidate configuration and credential keyring validation passed."

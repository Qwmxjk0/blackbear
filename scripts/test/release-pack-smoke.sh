#!/usr/bin/env bash
# Runtime acceptance for the extracted release archive using isolated test volumes.
set -Eeuo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$repository_root/scripts/test/release-archive.sh"
temporary_root="$(mktemp -d)"
release_tag="${BLACKBEAR_RELEASE_TEST_TAG:-v0.0.0-test}"
node_image="${BLACKBEAR_RELEASE_TEST_NODE_IMAGE:-blackbear-blackbear-node}"
web_image="${BLACKBEAR_RELEASE_TEST_WEB_IMAGE:-blackbear-blackbear-web}"
image_version="${BLACKBEAR_RELEASE_TEST_IMAGE_VERSION:-latest}"
project_name="blackbear-release-test-$$"
extracted_pack=""

cleanup() {
  if [[ -n "$extracted_pack" && -f "$extracted_pack/compose.yaml" && "$project_name" == blackbear-release-test-* ]]; then
    (
      cd "$extracted_pack"
      COMPOSE_PROJECT_NAME="$project_name" \
      BLACKBEAR_NODE_IMAGE="$node_image" \
      BLACKBEAR_WEB_IMAGE="$web_image" \
      BLACKBEAR_VERSION="$image_version" \
        docker compose down --volumes --remove-orphans >/dev/null 2>&1 || true
    )
  fi
  rm -rf -- "$temporary_root"
}
trap cleanup EXIT INT TERM

docker image inspect "${node_image}:${image_version}" >/dev/null 2>&1 || \
  docker pull "${node_image}:${image_version}"
docker image inspect "${web_image}:${image_version}" >/dev/null 2>&1 || \
  docker pull "${web_image}:${image_version}"

extracted_pack="$(prepare_release_archive "$repository_root" "$release_tag" "$temporary_root" "${BLACKBEAR_RELEASE_TEST_ARCHIVE:-}")"

run_trial() {
  (
    cd "$extracted_pack"
    COMPOSE_PROJECT_NAME="$project_name" \
    BLACKBEAR_NODE_IMAGE="$node_image" \
    BLACKBEAR_WEB_IMAGE="$web_image" \
    BLACKBEAR_VERSION="$image_version" \
    BLACKBEAR_WEB_PORT=0 \
      ./scripts/ops/trial.sh
  )
}

run_trial
before_env="$(shasum -a 256 "$extracted_pack/.env" | awk '{print $1}')"
before_key="$(shasum -a 256 "$extracted_pack/secrets/credentials/primary.key" | awk '{print $1}')"
run_trial
after_env="$(shasum -a 256 "$extracted_pack/.env" | awk '{print $1}')"
after_key="$(shasum -a 256 "$extracted_pack/secrets/credentials/primary.key" | awk '{print $1}')"
[[ "$before_env" == "$after_env" && "$before_key" == "$after_key" ]] || {
  echo "Release trial rerun changed an existing secret" >&2
  exit 1
}

volume_count="$(docker volume ls \
  --filter "label=com.docker.compose.project=$project_name" --quiet | wc -l | tr -d '[:space:]')"
[[ "$volume_count" == "5" ]] || {
  echo "Expected five isolated release-pack volumes, found $volume_count" >&2
  exit 1
}

echo "Extracted release pack cold start, rerun, persistence, and smoke passed."

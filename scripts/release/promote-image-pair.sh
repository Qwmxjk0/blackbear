#!/usr/bin/env bash
# Preflight and promote the Node/Web OCI pair from captured source digests.
# Registry tag updates are not transactional, but every policy check happens
# before the first mutation and reruns are idempotent after network failures.
set -Eeuo pipefail

node_image="${1:-}"
web_image="${2:-}"
source_tag="${3:-}"
target_tag="${4:-}"
allow_move="${5:-}"
[[ "$node_image" =~ ^[A-Za-z0-9._/-]+$ && "$web_image" =~ ^[A-Za-z0-9._/-]+$ \
  && "$source_tag" =~ ^[A-Za-z0-9._-]+$ && "$target_tag" =~ ^[A-Za-z0-9._-]+$ ]] || {
  echo "Usage: $0 <node-image> <web-image> <source-tag> <target-tag> [--allow-move]" >&2
  exit 64
}
[[ -z "$allow_move" || "$allow_move" == "--allow-move" ]] || { echo "Unknown promotion option." >&2; exit 64; }

manifest_digest() {
  docker buildx imagetools inspect "$1" | awk '/^Digest:/ { print $2; exit }'
}

preflight_image() {
  local image="$1"
  local source_ref="$image:$source_tag" target_ref="$image:$target_tag"
  local source_raw source_digest target_digest
  source_raw="$(docker buildx imagetools inspect "$source_ref" --raw)"
  printf '%s' "$source_raw" | jq -e '
    [.manifests[].platform | select(.os == "linux") | .architecture] as $architectures
    | ($architectures | index("amd64")) != null
      and ($architectures | index("arm64")) != null
  ' >/dev/null || { echo "$source_ref does not contain linux/amd64 and linux/arm64." >&2; exit 1; }
  source_digest="$(manifest_digest "$source_ref")"
  [[ "$source_digest" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "Could not resolve source digest for $source_ref." >&2; exit 1; }
  if docker buildx imagetools inspect "$target_ref" >/dev/null 2>&1; then
    target_digest="$(manifest_digest "$target_ref")"
    if [[ "$target_digest" != "$source_digest" && "$allow_move" != "--allow-move" ]]; then
      echo "Refusing to overwrite $target_ref: existing digest differs from $source_ref." >&2
      exit 1
    fi
  fi
  printf '%s' "$source_digest"
}

node_digest="$(preflight_image "$node_image")"
web_digest="$(preflight_image "$web_image")"

promote_captured() {
  local image="$1" digest="$2"
  local target_ref="$image:$target_tag" current_digest=""
  if docker buildx imagetools inspect "$target_ref" >/dev/null 2>&1; then
    current_digest="$(manifest_digest "$target_ref")"
  fi
  if [[ "$current_digest" != "$digest" ]]; then
    docker buildx imagetools create --tag "$target_ref" "$image@$digest"
  fi
  [[ "$(manifest_digest "$target_ref")" == "$digest" ]] || {
    echo "Promotion digest mismatch for $target_ref." >&2
    exit 1
  }
  echo "Promoted $target_ref at $digest."
}

promote_captured "$node_image" "$node_digest"
promote_captured "$web_image" "$web_digest"

#!/usr/bin/env bash
set -Eeuo pipefail

image="${1:-}"
source_tag="${2:-}"
target_tag="${3:-}"
allow_move="${4:-}"
[[ "$image" =~ ^[A-Za-z0-9._/-]+$ && "$source_tag" =~ ^[A-Za-z0-9._-]+$ && "$target_tag" =~ ^[A-Za-z0-9._-]+$ ]] || {
  echo "Usage: $0 <registry/image> <source-tag> <target-tag> [--allow-move]" >&2
  exit 64
}
[[ -z "$allow_move" || "$allow_move" == "--allow-move" ]] || { echo "Unknown promotion option." >&2; exit 64; }

source_ref="$image:$source_tag"
target_ref="$image:$target_tag"
source_raw="$(docker buildx imagetools inspect "$source_ref" --raw)"
printf '%s' "$source_raw" | jq -e '
  [.manifests[].platform | select(.os == "linux") | .architecture] as $architectures
  | ($architectures | index("amd64")) != null
    and ($architectures | index("arm64")) != null
' >/dev/null || { echo "$source_ref does not contain linux/amd64 and linux/arm64." >&2; exit 1; }

manifest_digest() {
  docker buildx imagetools inspect "$1" | awk '/^Digest:/ { print $2; exit }'
}
source_digest="$(manifest_digest "$source_ref")"
[[ "$source_digest" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "Could not resolve source digest for $source_ref." >&2; exit 1; }

if docker buildx imagetools inspect "$target_ref" >/dev/null 2>&1; then
  target_digest="$(manifest_digest "$target_ref")"
  if [[ "$target_digest" == "$source_digest" ]]; then
    echo "$target_ref already points to $source_digest."
    exit 0
  fi
  [[ "$allow_move" == "--allow-move" ]] || {
    echo "Refusing to overwrite $target_ref: existing digest differs from $source_ref." >&2
    exit 1
  }
fi

docker buildx imagetools create --tag "$target_ref" "$source_ref"
target_digest="$(manifest_digest "$target_ref")"
[[ "$target_digest" == "$source_digest" ]] || {
  echo "Promotion digest mismatch: $source_ref -> $target_ref" >&2
  exit 1
}
echo "Promoted $source_ref to $target_ref at $source_digest."

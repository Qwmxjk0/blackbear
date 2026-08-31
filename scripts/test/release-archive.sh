#!/usr/bin/env bash

prepare_release_archive() {
  local repository_root="$1" release_tag="$2" temporary_root="$3" supplied_archive="${4:-}"
  local archive pack_name extract_root checksum_file
  pack_name="blackbear-${release_tag}-compose"
  if [[ -n "$supplied_archive" ]]; then
    [[ "$supplied_archive" = /* && -f "$supplied_archive" && ! -L "$supplied_archive" ]] || {
      echo "Release archive must be an absolute regular non-symlink file." >&2
      return 1
    }
    [[ "$(basename "$supplied_archive")" == "${pack_name}.tar.gz" ]] || {
      echo "Release archive name does not match $release_tag." >&2
      return 1
    }
    archive="$supplied_archive"
    checksum_file="$(dirname "$archive")/SHA256SUMS"
    [[ -f "$checksum_file" && ! -L "$checksum_file" ]] || {
      echo "SHA256SUMS is required beside the supplied release archive." >&2
      return 1
    }
    if command -v sha256sum >/dev/null; then
      (cd "$(dirname "$archive")" && sha256sum -c SHA256SUMS) >/dev/null
    else
      (cd "$(dirname "$archive")" && shasum -a 256 -c SHA256SUMS) >/dev/null
    fi
  else
    local pack_root
    pack_root="$($repository_root/scripts/release/build-compose-pack.sh "$release_tag" "$temporary_root")"
    archive="${pack_root}.tar.gz"
  fi

  tar -tzf "$archive" | awk '
    /^\// || /(^|\/)\.\.($|\/)/ { bad=1 }
    END { exit bad }
  ' || { echo "Unsafe path found in release archive." >&2; return 1; }
  extract_root="$temporary_root/extracted"
  mkdir -p "$extract_root"
  tar -C "$extract_root" -xzf "$archive"
  [[ -f "$extract_root/$pack_name/compose.yaml" ]] || {
    echo "Release archive does not contain the expected $pack_name root." >&2
    return 1
  }
  printf '%s\n' "$extract_root/$pack_name"
}

#!/usr/bin/env bash
# Return a regular file or directory mode on GNU/Linux and BSD/macOS.

blackbear_file_mode() {
  local target="$1" mode
  if mode="$(stat -c '%a' "$target" 2>/dev/null)" && [[ "$mode" =~ ^[0-7]{3,4}$ ]]; then
    printf '%s' "${mode#0}"
    return 0
  fi
  if mode="$(stat -f '%Lp' "$target" 2>/dev/null)" && [[ "$mode" =~ ^[0-7]{3,4}$ ]]; then
    printf '%s' "${mode#0}"
    return 0
  fi
  echo "Could not read filesystem mode for $target." >&2
  return 1
}

blackbear_file_is_regular_with_mode() {
  local target="$1" expected_mode="$2"
  [[ -f "$target" && ! -L "$target" ]] || return 1
  [[ "$(blackbear_file_mode "$target")" == "$expected_mode" ]]
}

blackbear_file_size() {
  local target="$1" size
  if size="$(stat -c '%s' "$target" 2>/dev/null)" && [[ "$size" =~ ^[0-9]+$ ]]; then
    printf '%s' "$size"
    return 0
  fi
  if size="$(stat -f '%z' "$target" 2>/dev/null)" && [[ "$size" =~ ^[0-9]+$ ]]; then
    printf '%s' "$size"
    return 0
  fi
  echo "Could not read file size for $target." >&2
  return 1
}

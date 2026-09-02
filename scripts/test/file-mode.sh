#!/usr/bin/env bash
set -Eeuo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$repository_root/scripts/ops/file-mode.sh"
temporary_file="$(mktemp)"
trap 'rm -f -- "$temporary_file"' EXIT
chmod 0600 "$temporary_file"
[[ "$(blackbear_file_mode "$temporary_file")" == 600 ]]
blackbear_file_is_regular_with_mode "$temporary_file" 600
[[ "$(blackbear_file_size "$temporary_file")" == 0 ]]

chmod 0644 "$temporary_file"
if blackbear_file_is_regular_with_mode "$temporary_file" 600; then
  echo "A mode-0644 private file was accepted." >&2
  exit 1
fi
chmod 0600 "$temporary_file"
temporary_link="${temporary_file}.link"
ln -s "$temporary_file" "$temporary_link"
trap 'rm -f -- "$temporary_file" "$temporary_link"' EXIT
if blackbear_file_is_regular_with_mode "$temporary_link" 600; then
  echo "A private-file symlink was accepted." >&2
  exit 1
fi

# GNU stat on Linux accepts `-f` for filesystem information. A successful but
# non-mode result must not be mistaken for BSD/macOS stat output.
stat() {
  if [[ "$1" == -c ]]; then
    printf '?p\n'
  elif [[ "$1" == -f ]]; then
    printf '0600\n'
  else
    return 64
  fi
}
[[ "$(blackbear_file_mode "$temporary_file")" == 600 ]]

stat() { printf 'not-a-mode\n'; }
if blackbear_file_mode "$temporary_file" >/dev/null 2>&1; then
  echo "Invalid stat output was accepted as a permission mode." >&2
  exit 1
fi

echo "Portable GNU/BSD permission-mode detection passed."

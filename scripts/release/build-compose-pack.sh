#!/usr/bin/env bash
set -Eeuo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
release_tag="${1:-}"
output_root="${2:-}"

[[ "$release_tag" =~ ^v[0-9][A-Za-z0-9._-]*$ ]] || {
  echo "Usage: $0 v<VERSION> /absolute/output/directory" >&2
  exit 64
}
[[ "$output_root" = /* ]] || {
  echo "Output directory must be absolute." >&2
  exit 64
}
command -v zip >/dev/null 2>&1 || {
  echo "zip is required so every release pack has the same archive contract." >&2
  exit 1
}

version="${release_tag#v}"
pack_name="blackbear-${release_tag}-compose"
pack_root="${output_root}/${pack_name}"
[[ ! -e "$pack_root" && ! -e "${pack_root}.tar.gz" && ! -e "${pack_root}.zip" ]] || {
  echo "Release pack output already exists: ${pack_root}" >&2
  exit 1
}

mkdir -p "$output_root" "$pack_root/config" "$pack_root/scripts/ops"
cp "$repository_root/deploy/compose.release.yaml" "$pack_root/compose.yaml"
cp "$repository_root/deploy/release.env.example" "$pack_root/.env.example"
sed -i.bak "s/^BLACKBEAR_VERSION=.*/BLACKBEAR_VERSION=${version}/" "$pack_root/.env.example"
rm -f "$pack_root/.env.example.bak"
cp "$repository_root/config/blackbear.example.toml" "$pack_root/config/"
cp "$repository_root"/scripts/ops/*.sh "$pack_root/scripts/ops/"
cp -R "$repository_root/docs" "$pack_root/docs"
find "$pack_root/docs" -type f -name '.DS_Store' -delete
cp "$repository_root/README.md" "$repository_root/CONTRIBUTING.md" \
  "$repository_root/SECURITY.md" "$repository_root/LICENSE" "$pack_root/"

tar -C "$output_root" -czf "${pack_root}.tar.gz" "$pack_name"
(cd "$output_root" && zip -qr "${pack_name}.zip" "$pack_name")
if command -v sha256sum >/dev/null; then
  (cd "$output_root" && sha256sum "${pack_name}.tar.gz" "${pack_name}.zip" > SHA256SUMS)
elif command -v shasum >/dev/null; then
  (cd "$output_root" && shasum -a 256 "${pack_name}.tar.gz" "${pack_name}.zip" > SHA256SUMS)
else
  echo "A SHA-256 tool is required (sha256sum or shasum)." >&2
  exit 1
fi

echo "$pack_root"

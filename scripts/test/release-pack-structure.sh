#!/usr/bin/env bash
set -Eeuo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
temporary_root="$(mktemp -d)"
cleanup() {
  rm -rf -- "$temporary_root"
}
trap cleanup EXIT INT TERM

pack_root="$($repository_root/scripts/release/build-compose-pack.sh v0.0.0-test "$temporary_root")"
archive="${pack_root}.tar.gz"
zip_archive="${pack_root}.zip"
command -v unzip >/dev/null 2>&1 || { echo "unzip is required to validate the release ZIP." >&2; exit 1; }
[[ -f "$zip_archive" && -f "$temporary_root/SHA256SUMS" ]] || {
  echo "Release pack is missing zip or SHA256SUMS." >&2
  exit 1
}
if command -v sha256sum >/dev/null; then
  (cd "$temporary_root" && sha256sum -c SHA256SUMS)
else
  (cd "$temporary_root" && shasum -a 256 -c SHA256SUMS)
fi
extract_root="$temporary_root/extracted"
mkdir "$extract_root"
tar -C "$extract_root" -xzf "$archive"
extracted_pack="$extract_root/$(basename "$pack_root")"
zip_extract_root="$temporary_root/zip-extracted"
mkdir "$zip_extract_root"
unzip -q "$zip_archive" -d "$zip_extract_root"
diff -qr "$extracted_pack" "$zip_extract_root/$(basename "$pack_root")" >/dev/null || {
  echo "Release ZIP content differs from the tar archive." >&2
  exit 1
}

for required_file in \
  compose.yaml \
  .env.example \
  config/blackbear.example.toml \
  scripts/ops/preflight.sh \
  scripts/ops/start.sh \
  scripts/ops/validate-candidate.sh \
  scripts/ops/trial.sh \
  scripts/ops/access-info.sh \
  scripts/ops/doctor.sh \
  scripts/ops/smoke-test.sh \
  scripts/ops/backup.sh \
  scripts/ops/restore.sh \
  scripts/ops/upgrade.sh \
  docs/operations.md \
  docs/ubuntu-service.md \
  docs/remote-access.md \
  docs/uninstall.md \
  docs/mssql-trial.md \
  docs/testing.md \
  README.md \
  LICENSE; do
  [[ -f "$extracted_pack/$required_file" ]] || {
    echo "Release pack is missing $required_file" >&2
    exit 1
  }
done

mkdir -p "$temporary_root/keyring"
mkdir -p "$temporary_root/ca-certificates"
chmod 700 "$temporary_root/keyring"
printf '%064d\n' 0 > "$temporary_root/keyring/primary.key"
chmod 400 "$temporary_root/keyring/primary.key"

common_environment=(
  BLACKBEAR_VERSION=0.0.0-test
  CLICKHOUSE_IMAGE=clickhouse/clickhouse-server:25.8@sha256:4d1c9bb8b6a62f47a5217931ce04f1274938fecb39d733d918de4cd38b421b25
  BLACKBEAR_CLICKHOUSE_PASSWORD=release-pack-structure-test-only
  BLACKBEAR_CREDENTIAL_KEY_DIRECTORY="$temporary_root/keyring"
  BLACKBEAR_TLS_CA_DIRECTORY="$temporary_root/ca-certificates"
  BLACKBEAR_CONFIG_FILE="$extracted_pack/config/blackbear.example.toml"
)
(
  cd "$extracted_pack"
  env "${common_environment[@]}" docker compose config --quiet
)

source_json="$temporary_root/source.json"
release_json="$temporary_root/release.json"
(
  cd "$repository_root"
  env "${common_environment[@]}" docker compose config --format json > "$source_json"
)
(
  cd "$extracted_pack"
  env "${common_environment[@]}" docker compose config --format json > "$release_json"
)

python3 - "$source_json" "$release_json" <<'PY'
import json
import sys

def normalized(path):
    with open(path, encoding="utf-8") as handle:
        value = json.load(handle)
    for service_name in ("blackbear-node", "blackbear-web"):
        service = value["services"][service_name]
        service.pop("build", None)
        service.pop("image", None)
    if value["services"]["blackbear-credential-init"].get("network_mode") != "none":
        raise SystemExit("credential/config initialization must have no network")
    return value

source = normalized(sys.argv[1])
release = normalized(sys.argv[2])
if source != release:
    raise SystemExit("normalized source and release Compose contracts differ")
PY

echo "Extracted release pack structure and normalized Compose parity passed."

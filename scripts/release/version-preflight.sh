#!/usr/bin/env bash
set -Eeuo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repository_root"

workspace_version="$(sed -n -E 's/^version = "([^"]+)"/\1/p' Cargo.toml | head -n 1)"
[[ -n "$workspace_version" ]] || { echo "Workspace version is missing from Cargo.toml." >&2; exit 1; }
release_tag="${1:-v$workspace_version}"
[[ "$release_tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z]+([.-][0-9A-Za-z]+)*)?$ ]] || {
  echo "Release tag must be exact SemVer (vX.Y.Z or vX.Y.Z-prerelease)." >&2
  exit 64
}
expected_version="${release_tag#v}"
[[ "$workspace_version" == "$expected_version" ]] || {
  echo "Cargo workspace version $workspace_version does not match $release_tag." >&2
  exit 1
}

release_note="docs/releases/$release_tag.md"
[[ -f "$release_note" && ! -L "$release_note" ]] || {
  echo "Release note is missing or unsafe: $release_note" >&2
  exit 1
}
grep -Fq "$release_tag" "$release_note" || {
  echo "$release_note must name $release_tag." >&2
  exit 1
}

EXPECTED_VERSION="$expected_version" python3 - <<'PY'
import json
import os
import pathlib
import subprocess
import sys

root = pathlib.Path.cwd()
expected = os.environ["EXPECTED_VERSION"]
errors = []

metadata = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--format-version", "1", "--locked", "--no-deps"],
    text=True,
))
for package in metadata["packages"]:
    manifest = pathlib.Path(package["manifest_path"])
    if root == manifest.parent or root in manifest.parents:
        if package["name"].startswith("blackbear-") and package["version"] != expected:
            errors.append(f"{package['name']} metadata version is {package['version']}")

lock_lines = (root / "Cargo.lock").read_text(encoding="utf-8").splitlines()
name = None
for line in lock_lines:
    if line.startswith('name = "'):
        name = line.removeprefix('name = "').removesuffix('"')
    elif line.startswith('version = "') and name and name.startswith("blackbear-"):
        version = line.removeprefix('version = "').removesuffix('"')
        if version != expected:
            errors.append(f"Cargo.lock {name} version is {version}")
        name = None

web_package = json.loads((root / "web/apps/community-console/package.json").read_text())
if web_package.get("version") != expected:
    errors.append(f"community-console package version is {web_package.get('version')}")
web_lock = json.loads((root / "web/package-lock.json").read_text())
locked_web_version = web_lock.get("packages", {}).get("apps/community-console", {}).get("version")
if locked_web_version != expected:
    errors.append(f"community-console lock version is {locked_web_version}")

release_env = (root / "deploy/release.env.example").read_text(encoding="utf-8").splitlines()
env_versions = [line.split("=", 1)[1] for line in release_env if line.startswith("BLACKBEAR_VERSION=")]
if env_versions != [expected]:
    errors.append(f"release env BLACKBEAR_VERSION is {env_versions!r}")

if errors:
    print("Release version preflight failed:", file=sys.stderr)
    for error in errors:
        print(f"- {error}", file=sys.stderr)
    raise SystemExit(1)
PY

echo "Release version preflight passed for $release_tag."

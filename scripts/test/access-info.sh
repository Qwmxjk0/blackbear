#!/usr/bin/env bash
set -Eeuo pipefail
repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$repository_root/scripts/ops/access-info.sh"

for url in https://blackbear.example.com https://192.0.2.10:443/ https://blackbear.example.com:5173; do
  blackbear_validate_public_url "$url" true
done
for url in http://blackbear.example.com https://user:password@example.com https://example.com/path \
  'https://example.com?secret=value' 'https://example.com/#fragment' 'https://example..com' \
  https://example.com:0 https://example.com:65536 $'https://example.com\n'; do
  if blackbear_validate_public_url "$url" true >/dev/null 2>&1; then
    echo "Invalid public URL was accepted" >&2
    exit 1
  fi
done
if blackbear_validate_public_url https://blackbear.example.com false >/dev/null 2>&1; then
  echo "Public HTTPS URL accepted without secure cookies" >&2
  exit 1
fi

public_output="$(blackbear_print_access 127.0.0.1:5173 https://blackbear.example.com true)"
[[ "$public_output" == *https://blackbear.example.com* && "$public_output" == *'have not been verified'* ]]
[[ "$public_output" != *http://127.0.0.1* ]]
[[ "$public_output" != *'health checks passed'* ]]
unconfigured_output="$(blackbear_print_access 127.0.0.1:5173 '' true)"
[[ "$unconfigured_output" == *'External web URL is not configured'* && "$unconfigured_output" != *http://127.0.0.1* ]]
local_output="$(blackbear_print_access 127.0.0.1:5173 '' false)"
[[ "$local_output" == *'Open on the server itself'* && "$local_output" == *http://127.0.0.1:5173* ]]
[[ "$local_output" == *'docker compose down'* && "$local_output" != *'down --volumes'* ]]

# Exercise the CLI's .env lookup and environment precedence in an isolated
# installation directory. Never read or modify the real deployment's .env.
temporary_root="$(mktemp -d)"
trap 'rm -rf -- "$temporary_root"' EXIT
mkdir -p "$temporary_root/scripts/ops"
cp "$repository_root/scripts/ops/access-info.sh" "$temporary_root/scripts/ops/"
printf 'BLACKBEAR_PUBLIC_URL=https://from-file.example.com\nBLACKBEAR_SECURE_COOKIES=true\n' > "$temporary_root/.env"
file_output="$(unset BLACKBEAR_PUBLIC_URL BLACKBEAR_SECURE_COOKIES; bash "$temporary_root/scripts/ops/access-info.sh" 127.0.0.1:5173)"
[[ "$file_output" == *https://from-file.example.com* ]]
env_output="$(BLACKBEAR_PUBLIC_URL=https://from-env.example.com BLACKBEAR_SECURE_COOKIES=true bash "$temporary_root/scripts/ops/access-info.sh" 127.0.0.1:5173)"
[[ "$env_output" == *https://from-env.example.com* && "$env_output" != *from-file.example.com* ]]
if BLACKBEAR_PUBLIC_URL=https://from-env.example.com BLACKBEAR_SECURE_COOKIES=false bash "$temporary_root/scripts/ops/access-info.sh" 127.0.0.1:5173 >/dev/null 2>&1; then
  echo "CLI accepted HTTPS with insecure cookie override" >&2
  exit 1
fi
echo "Access information contract passed (URL validation, truthful readiness, safe stop commands)."

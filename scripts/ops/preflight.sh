#!/usr/bin/env bash
# Validate a local production Compose installation without starting it.
set -Eeuo pipefail

repo_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_dir"
source "$repo_dir/scripts/ops/file-mode.sh"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 1; }
docker compose version >/dev/null

if [[ -e .env ]]; then
  [[ -f .env && ! -L .env ]] || { echo ".env must be a regular file, not a symlink." >&2; exit 1; }
  env_mode="$(blackbear_file_mode .env)"
  [[ "$env_mode" == 600 ]] || { echo ".env must use owner-only mode 0600." >&2; exit 1; }
fi

config_file="${BLACKBEAR_CONFIG_FILE:-}"
if [[ -z "$config_file" && -f .env ]]; then
  config_file="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CONFIG_FILE[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
config_file="${config_file:-./config/blackbear.toml}"
[[ -f "$config_file" && ! -L "$config_file" ]] || {
  echo "$config_file must be a regular file, not a symlink. Copy config/blackbear.example.toml first." >&2
  exit 1
}
config_mode="$(blackbear_file_mode "$config_file")"
[[ "$config_mode" == 600 ]] || {
  echo "$config_file must use owner-only mode 0600." >&2
  exit 1
}
(( $(blackbear_file_size "$config_file") <= 1048576 )) || {
  echo "$config_file exceeds the 1 MiB deployment limit." >&2
  exit 1
}

password="${BLACKBEAR_CLICKHOUSE_PASSWORD:-}"
# Docker Compose reads .env itself, but this shell script must inspect the one
# required value without evaluating arbitrary shell code from that file.
if [[ -z "$password" && -f .env ]]; then
  password="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CLICKHOUSE_PASSWORD[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
[[ -n "$password" ]] || {
  echo "BLACKBEAR_CLICKHOUSE_PASSWORD must be set (use .env or export it)." >&2
  exit 1
}
case "$password" in
  change-me*|password|secret|example|CHANGEME)
    echo "BLACKBEAR_CLICKHOUSE_PASSWORD is a placeholder; choose a unique secret." >&2
    exit 1
    ;;
esac

credential_key_directory="${BLACKBEAR_CREDENTIAL_KEY_DIRECTORY:-}"
active_credential_key_id="${BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID:-}"
if [[ -z "$credential_key_directory" && -f .env ]]; then
  credential_key_directory="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CREDENTIAL_KEY_DIRECTORY[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
if [[ -z "$active_credential_key_id" && -f .env ]]; then
  active_credential_key_id="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
credential_key_directory="${credential_key_directory:-./secrets/credentials}"
active_credential_key_id="${active_credential_key_id:-primary}"
[[ "$active_credential_key_id" =~ ^[A-Za-z0-9_-]{1,32}$ ]] || {
  echo "BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID is invalid." >&2
  exit 1
}
[[ -d "$credential_key_directory" && ! -L "$credential_key_directory" ]] || {
  echo "Missing credential keyring directory: $credential_key_directory" >&2
  exit 1
}
credential_key_directory_mode="$(blackbear_file_mode "$credential_key_directory")"
[[ "$credential_key_directory_mode" == "700" ]] || {
  echo "Credential keyring directory must use owner-only mode 0700." >&2
  exit 1
}
credential_key_entry_count=0
while IFS= read -r -d '' _credential_key_entry; do
  (( credential_key_entry_count += 1 ))
  (( credential_key_entry_count <= 4 )) || break
done < <(find "$credential_key_directory" -mindepth 1 -maxdepth 1 -print0)
(( credential_key_entry_count >= 1 && credential_key_entry_count <= 4 )) || {
  echo "Credential keyring must contain between one and four key files." >&2
  exit 1
}
while IFS= read -r credential_key_path; do
  [[ -f "$credential_key_path" && ! -L "$credential_key_path" && "$credential_key_path" == *.key ]] || {
    echo "Credential keyring may contain only regular <key-id>.key files." >&2
    exit 1
  }
  (( $(blackbear_file_size "$credential_key_path") <= 256 )) || {
    echo "Credential key files may not exceed 256 bytes." >&2
    exit 1
  }
  credential_key_file_mode="$(blackbear_file_mode "$credential_key_path")"
  [[ "$credential_key_file_mode" == "400" || "$credential_key_file_mode" == "600" ]] || {
    echo "Credential key files must use owner-only mode 0400 or 0600." >&2
    exit 1
  }
  credential_key_value="$(tr -d '[:space:]' < "$credential_key_path")"
  [[ "$credential_key_value" =~ ^[0-9A-Fa-f]{64}$ ]] || {
    echo "Credential key files must contain exactly 64 hexadecimal characters." >&2
    exit 1
  }
done < <(find "$credential_key_directory" -mindepth 1 -maxdepth 1 -print | sort)
[[ -f "$credential_key_directory/$active_credential_key_id.key" ]] || {
  echo "Active credential key file is missing: $active_credential_key_id.key" >&2
  exit 1
}

count_password="${BLACKBEAR_COUNT_PASSWORD:-}"
if [[ -z "$count_password" && -f .env ]]; then
  count_password="$(sed -n -E 's/^[[:space:]]*BLACKBEAR_COUNT_PASSWORD[[:space:]]*=[[:space:]]*//p' .env | head -n 1)"
fi
case "$count_password" in
  change-me*|password|secret|example|CHANGEME)
    echo "BLACKBEAR_COUNT_PASSWORD is a legacy migration variable; replace the placeholder only for an existing env-backed row, otherwise leave it empty." >&2
    exit 1
    ;;
esac

for monitor_secret_index in {1..8}; do
  monitor_secret_name="BLACKBEAR_MONITOR_PASSWORD_${monitor_secret_index}"
  monitor_secret_value="${!monitor_secret_name:-}"
  if [[ -z "$monitor_secret_value" && -f .env ]]; then
    monitor_secret_value="$(sed -n -E "s/^[[:space:]]*${monitor_secret_name}[[:space:]]*=[[:space:]]*//p" .env | head -n 1)"
  fi
  case "$monitor_secret_value" in
    change-me*|password|secret|example|CHANGEME)
      echo "${monitor_secret_name} is a legacy migration variable; replace the placeholder only for an existing env-backed row, otherwise leave it empty." >&2
      exit 1
      ;;
  esac
done

read_setting() {
  local name="$1" value
  value="${!name:-}"
  if [[ -z "$value" && -f .env ]]; then
    value="$(sed -n -E "s/^[[:space:]]*${name}[[:space:]]*=[[:space:]]*//p" .env | head -n 1)"
  fi
  printf '%s' "$value"
}

web_bind_address="$(read_setting BLACKBEAR_WEB_BIND_ADDRESS)"
web_bind_address="${web_bind_address:-127.0.0.1}"
secure_cookies="$(read_setting BLACKBEAR_SECURE_COOKIES)"
secure_cookies="${secure_cookies:-false}"
[[ "$secure_cookies" == true || "$secure_cookies" == false ]] || {
  echo "BLACKBEAR_SECURE_COOKIES must be true or false." >&2
  exit 1
}
case "$web_bind_address" in
  127.0.0.1|localhost|::1) ;;
  *)
    [[ "$secure_cookies" == true ]] || {
      echo "A non-loopback Web bind requires BLACKBEAR_SECURE_COOKIES=true and HTTPS termination in front of Blackbear." >&2
      exit 1
    }
    ;;
esac

source "$repo_dir/scripts/ops/access-info.sh"
blackbear_validate_public_url "$(read_setting BLACKBEAR_PUBLIC_URL)" "$secure_cookies"

tls_ca_directory="$(read_setting BLACKBEAR_TLS_CA_DIRECTORY)"
tls_ca_directory="${tls_ca_directory:-./secrets/ca-certificates}"
tls_ca_bundle="$(read_setting BLACKBEAR_TLS_CA_BUNDLE)"
tls_ca_bundle="${tls_ca_bundle:-/etc/ssl/certs/ca-certificates.crt}"
[[ -d "$tls_ca_directory" && ! -L "$tls_ca_directory" ]] || {
  echo "TLS CA directory is missing or is a symlink: $tls_ca_directory" >&2
  echo "Create it, or run ./scripts/ops/trial.sh for a local installation." >&2
  exit 1
}
if [[ "$tls_ca_bundle" != /etc/ssl/certs/ca-certificates.crt ]]; then
  case "$tls_ca_bundle" in
    /etc/blackbear/ca-certificates/*) ;;
    *)
      echo "BLACKBEAR_TLS_CA_BUNDLE must use /etc/blackbear/ca-certificates/<file>." >&2
      exit 1
      ;;
  esac
  tls_ca_filename="${tls_ca_bundle#/etc/blackbear/ca-certificates/}"
  [[ "$tls_ca_filename" =~ ^[A-Za-z0-9._-]{1,128}$ ]] || {
    echo "TLS CA bundle filename is invalid." >&2
    exit 1
  }
  tls_ca_host_path="$tls_ca_directory/$tls_ca_filename"
  [[ -f "$tls_ca_host_path" && ! -L "$tls_ca_host_path" ]] || {
    echo "TLS CA bundle is missing or is a symlink: $tls_ca_host_path" >&2
    exit 1
  }
  (( $(wc -c < "$tls_ca_host_path") <= 1048576 )) || {
    echo "TLS CA bundle exceeds the 1 MiB deployment limit." >&2
    exit 1
  }
  command -v openssl >/dev/null || {
    echo "openssl is required to validate a custom TLS CA bundle." >&2
    exit 1
  }
  openssl crl2pkcs7 -nocrl -certfile "$tls_ca_host_path" 2>/dev/null |
    openssl pkcs7 -print_certs -noout >/dev/null 2>&1 || {
      echo "TLS CA bundle is not a valid PEM certificate bundle." >&2
      exit 1
    }
  if grep -Eq -- '-----BEGIN ([A-Z0-9 ]+ )?PRIVATE KEY-----' "$tls_ca_host_path"; then
    echo "TLS CA bundle must not contain a private key." >&2
    exit 1
  fi
fi

docker compose config --quiet
echo "Preflight passed."

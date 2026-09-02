#!/usr/bin/env bash
# Shared validation and human-readable access information; never changes routing.
set -Eeuo pipefail

blackbear_validate_public_url() {
  local public_url="$1" secure_cookies="$2" port
  [[ -n "$public_url" ]] || return 0
  local origin_pattern='^https://[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*(:[0-9]{1,5})?/?$'
  if [[ ${#public_url} -gt 2048 || ! "$public_url" =~ $origin_pattern ]]; then
    echo "BLACKBEAR_PUBLIC_URL must be an HTTPS origin with a hostname or IPv4 address, optional port, and no credentials, path, query, or fragment." >&2
    return 1
  fi
  if [[ "$public_url" =~ :([0-9]+)/?$ ]]; then
    port="${BASH_REMATCH[1]}"
    if (( 10#$port < 1 || 10#$port > 65535 )); then
      echo "BLACKBEAR_PUBLIC_URL port must be between 1 and 65535." >&2
      return 1
    fi
  fi
  if [[ "$secure_cookies" != true ]]; then
    echo "BLACKBEAR_PUBLIC_URL requires BLACKBEAR_SECURE_COOKIES=true and an HTTPS reverse proxy." >&2
    return 1
  fi
}

blackbear_print_access() {
  local endpoint="$1" public_url="$2" secure_cookies="$3"
  blackbear_validate_public_url "$public_url" "$secure_cookies" || return 1
  printf '\n  BLACKBEAR / Self-hosted Preview\n'
  printf '  -----------------------------------------------\n'
  printf '  Access information for the persistent Compose deployment.\n\n'
  if [[ -n "$public_url" ]]; then
    printf '  Open web console (configured external URL):\n    %s\n' "$public_url"
    printf '  External DNS, TLS, and firewall reachability have not been verified.\n'
  elif [[ "$secure_cookies" == true ]]; then
    printf '  External web URL is not configured. Set BLACKBEAR_PUBLIC_URL in .env.\n'
    printf '  Use HTTPS to sign in; secure cookies will not work over remote HTTP.\n'
  else
    printf '  External access is not configured. See docs/remote-access.md.\n'
    printf '  This listener is local bootstrap access, not a public service URL.\n'
    case "$endpoint" in
      127.0.0.1:*|'[::1]':*) printf '  Open on the server itself:\n    http://%s\n' "$endpoint" ;;
    esac
  fi
  printf '\n  Internal web listener: %s\n' "$endpoint"
  printf '  Complete administrator setup before allowing other users to connect.\n'
  printf '  Stop, keep data:   docker compose stop\n'
  printf '  Remove, keep data: docker compose down\n'
  printf '  Install/access:   docs/ubuntu-service.md\n'
  printf '  Uninstall/clean:  docs/uninstall.md\n\n'
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  [[ $# -eq 1 ]] || { echo "Usage: $0 published-web-endpoint" >&2; exit 64; }
  cd "$(dirname "${BASH_SOURCE[0]}")/../.."
  read_access_setting() {
    local name="$1" value
    value="${!name:-}"
    if [[ -z "$value" && -f .env ]]; then
      value="$(sed -n -E "s/^[[:space:]]*${name}[[:space:]]*=[[:space:]]*//p" .env | head -n 1)"
    fi
    printf '%s' "$value"
  }
  public_url="$(read_access_setting BLACKBEAR_PUBLIC_URL)"
  secure_cookies="$(read_access_setting BLACKBEAR_SECURE_COOKIES)"
  blackbear_print_access "$1" "$public_url" "${secure_cookies:-false}"
fi
